//! Kafka Connect REST API (the subset used by kcctl, UIs and Terraform
//! providers), served by axum on top of a [`HerderHandle`].

use std::collections::BTreeMap;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use franzoxide_config::ConfigMap;
use franzoxide_config::json_object_to_config;
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};

use crate::herder::{HerderError, HerderHandle, Validation};
use crate::store::{ConnectorTaskId, RestartRequest, TargetState};

/// Header set on requests forwarded between workers (avoids loops).
const FORWARDED: &str = "x-franzoxide-forwarded";

#[derive(Clone)]
struct AppState {
    herder: HerderHandle,
    http: reqwest::Client,
}

/// The REST router.
pub fn router(herder: HerderHandle) -> Router {
    let state = AppState {
        herder,
        http: reqwest::Client::new(),
    };
    Router::new()
        .route("/", get(server_info))
        .route("/connectors", get(list_connectors).post(create_connector))
        .route(
            "/connectors/{name}",
            get(get_connector).delete(delete_connector),
        )
        .route(
            "/connectors/{name}/config",
            get(get_config).put(put_config).patch(patch_config),
        )
        .route("/connectors/{name}/status", get(connector_status))
        .route("/connectors/{name}/restart", post(restart_connector))
        .route("/connectors/{name}/pause", put(pause_connector))
        .route("/connectors/{name}/resume", put(resume_connector))
        .route("/connectors/{name}/stop", put(stop_connector))
        .route("/connectors/{name}/tasks", get(task_configs))
        .route("/connectors/{name}/tasks/{task}/status", get(task_status))
        .route(
            "/connectors/{name}/tasks/{task}/restart",
            post(restart_task),
        )
        .route("/connector-plugins", get(list_plugins))
        .route("/connector-plugins/{class}/config", get(plugin_config))
        .route(
            "/connector-plugins/{class}/config/validate",
            put(validate_config),
        )
        .with_state(state)
}

/// `{"error_code": ..., "message": ...}` errors.
pub struct ApiError(StatusCode, String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.0,
            Json(json!({ "error_code": self.0.as_u16(), "message": self.1 })),
        )
            .into_response()
    }
}

impl From<HerderError> for ApiError {
    fn from(e: HerderError) -> Self {
        let status = match &e {
            HerderError::NotFound(_) => StatusCode::NOT_FOUND,
            HerderError::Conflict(_) => StatusCode::CONFLICT,
            HerderError::BadRequest(_) => StatusCode::BAD_REQUEST,
            HerderError::NotOwner(_) => StatusCode::CONFLICT,
            HerderError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        ApiError(status, e.to_string())
    }
}

fn bad_request(message: impl Into<String>) -> ApiError {
    ApiError(StatusCode::BAD_REQUEST, message.into())
}

type ApiResult<T> = Result<T, ApiError>;

fn config_from_json(value: &JsonValue) -> ApiResult<ConfigMap> {
    let obj = value
        .as_object()
        .ok_or_else(|| bad_request("Connector configuration must be a JSON object"))?;
    json_object_to_config(obj).map_err(|e| bad_request(e.to_string()))
}

async fn server_info(State(s): State<AppState>) -> ApiResult<Json<JsonValue>> {
    let (_, cluster) = s.herder.server_info().await?;
    Ok(Json(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "commit": option_env!("FRANZOXIDE_GIT_SHA").unwrap_or("unknown"),
        "kafka_cluster_id": cluster,
    })))
}

async fn list_connectors(
    State(s): State<AppState>,
    query: axum::extract::RawQuery,
) -> ApiResult<Json<JsonValue>> {
    // `?expand=status&expand=info` (repeated keys).
    let expand: Vec<String> = query
        .0
        .unwrap_or_default()
        .split('&')
        .filter_map(|kv| kv.strip_prefix("expand="))
        .map(String::from)
        .collect();
    let names = s.herder.connectors().await?;
    if expand.is_empty() {
        return Ok(Json(json!(names)));
    }
    let mut out = serde_json::Map::new();
    for name in names {
        let mut entry = serde_json::Map::new();
        if expand.iter().any(|e| e == "status")
            && let Ok(st) = s.herder.connector_status(&name).await
        {
            entry.insert(
                "status".into(),
                serde_json::to_value(st).unwrap_or_default(),
            );
        }
        if expand.iter().any(|e| e == "info")
            && let Ok(info) = s.herder.connector_info(&name).await
        {
            entry.insert(
                "info".into(),
                serde_json::to_value(info).unwrap_or_default(),
            );
        }
        out.insert(name, JsonValue::Object(entry));
    }
    Ok(Json(JsonValue::Object(out)))
}

fn parse_initial_state(v: Option<&JsonValue>) -> ApiResult<Option<TargetState>> {
    match v.and_then(JsonValue::as_str) {
        None => Ok(None),
        Some("RUNNING") => Ok(Some(TargetState::Started)),
        Some("PAUSED") => Ok(Some(TargetState::Paused)),
        Some("STOPPED") => Ok(Some(TargetState::Stopped)),
        Some(other) => Err(bad_request(format!("Invalid initial state {other}"))),
    }
}

async fn create_connector(
    State(s): State<AppState>,
    Json(body): Json<JsonValue>,
) -> ApiResult<(StatusCode, Json<JsonValue>)> {
    let config_json = body
        .get("config")
        .ok_or_else(|| bad_request("Connector config is missing"))?;
    let mut config = config_from_json(config_json)?;
    let name = body
        .get("name")
        .and_then(JsonValue::as_str)
        .map(String::from)
        .or_else(|| config.get("name").map(String::from))
        .filter(|n| !n.trim().is_empty())
        .ok_or_else(|| bad_request("Connector name must not be empty"))?;
    if let Some(n) = config.get("name")
        && n != name
    {
        return Err(bad_request(format!(
            "Connector name configuration ({n}) doesn't match connector name in the URL ({name})"
        )));
    }
    config.insert("name", name.clone());
    let initial = parse_initial_state(body.get("initial_state"))?;
    let (_, info) = s
        .herder
        .put_connector_config(&name, config, false, initial)
        .await?;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::to_value(info).unwrap_or_default()),
    ))
}

async fn get_connector(
    State(s): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<Json<JsonValue>> {
    let info = s.herder.connector_info(&name).await?;
    Ok(Json(serde_json::to_value(info).unwrap_or_default()))
}

async fn get_config(
    State(s): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<Json<BTreeMap<String, String>>> {
    Ok(Json(s.herder.connector_info(&name).await?.config))
}

async fn put_config(
    State(s): State<AppState>,
    Path(name): Path<String>,
    Json(body): Json<JsonValue>,
) -> ApiResult<(StatusCode, Json<JsonValue>)> {
    let config = config_from_json(&body)?;
    if let Some(n) = config.get("name")
        && n != name
    {
        return Err(bad_request(format!(
            "Connector name configuration ({n}) doesn't match connector name in the URL ({name})"
        )));
    }
    let (created, info) = s
        .herder
        .put_connector_config(&name, config, true, None)
        .await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(serde_json::to_value(info).unwrap_or_default())))
}

/// `PATCH /connectors/{name}/config` (KIP-477): merge, `null` removes.
async fn patch_config(
    State(s): State<AppState>,
    Path(name): Path<String>,
    Json(body): Json<JsonValue>,
) -> ApiResult<Json<JsonValue>> {
    let patch = body
        .as_object()
        .ok_or_else(|| bad_request("Connector configuration must be a JSON object"))?;
    let mut config = ConfigMap(s.herder.connector_info(&name).await?.config);
    for (k, v) in patch {
        match v {
            JsonValue::Null => {
                config.remove(k);
            }
            JsonValue::String(s) => config.insert(k.clone(), s.clone()),
            other => config.insert(k.clone(), other.to_string()),
        }
    }
    let (_, info) = s
        .herder
        .put_connector_config(&name, config, true, None)
        .await?;
    Ok(Json(serde_json::to_value(info).unwrap_or_default()))
}

async fn delete_connector(
    State(s): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<StatusCode> {
    s.herder.delete_connector(&name).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn connector_status(
    State(s): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<Json<JsonValue>> {
    let st = s.herder.connector_status(&name).await?;
    Ok(Json(serde_json::to_value(st).unwrap_or_default()))
}

#[derive(Deserialize, Default)]
struct RestartQuery {
    #[serde(rename = "includeTasks", default)]
    include_tasks: bool,
    #[serde(rename = "onlyFailed", default)]
    only_failed: bool,
}

async fn restart_connector(
    State(s): State<AppState>,
    Path(name): Path<String>,
    Query(q): Query<RestartQuery>,
) -> ApiResult<Response> {
    s.herder
        .restart_connector(RestartRequest {
            connector: name.clone(),
            include_tasks: q.include_tasks,
            only_failed: q.only_failed,
        })
        .await?;
    if !q.include_tasks && !q.only_failed {
        return Ok(StatusCode::NO_CONTENT.into_response());
    }
    let st = s.herder.connector_status(&name).await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(serde_json::to_value(st).unwrap_or_default()),
    )
        .into_response())
}

async fn set_state(s: &AppState, name: &str, state: TargetState) -> ApiResult<()> {
    s.herder.set_target_state(name, state).await?;
    Ok(())
}

async fn pause_connector(
    State(s): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<StatusCode> {
    set_state(&s, &name, TargetState::Paused).await?;
    Ok(StatusCode::ACCEPTED)
}

async fn resume_connector(
    State(s): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<StatusCode> {
    set_state(&s, &name, TargetState::Started).await?;
    Ok(StatusCode::ACCEPTED)
}

async fn stop_connector(
    State(s): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<StatusCode> {
    set_state(&s, &name, TargetState::Stopped).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn task_configs(
    State(s): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<Json<JsonValue>> {
    let tasks = s.herder.task_configs(&name).await?;
    Ok(Json(JsonValue::Array(
        tasks
            .into_iter()
            .map(|(id, config)| json!({ "id": id, "config": config }))
            .collect(),
    )))
}

fn task_id(name: String, task: String) -> ApiResult<ConnectorTaskId> {
    let task = task
        .parse()
        .map_err(|_| bad_request(format!("Invalid task id {task}")))?;
    Ok(ConnectorTaskId::new(name, task))
}

async fn task_status(
    State(s): State<AppState>,
    Path((name, task)): Path<(String, String)>,
) -> ApiResult<Json<JsonValue>> {
    let id = task_id(name, task)?;
    let st = s.herder.task_status(&id).await?;
    Ok(Json(serde_json::to_value(st).unwrap_or_default()))
}

async fn restart_task(
    State(s): State<AppState>,
    Path((name, task)): Path<(String, String)>,
    headers: HeaderMap,
) -> ApiResult<StatusCode> {
    let id = task_id(name, task)?;
    match s.herder.restart_task(&id).await {
        Ok(()) => Ok(StatusCode::NO_CONTENT),
        Err(HerderError::NotOwner(owner)) if !headers.contains_key(FORWARDED) => {
            forward(
                &s,
                &owner,
                Method::POST,
                &format!("/connectors/{}/tasks/{}/restart", id.connector, id.task),
            )
            .await
        }
        Err(e) => Err(e.into()),
    }
}

/// Forwards a request to the worker that owns the resource.
async fn forward(s: &AppState, owner: &str, method: Method, path: &str) -> ApiResult<StatusCode> {
    let base = if owner.starts_with("http") {
        owner.trim_end_matches('/').to_string()
    } else {
        format!("http://{owner}")
    };
    let url = format!("{base}{path}");
    let resp = s
        .http
        .request(method, &url)
        .header(FORWARDED, "true")
        .send()
        .await
        .map_err(|e| {
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("forwarding to {url} failed: {e}"),
            )
        })?;
    let status = resp.status().as_u16();
    if (200..300).contains(&status) {
        Ok(StatusCode::from_u16(status).unwrap_or(StatusCode::NO_CONTENT))
    } else {
        let text = resp.text().await.unwrap_or_default();
        Err(ApiError(
            StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            text,
        ))
    }
}

#[derive(Deserialize, Default)]
struct PluginsQuery {
    #[serde(rename = "connectorsOnly", default)]
    _connectors_only: Option<bool>,
}

async fn list_plugins(
    State(s): State<AppState>,
    Query(_q): Query<PluginsQuery>,
) -> ApiResult<Json<JsonValue>> {
    let plugins = s.herder.plugins().await?;
    Ok(Json(serde_json::to_value(plugins).unwrap_or_default()))
}

fn key_definition(k: &franzoxide_plugin_sdk::ConfigKey) -> JsonValue {
    json!({
        "name": k.name,
        "type": k.config_type.as_str(),
        "required": k.required,
        "default_value": k.default_value,
        "importance": k.importance,
        "documentation": k.documentation,
        "group": if k.group.is_empty() { JsonValue::Null } else { json!(k.group) },
        "width": k.width,
        "display_name": k.display_name,
        "dependents": k.dependents,
        "order": k.order_in_group,
    })
}

async fn plugin_config(
    State(s): State<AppState>,
    Path(class): Path<String>,
) -> ApiResult<Json<JsonValue>> {
    let v = s.herder.validate(&class, ConfigMap::new()).await?;
    Ok(Json(JsonValue::Array(
        v.keys.iter().map(key_definition).collect(),
    )))
}

fn config_infos(v: &Validation) -> JsonValue {
    let mut groups: Vec<String> = Vec::new();
    for k in &v.keys {
        if !k.group.is_empty() && !groups.contains(&k.group) {
            groups.push(k.group.clone());
        }
    }
    let configs: Vec<JsonValue> = v
        .values
        .iter()
        .map(|value| {
            let definition = v
                .keys
                .iter()
                .find(|k| k.name == value.name)
                .map(key_definition)
                .unwrap_or_else(|| json!({ "name": value.name }));
            json!({
                "definition": definition,
                "value": {
                    "name": value.name,
                    "value": value.value,
                    "recommended_values": value.recommended_values,
                    "errors": value.errors,
                    "visible": value.visible,
                }
            })
        })
        .collect();
    json!({
        "name": v.class,
        "error_count": v.error_count,
        "groups": groups,
        "configs": configs,
    })
}

async fn validate_config(
    State(s): State<AppState>,
    Path(class): Path<String>,
    Json(body): Json<JsonValue>,
) -> ApiResult<Json<JsonValue>> {
    let config = config_from_json(&body)?;
    if let Some(c) = config.get("connector.class")
        && !c.ends_with(&class)
        && !class.ends_with(c)
    {
        return Err(bad_request(
            "Connector class in the URL does not match connector.class in the configuration",
        ));
    }
    let v = s.herder.validate(&class, config).await?;
    Ok(Json(config_infos(&v)))
}
