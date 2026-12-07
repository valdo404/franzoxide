//! `franzoxide.admin.v1.Admin`: typed gRPC mirror of the REST API.

use franzoxide_config::ConfigMap;
use franzoxide_proto::admin::v1 as pb;
use franzoxide_proto::admin::v1::admin_server::{Admin, AdminServer};
use tonic::{Request, Response, Status};

use crate::herder::{ConnectorInfo, HerderError, HerderHandle, StateInfo};
use crate::store::{ConnectorTaskId, RestartRequest, TargetState};

/// The admin service.
pub struct AdminService {
    herder: HerderHandle,
}

impl AdminService {
    pub fn server(herder: HerderHandle) -> AdminServer<AdminService> {
        AdminServer::new(AdminService { herder })
    }
}

fn status(e: HerderError) -> Status {
    match e {
        HerderError::NotFound(m) => Status::not_found(m),
        HerderError::Conflict(m) => Status::already_exists(m),
        HerderError::BadRequest(m) => Status::invalid_argument(m),
        HerderError::NotOwner(owner) => {
            Status::failed_precondition(format!("request must be sent to {owner}"))
        }
        HerderError::Internal(m) => Status::internal(m),
    }
}

fn info_to_proto(i: ConnectorInfo) -> pb::ConnectorInfo {
    pb::ConnectorInfo {
        name: i.name,
        config: i.config.into_iter().collect(),
        tasks: i.tasks.iter().map(|t| t.task as i32).collect(),
        r#type: i.connector_type,
    }
}

fn state_to_proto(s: StateInfo) -> pb::State {
    pb::State {
        state: s.state,
        worker_id: s.worker_id,
        trace: s.trace.unwrap_or_default(),
    }
}

type Rpc<T> = Result<Response<T>, Status>;

#[tonic::async_trait]
impl Admin for AdminService {
    async fn server_info(&self, _: Request<pb::ServerInfoRequest>) -> Rpc<pb::ServerInfoResponse> {
        let (worker_id, cluster) = self.herder.server_info().await.map_err(status)?;
        Ok(Response::new(pb::ServerInfoResponse {
            version: env!("CARGO_PKG_VERSION").into(),
            commit: option_env!("FRANZOXIDE_GIT_SHA")
                .unwrap_or("unknown")
                .into(),
            kafka_cluster_id: cluster,
            worker_id,
        }))
    }

    async fn list_connectors(
        &self,
        _: Request<pb::ListConnectorsRequest>,
    ) -> Rpc<pb::ListConnectorsResponse> {
        let names = self.herder.connectors().await.map_err(status)?;
        Ok(Response::new(pb::ListConnectorsResponse { names }))
    }

    async fn get_connector(&self, r: Request<pb::ConnectorRef>) -> Rpc<pb::ConnectorInfo> {
        let info = self
            .herder
            .connector_info(&r.into_inner().name)
            .await
            .map_err(status)?;
        Ok(Response::new(info_to_proto(info)))
    }

    async fn put_connector_config(
        &self,
        r: Request<pb::PutConnectorConfigRequest>,
    ) -> Rpc<pb::PutConnectorConfigResponse> {
        let r = r.into_inner();
        let config: ConfigMap = r.config.into_iter().collect();
        let (created, info) = self
            .herder
            .put_connector_config(&r.name, config, true, None)
            .await
            .map_err(status)?;
        Ok(Response::new(pb::PutConnectorConfigResponse {
            created,
            info: Some(info_to_proto(info)),
        }))
    }

    async fn delete_connector(&self, r: Request<pb::ConnectorRef>) -> Rpc<pb::Empty> {
        self.herder
            .delete_connector(&r.into_inner().name)
            .await
            .map_err(status)?;
        Ok(Response::new(pb::Empty {}))
    }

    async fn get_connector_status(&self, r: Request<pb::ConnectorRef>) -> Rpc<pb::ConnectorStatus> {
        let s = self
            .herder
            .connector_status(&r.into_inner().name)
            .await
            .map_err(status)?;
        Ok(Response::new(pb::ConnectorStatus {
            name: s.name,
            connector: Some(state_to_proto(s.connector)),
            tasks: s
                .tasks
                .into_iter()
                .map(|t| pb::TaskState {
                    id: t.id.unwrap_or_default() as i32,
                    state: Some(state_to_proto(t)),
                })
                .collect(),
            r#type: s.connector_type,
        }))
    }

    async fn pause_connector(&self, r: Request<pb::ConnectorRef>) -> Rpc<pb::Empty> {
        self.target(r, TargetState::Paused).await
    }

    async fn resume_connector(&self, r: Request<pb::ConnectorRef>) -> Rpc<pb::Empty> {
        self.target(r, TargetState::Started).await
    }

    async fn stop_connector(&self, r: Request<pb::ConnectorRef>) -> Rpc<pb::Empty> {
        self.target(r, TargetState::Stopped).await
    }

    async fn restart_connector(&self, r: Request<pb::RestartConnectorRequest>) -> Rpc<pb::Empty> {
        let r = r.into_inner();
        self.herder
            .restart_connector(RestartRequest {
                connector: r.name,
                include_tasks: r.include_tasks,
                only_failed: r.only_failed,
            })
            .await
            .map_err(status)?;
        Ok(Response::new(pb::Empty {}))
    }

    async fn restart_task(&self, r: Request<pb::TaskRef>) -> Rpc<pb::Empty> {
        let r = r.into_inner();
        let task =
            u32::try_from(r.task).map_err(|_| Status::invalid_argument("negative task id"))?;
        self.herder
            .restart_task(&ConnectorTaskId::new(r.connector, task))
            .await
            .map_err(status)?;
        Ok(Response::new(pb::Empty {}))
    }

    async fn list_plugins(
        &self,
        _: Request<pb::ListPluginsRequest>,
    ) -> Rpc<pb::ListPluginsResponse> {
        let plugins = self.herder.plugins().await.map_err(status)?;
        Ok(Response::new(pb::ListPluginsResponse {
            plugins: plugins
                .into_iter()
                .map(|p| pb::PluginInfo {
                    class_name: p.class_name,
                    r#type: p.connector_type,
                    version: p.version,
                    transport: p.transport,
                })
                .collect(),
        }))
    }

    async fn validate_config(
        &self,
        r: Request<pb::ValidateConfigRequest>,
    ) -> Rpc<pb::ValidateConfigResponse> {
        let r = r.into_inner();
        let v = self
            .herder
            .validate(&r.class_name, r.config.into_iter().collect())
            .await
            .map_err(status)?;
        Ok(Response::new(pb::ValidateConfigResponse {
            class_name: v.class,
            error_count: v.error_count as i32,
            configs: v
                .values
                .into_iter()
                .map(|c| pb::ConfigValidation {
                    name: c.name,
                    value: c.value,
                    errors: c.errors,
                })
                .collect(),
        }))
    }
}

impl AdminService {
    async fn target(&self, r: Request<pb::ConnectorRef>, state: TargetState) -> Rpc<pb::Empty> {
        self.herder
            .set_target_state(&r.into_inner().name, state)
            .await
            .map_err(status)?;
        Ok(Response::new(pb::Empty {}))
    }
}
