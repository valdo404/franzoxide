//! Google authentication of the REST catalog: OAuth2 access tokens from the
//! application default credentials (`GOOGLE_APPLICATION_CREDENTIALS`, the
//! metadata server, `gcloud`) or a service account key file, refreshed
//! before they expire. Used by the BigLake Iceberg REST catalog, through
//! which BigQuery reads the tables.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use gcp_auth::{CustomServiceAccount, TokenProvider};
use http::header::{AUTHORIZATION, HeaderName, HeaderValue};
use iceberg::{Error, ErrorKind, Result};
use iceberg_catalog_rest::{AuthManager, AuthSession, HttpClient, HttpRequest};

/// `rest.auth.type` value selecting Google authentication.
pub const AUTH_TYPE: &str = "google";
/// Service account key file (else the application default credentials).
pub const KEY_FILE: &str = "gcp.credentials-file";
/// Project billed for the requests (`x-goog-user-project`).
pub const PROJECT: &str = "gcp.project";

const SCOPE: &str = "https://www.googleapis.com/auth/cloud-platform";

#[derive(Debug, Default)]
pub struct GoogleAuthManager;

#[derive(Clone)]
struct GoogleSession {
    provider: Arc<dyn TokenProvider>,
    project: Option<HeaderValue>,
}

impl std::fmt::Debug for GoogleSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GoogleSession")
            .field("project", &self.project)
            .finish_non_exhaustive()
    }
}

fn auth_error(e: impl std::fmt::Display) -> Error {
    Error::new(
        ErrorKind::Unexpected,
        format!("Google authentication failed: {e}"),
    )
}

async fn session(props: &HashMap<String, String>) -> Result<GoogleSession> {
    let provider: Arc<dyn TokenProvider> = match props.get(KEY_FILE) {
        Some(path) => Arc::new(CustomServiceAccount::from_file(path).map_err(auth_error)?),
        None => gcp_auth::provider().await.map_err(auth_error)?,
    };
    let project = match props.get(PROJECT) {
        Some(p) => Some(HeaderValue::from_str(p).map_err(auth_error)?),
        None => provider
            .project_id()
            .await
            .ok()
            .and_then(|p| HeaderValue::from_str(&p).ok()),
    };
    Ok(GoogleSession { provider, project })
}

#[async_trait]
impl AuthManager for GoogleAuthManager {
    async fn init_session(
        &self,
        _client: &HttpClient,
        props: &HashMap<String, String>,
    ) -> Result<Box<dyn AuthSession>> {
        Ok(Box::new(session(props).await?))
    }

    async fn catalog_session(
        &self,
        _client: &HttpClient,
        props: &HashMap<String, String>,
    ) -> Result<Arc<dyn AuthSession>> {
        Ok(Arc::new(session(props).await?))
    }
}

#[async_trait]
impl AuthSession for GoogleSession {
    async fn authenticate(&self, request: &mut HttpRequest) -> Result<()> {
        // The provider caches the token until shortly before it expires.
        let token = self.provider.token(&[SCOPE]).await.map_err(auth_error)?;
        let headers = request.headers_mut();
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {}", token.as_str())).map_err(auth_error)?,
        );
        if let Some(project) = &self.project {
            headers.insert(
                HeaderName::from_static("x-goog-user-project"),
                project.clone(),
            );
        }
        Ok(())
    }
}
