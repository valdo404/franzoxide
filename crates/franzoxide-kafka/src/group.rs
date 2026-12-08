//! Group membership through the Kafka group coordinator, with the messages
//! of the `kafka-protocol` crate over a plain TCP connection
//! (`security.protocol=PLAINTEXT`).

use std::time::Duration;

use async_trait::async_trait;
use bytes::{Buf, Bytes, BytesMut};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::{
    ApiKey, ApiVersionsRequest, FindCoordinatorRequest, GroupId, HeartbeatRequest,
    JoinGroupRequest, LeaveGroupRequest, RequestHeader, ResponseHeader, SyncGroupRequest,
    join_group_request::JoinGroupRequestProtocol, leave_group_request::MemberIdentity,
    sync_group_request::SyncGroupRequestAssignment,
};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use franzoxide_backbone::{GroupClient, GroupError, GroupResult, JoinOutcome};

/// Connection settings of a [`KafkaGroupClient`].
#[derive(Debug, Clone)]
pub struct KafkaGroupConfig {
    pub bootstrap_servers: Vec<String>,
    pub group_id: String,
    pub client_id: String,
    pub session_timeout: Duration,
    pub rebalance_timeout: Duration,
    pub request_timeout: Duration,
    /// Protocol type and name (`connect` and `default` for the eager
    /// Connect protocol).
    pub protocol_type: String,
    pub protocol: String,
}

/// Highest versions this client implements.
const SUPPORTED: [(ApiKey, i16); 6] = [
    (ApiKey::ApiVersions, 3),
    (ApiKey::FindCoordinator, 3),
    (ApiKey::JoinGroup, 7),
    (ApiKey::SyncGroup, 5),
    (ApiKey::Heartbeat, 4),
    (ApiKey::LeaveGroup, 4),
];

struct Connection {
    stream: TcpStream,
    correlation: i32,
    client_id: String,
    timeout: Duration,
    /// Negotiated version per API key.
    versions: Vec<(i16, i16)>,
}

fn retriable(e: impl std::fmt::Display) -> GroupError {
    GroupError::Retriable(e.to_string())
}

impl Connection {
    async fn open(address: &str, client_id: &str, timeout: Duration) -> GroupResult<Self> {
        let stream = tokio::time::timeout(timeout, TcpStream::connect(address))
            .await
            .map_err(|_| retriable(format!("timeout connecting to {address}")))?
            .map_err(|e| retriable(format!("cannot connect to {address}: {e}")))?;
        stream.set_nodelay(true).ok();
        let mut conn = Connection {
            stream,
            correlation: 0,
            client_id: client_id.to_string(),
            timeout,
            versions: Vec::new(),
        };
        conn.negotiate().await?;
        Ok(conn)
    }

    async fn negotiate(&mut self) -> GroupResult<()> {
        let req = ApiVersionsRequest::default()
            .with_client_software_name(StrBytes::from_static_str("franzoxide"))
            .with_client_software_version(StrBytes::from_static_str(env!("CARGO_PKG_VERSION")));
        let mut resp = self.send_versioned(&req, 3).await?;
        if resp.error_code == 35 {
            // UNSUPPORTED_VERSION: old broker, answers with v0.
            resp = self
                .send_versioned(&ApiVersionsRequest::default(), 0)
                .await?;
        }
        if let Some(e) = ResponseError::try_from_code(resp.error_code) {
            return Err(GroupError::Fatal(format!("ApiVersions failed: {e}")));
        }
        for (key, ours) in SUPPORTED {
            let key = key as i16;
            let theirs = resp
                .api_keys
                .iter()
                .find(|k| k.api_key == key)
                .ok_or_else(|| GroupError::Fatal(format!("broker does not support API {key}")))?;
            let v = ours.min(theirs.max_version);
            if v < theirs.min_version {
                return Err(GroupError::Fatal(format!(
                    "no common version for API {key} (broker {}..{}, client ..{ours})",
                    theirs.min_version, theirs.max_version
                )));
            }
            self.versions.push((key, v));
        }
        Ok(())
    }

    fn version_of<R: Request>(&self) -> i16 {
        self.versions
            .iter()
            .find(|(k, _)| *k == R::KEY)
            .map(|(_, v)| *v)
            .unwrap_or(0)
    }

    async fn send<R: Request>(&mut self, req: &R) -> GroupResult<R::Response> {
        let v = self.version_of::<R>();
        self.send_versioned(req, v).await
    }

    async fn send_versioned<R: Request>(
        &mut self,
        req: &R,
        version: i16,
    ) -> GroupResult<R::Response> {
        self.correlation = self.correlation.wrapping_add(1);
        let header = RequestHeader::default()
            .with_request_api_key(R::KEY)
            .with_request_api_version(version)
            .with_correlation_id(self.correlation)
            .with_client_id(Some(StrBytes::from_string(self.client_id.clone())));
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[0; 4]);
        header
            .encode(&mut buf, R::header_version(version))
            .and_then(|_| req.encode(&mut buf, version))
            .map_err(|e| GroupError::Fatal(format!("encode error: {e}")))?;
        let len = (buf.len() - 4) as i32;
        buf[..4].copy_from_slice(&len.to_be_bytes());

        let io = async {
            self.stream.write_all(&buf).await?;
            let size = self.stream.read_i32().await?;
            let mut body = vec![0u8; size.max(0) as usize];
            self.stream.read_exact(&mut body).await?;
            Ok::<_, std::io::Error>(Bytes::from(body))
        };
        let mut body = tokio::time::timeout(self.timeout, io)
            .await
            .map_err(|_| retriable("request timed out"))?
            .map_err(retriable)?;
        let header = ResponseHeader::decode(&mut body, R::Response::header_version(version))
            .map_err(retriable)?;
        if header.correlation_id != self.correlation {
            return Err(retriable("correlation id mismatch"));
        }
        let resp = R::Response::decode(&mut body, version).map_err(retriable)?;
        if body.has_remaining() {
            tracing::trace!(remaining = body.remaining(), "trailing bytes in response");
        }
        Ok(resp)
    }
}

/// Member of the group of workers, coordinated by a Kafka broker.
pub struct KafkaGroupClient {
    config: KafkaGroupConfig,
    coordinator: Option<Connection>,
    member_id: String,
}

fn group_error(code: i16, op: &str) -> Option<GroupError> {
    let e = ResponseError::try_from_code(code)?;
    Some(match e {
        ResponseError::RebalanceInProgress | ResponseError::IllegalGeneration => {
            GroupError::Rebalance
        }
        ResponseError::UnknownMemberId | ResponseError::FencedInstanceId => {
            GroupError::UnknownMember
        }
        e if e.is_retriable() => GroupError::Retriable(format!("{op}: {e}")),
        e => GroupError::Fatal(format!("{op}: {e}")),
    })
}

impl KafkaGroupClient {
    pub fn new(config: KafkaGroupConfig) -> Self {
        KafkaGroupClient {
            config,
            coordinator: None,
            member_id: String::new(),
        }
    }

    fn group_id(&self) -> GroupId {
        GroupId(StrBytes::from_string(self.config.group_id.clone()))
    }

    /// Connection to the group coordinator, found through a bootstrap server.
    async fn coordinator(&mut self) -> GroupResult<&mut Connection> {
        if self.coordinator.is_none() {
            let mut last = GroupError::Retriable("no bootstrap server".into());
            for server in &self.config.bootstrap_servers {
                match self.find_coordinator(server).await {
                    Ok(conn) => {
                        self.coordinator = Some(conn);
                        break;
                    }
                    Err(e) => last = e,
                }
            }
            if self.coordinator.is_none() {
                return Err(last);
            }
        }
        Ok(self.coordinator.as_mut().expect("set above"))
    }

    async fn find_coordinator(&self, server: &str) -> GroupResult<Connection> {
        let timeout = self.config.request_timeout;
        let mut bootstrap = Connection::open(server, &self.config.client_id, timeout).await?;
        let req = FindCoordinatorRequest::default()
            .with_key(StrBytes::from_string(self.config.group_id.clone()))
            .with_key_type(0);
        let resp = bootstrap.send(&req).await?;
        if let Some(e) = group_error(resp.error_code, "FindCoordinator") {
            return Err(match e {
                GroupError::Fatal(m) => GroupError::Retriable(m),
                e => e,
            });
        }
        let address = format!("{}:{}", resp.host.as_str(), resp.port);
        tracing::debug!(%address, "found group coordinator");
        Connection::open(&address, &self.config.client_id, timeout).await
    }

    /// Runs a request on the coordinator; forgets it on errors that mean it
    /// moved or the connection broke.
    async fn call<R: Request>(
        &mut self,
        req: R,
        op: &str,
        code: impl Fn(&R::Response) -> i16,
    ) -> GroupResult<R::Response> {
        let conn = self.coordinator().await?;
        match conn.send(&req).await {
            Ok(resp) => {
                let c = code(&resp);
                if matches!(c, 14..=16) {
                    // COORDINATOR_LOAD_IN_PROGRESS / NOT_AVAILABLE / NOT_COORDINATOR
                    self.coordinator = None;
                }
                match group_error(c, op) {
                    Some(e) => Err(e),
                    None => Ok(resp),
                }
            }
            Err(e) => {
                self.coordinator = None;
                Err(e)
            }
        }
    }
}

#[async_trait]
impl GroupClient for KafkaGroupClient {
    async fn join(&mut self, metadata: Bytes) -> GroupResult<JoinOutcome> {
        // The broker holds JoinGroup until the rebalance completes.
        let saved_timeout = self.config.request_timeout;
        let join_timeout = self.config.rebalance_timeout + Duration::from_secs(5);
        loop {
            let req = JoinGroupRequest::default()
                .with_group_id(self.group_id())
                .with_session_timeout_ms(self.config.session_timeout.as_millis() as i32)
                .with_rebalance_timeout_ms(self.config.rebalance_timeout.as_millis() as i32)
                .with_member_id(StrBytes::from_string(self.member_id.clone()))
                .with_protocol_type(StrBytes::from_string(self.config.protocol_type.clone()))
                .with_protocols(vec![
                    JoinGroupRequestProtocol::default()
                        .with_name(StrBytes::from_string(self.config.protocol.clone()))
                        .with_metadata(metadata.clone()),
                ]);
            if let Ok(conn) = self.coordinator().await {
                conn.timeout = join_timeout;
            }
            // MEMBER_ID_REQUIRED (79) carries the id to rejoin with.
            let result = self
                .call(req, "JoinGroup", |r| {
                    if r.error_code == 79 { 0 } else { r.error_code }
                })
                .await;
            if let Some(conn) = self.coordinator.as_mut() {
                conn.timeout = saved_timeout;
            }
            match result {
                Ok(resp) if resp.error_code == 79 => {
                    self.member_id = resp.member_id.as_str().to_string();
                }
                Ok(resp) => {
                    self.member_id = resp.member_id.as_str().to_string();
                    return Ok(JoinOutcome {
                        generation: resp.generation_id,
                        member_id: self.member_id.clone(),
                        leader_id: resp.leader.as_str().to_string(),
                        members: resp
                            .members
                            .into_iter()
                            .map(|m| (m.member_id.as_str().to_string(), m.metadata))
                            .collect(),
                    });
                }
                Err(GroupError::UnknownMember) => {
                    self.member_id.clear();
                    return Err(GroupError::UnknownMember);
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn sync(
        &mut self,
        generation: i32,
        assignments: Vec<(String, Bytes)>,
    ) -> GroupResult<Bytes> {
        let req = SyncGroupRequest::default()
            .with_group_id(self.group_id())
            .with_generation_id(generation)
            .with_member_id(StrBytes::from_string(self.member_id.clone()))
            .with_protocol_type(Some(StrBytes::from_string(
                self.config.protocol_type.clone(),
            )))
            .with_protocol_name(Some(StrBytes::from_string(self.config.protocol.clone())))
            .with_assignments(
                assignments
                    .into_iter()
                    .map(|(id, a)| {
                        SyncGroupRequestAssignment::default()
                            .with_member_id(StrBytes::from_string(id))
                            .with_assignment(a)
                    })
                    .collect(),
            );
        let resp = self.call(req, "SyncGroup", |r| r.error_code).await?;
        Ok(resp.assignment)
    }

    async fn heartbeat(&mut self, generation: i32) -> GroupResult<()> {
        let req = HeartbeatRequest::default()
            .with_group_id(self.group_id())
            .with_generation_id(generation)
            .with_member_id(StrBytes::from_string(self.member_id.clone()));
        let result = self
            .call(req, "Heartbeat", |r| r.error_code)
            .await
            .map(|_| ());
        if matches!(result, Err(GroupError::UnknownMember)) {
            self.member_id.clear();
        }
        result
    }

    async fn leave(&mut self) -> GroupResult<()> {
        if self.member_id.is_empty() {
            return Ok(());
        }
        let member_id = StrBytes::from_string(self.member_id.clone());
        let version = self.coordinator().await?.version_of::<LeaveGroupRequest>();
        let req = LeaveGroupRequest::default().with_group_id(self.group_id());
        // v0-2 name a single member, v3+ a list.
        let req = if version < 3 {
            req.with_member_id(member_id)
        } else {
            req.with_members(vec![MemberIdentity::default().with_member_id(member_id)])
        };
        self.member_id.clear();
        self.call(req, "LeaveGroup", |r| r.error_code)
            .await
            .map(|_| ())
    }
}
