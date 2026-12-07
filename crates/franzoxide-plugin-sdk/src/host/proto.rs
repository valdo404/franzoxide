//! Handles backed by protocol messages, shared by every non-native transport
//! (gRPC streams, JNI calls), and the matching server-side dispatchers.

use std::collections::BTreeMap;

use async_trait::async_trait;
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::{ConnectRecord, TopicPartition, Value};
use franzoxide_proto::plugin::v1 as pb;
use tokio::sync::mpsc;

use super::{ConnectorHandle, SinkTaskHandle, SourceTaskHandle};
use crate::api::*;
use crate::convert::*;

/// One request/response exchange on a session (a stream or a JNI session).
#[async_trait]
pub trait Exchange<Req, Resp>: Send {
    async fn exchange(&mut self, request: Req) -> ConnectResult<Resp>;
}

fn protocol_error(what: &str) -> ConnectError {
    ConnectError::new(format!(
        "plugin protocol error: unexpected response to {what}"
    ))
}

// ---------------------------------------------------------------------------
// Client side
// ---------------------------------------------------------------------------

/// Connector handle speaking `ConnectorRequest`/`ConnectorResponse`.
pub struct ProtoConnectorHandle<E> {
    exchange: E,
    events: Option<mpsc::UnboundedReceiver<()>>,
}

impl<E> ProtoConnectorHandle<E> {
    pub fn new(exchange: E, events: Option<mpsc::UnboundedReceiver<()>>) -> Self {
        ProtoConnectorHandle { exchange, events }
    }
}

impl<E: Exchange<pb::ConnectorRequest, pb::ConnectorResponse>> ProtoConnectorHandle<E> {
    async fn call(
        &mut self,
        kind: pb::connector_request::Kind,
    ) -> ConnectResult<pb::connector_response::Kind> {
        let resp = self
            .exchange
            .exchange(pb::ConnectorRequest {
                request_id: 0,
                kind: Some(kind),
            })
            .await?;
        match resp.kind {
            Some(pb::connector_response::Kind::Error(e)) => Err(error_from_proto(&e)),
            Some(k) => Ok(k),
            None => Err(protocol_error("connector request")),
        }
    }
}

#[async_trait]
impl<E: Exchange<pb::ConnectorRequest, pb::ConnectorResponse>> ConnectorHandle
    for ProtoConnectorHandle<E>
{
    async fn start(&mut self, class: &str, name: &str, config: &ConfigMap) -> ConnectResult<()> {
        self.call(pb::connector_request::Kind::Start(pb::StartConnector {
            class_name: class.into(),
            connector_name: name.into(),
            config: config_to_proto(config),
        }))
        .await
        .map(|_| ())
    }

    async fn task_configs(&mut self, max_tasks: u32) -> ConnectResult<Vec<ConfigMap>> {
        match self
            .call(pb::connector_request::Kind::TaskConfigs(
                pb::GetTaskConfigs { max_tasks },
            ))
            .await?
        {
            pb::connector_response::Kind::TaskConfigs(t) => Ok(t
                .tasks
                .iter()
                .map(|t| config_from_proto(&t.config))
                .collect()),
            _ => Err(protocol_error("task_configs")),
        }
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        self.call(pb::connector_request::Kind::Stop(pb::Stop {}))
            .await
            .map(|_| ())
    }

    fn take_reconfiguration_events(&mut self) -> Option<mpsc::UnboundedReceiver<()>> {
        self.events.take()
    }
}

/// Sink task handle speaking `SinkTaskRequest`/`SinkTaskResponse`.
pub struct ProtoSinkHandle<E> {
    exchange: E,
}

impl<E> ProtoSinkHandle<E> {
    pub fn new(exchange: E) -> Self {
        ProtoSinkHandle { exchange }
    }
}

impl<E: Exchange<pb::SinkTaskRequest, pb::SinkTaskResponse>> ProtoSinkHandle<E> {
    async fn call(
        &mut self,
        kind: pb::sink_task_request::Kind,
    ) -> ConnectResult<(pb::sink_task_response::Kind, SinkContextActions)> {
        let resp = self
            .exchange
            .exchange(pb::SinkTaskRequest {
                request_id: 0,
                kind: Some(kind),
            })
            .await?;
        let actions = actions_from_proto(resp.actions.as_ref());
        match resp.kind {
            Some(pb::sink_task_response::Kind::Error(e)) => {
                let mut err = error_from_proto(&e);
                err.retry_after_ms = actions.retry_timeout_ms;
                Err(err)
            }
            Some(k) => Ok((k, actions)),
            None => Err(protocol_error("sink request")),
        }
    }
}

#[async_trait]
impl<E: Exchange<pb::SinkTaskRequest, pb::SinkTaskResponse>> SinkTaskHandle for ProtoSinkHandle<E> {
    async fn start(
        &mut self,
        class: &str,
        connector: &str,
        task_id: i32,
        config: &ConfigMap,
    ) -> ConnectResult<SinkContextActions> {
        self.call(pb::sink_task_request::Kind::Start(pb::StartTask {
            class_name: class.into(),
            connector_name: connector.into(),
            task_id,
            config: config_to_proto(config),
            offsets: Vec::new(),
        }))
        .await
        .map(|(_, a)| a)
    }

    async fn open(&mut self, partitions: &[TopicPartition]) -> ConnectResult<SinkContextActions> {
        self.call(pb::sink_task_request::Kind::Open(pb::Partitions {
            partitions: partitions.iter().map(tp_to_proto).collect(),
        }))
        .await
        .map(|(_, a)| a)
    }

    async fn close(&mut self, partitions: &[TopicPartition]) -> ConnectResult<SinkContextActions> {
        self.call(pb::sink_task_request::Kind::Close(pb::Partitions {
            partitions: partitions.iter().map(tp_to_proto).collect(),
        }))
        .await
        .map(|(_, a)| a)
    }

    async fn put(&mut self, records: Vec<ConnectRecord>) -> ConnectResult<SinkContextActions> {
        self.call(pb::sink_task_request::Kind::Put(pb::RecordBatch {
            records: records
                .iter()
                .map(franzoxide_connect_data::record_to_proto)
                .collect(),
        }))
        .await
        .map(|(_, a)| a)
    }

    async fn pre_commit(
        &mut self,
        offsets: BTreeMap<TopicPartition, i64>,
    ) -> ConnectResult<(BTreeMap<TopicPartition, i64>, SinkContextActions)> {
        match self
            .call(pb::sink_task_request::Kind::PreCommit(pb::PreCommit {
                offsets: offsets_to_proto(&offsets),
            }))
            .await?
        {
            (pb::sink_task_response::Kind::Committable(c), a) => {
                Ok((offsets_from_proto(&c.offsets), a))
            }
            _ => Err(protocol_error("pre_commit")),
        }
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        self.call(pb::sink_task_request::Kind::Stop(pb::Stop {}))
            .await
            .map(|_| ())
    }
}

/// Source task handle speaking `SourceTaskRequest`/`SourceTaskResponse`.
pub struct ProtoSourceHandle<E> {
    exchange: E,
}

impl<E> ProtoSourceHandle<E> {
    pub fn new(exchange: E) -> Self {
        ProtoSourceHandle { exchange }
    }
}

impl<E: Exchange<pb::SourceTaskRequest, pb::SourceTaskResponse>> ProtoSourceHandle<E> {
    async fn call(
        &mut self,
        kind: pb::source_task_request::Kind,
    ) -> ConnectResult<pb::source_task_response::Kind> {
        let resp = self
            .exchange
            .exchange(pb::SourceTaskRequest {
                request_id: 0,
                kind: Some(kind),
            })
            .await?;
        match resp.kind {
            Some(pb::source_task_response::Kind::Error(e)) => Err(error_from_proto(&e)),
            Some(k) => Ok(k),
            None => Err(protocol_error("source request")),
        }
    }
}

#[async_trait]
impl<E: Exchange<pb::SourceTaskRequest, pb::SourceTaskResponse>> SourceTaskHandle
    for ProtoSourceHandle<E>
{
    async fn start(
        &mut self,
        class: &str,
        connector: &str,
        task_id: i32,
        config: &ConfigMap,
        offsets: Vec<(Value, Value)>,
    ) -> ConnectResult<()> {
        self.call(pb::source_task_request::Kind::Start(pb::StartTask {
            class_name: class.into(),
            connector_name: connector.into(),
            task_id,
            config: config_to_proto(config),
            offsets: offsets
                .iter()
                .map(|(p, o)| pb::SourceOffset {
                    partition: Some(franzoxide_connect_data::value_to_proto(p)),
                    offset: Some(franzoxide_connect_data::value_to_proto(o)),
                })
                .collect(),
        }))
        .await
        .map(|_| ())
    }

    async fn poll(&mut self, max_records: u32) -> ConnectResult<Vec<ConnectRecord>> {
        match self
            .call(pb::source_task_request::Kind::Poll(pb::Poll {
                max_records,
            }))
            .await?
        {
            pb::source_task_response::Kind::Records(b) => b
                .records
                .iter()
                .map(|r| franzoxide_connect_data::record_from_proto(r).map_err(ConnectError::from))
                .collect(),
            pb::source_task_response::Kind::Ok(_) => Ok(Vec::new()),
            _ => Err(protocol_error("poll")),
        }
    }

    async fn commit(&mut self, metadata: Vec<RecordMetadata>) -> ConnectResult<()> {
        self.call(pb::source_task_request::Kind::Commit(pb::CommitRecords {
            metadata: metadata.iter().map(metadata_to_proto).collect(),
        }))
        .await
        .map(|_| ())
    }

    async fn stop(&mut self) -> ConnectResult<()> {
        self.call(pb::source_task_request::Kind::Stop(pb::Stop {}))
            .await
            .map(|_| ())
    }
}

// ---------------------------------------------------------------------------
// Server side: dispatch requests to a handle
// ---------------------------------------------------------------------------

/// Executes a connector request on a handle and builds the response.
pub async fn handle_connector_request(
    handle: &mut dyn ConnectorHandle,
    req: pb::ConnectorRequest,
) -> pb::ConnectorResponse {
    use pb::connector_request::Kind as Rq;
    use pb::connector_response::Kind as Rs;
    let result: ConnectResult<Rs> = match req.kind {
        Some(Rq::Start(s)) => handle
            .start(
                &s.class_name,
                &s.connector_name,
                &config_from_proto(&s.config),
            )
            .await
            .map(|_| Rs::Ok(pb::Ok {})),
        Some(Rq::TaskConfigs(t)) => handle.task_configs(t.max_tasks).await.map(|tasks| {
            Rs::TaskConfigs(pb::TaskConfigs {
                tasks: tasks
                    .iter()
                    .map(|c| pb::TaskConfig {
                        config: config_to_proto(c),
                    })
                    .collect(),
            })
        }),
        Some(Rq::Stop(_)) => handle.stop().await.map(|_| Rs::Ok(pb::Ok {})),
        None => Err(ConnectError::new("empty connector request")),
    };
    pb::ConnectorResponse {
        request_id: req.request_id,
        kind: Some(result.unwrap_or_else(|e| Rs::Error(error_to_proto(&e)))),
    }
}

/// Executes a sink task request on a handle and builds the response.
pub async fn handle_sink_request(
    handle: &mut dyn SinkTaskHandle,
    req: pb::SinkTaskRequest,
) -> pb::SinkTaskResponse {
    use pb::sink_task_request::Kind as Rq;
    use pb::sink_task_response::Kind as Rs;
    let ok = || Rs::Ok(pb::Ok {});
    let result: ConnectResult<(Rs, SinkContextActions)> = match req.kind {
        Some(Rq::Start(s)) => handle
            .start(
                &s.class_name,
                &s.connector_name,
                s.task_id,
                &config_from_proto(&s.config),
            )
            .await
            .map(|a| (ok(), a)),
        Some(Rq::Open(p)) => {
            let tps: Vec<_> = p.partitions.iter().map(tp_from_proto).collect();
            handle.open(&tps).await.map(|a| (ok(), a))
        }
        Some(Rq::Close(p)) => {
            let tps: Vec<_> = p.partitions.iter().map(tp_from_proto).collect();
            handle.close(&tps).await.map(|a| (ok(), a))
        }
        Some(Rq::Put(b)) => {
            match b
                .records
                .iter()
                .map(franzoxide_connect_data::record_from_proto)
                .collect::<Result<Vec<_>, _>>()
            {
                Ok(records) => handle.put(records).await.map(|a| (ok(), a)),
                Err(e) => Err(e.into()),
            }
        }
        Some(Rq::PreCommit(p)) => {
            handle
                .pre_commit(offsets_from_proto(&p.offsets))
                .await
                .map(|(o, a)| {
                    (
                        Rs::Committable(pb::CommittableOffsets {
                            offsets: offsets_to_proto(&o),
                        }),
                        a,
                    )
                })
        }
        Some(Rq::Stop(_)) => handle
            .stop()
            .await
            .map(|_| (ok(), SinkContextActions::default())),
        None => Err(ConnectError::new("empty sink request")),
    };
    match result {
        Ok((kind, actions)) => pb::SinkTaskResponse {
            request_id: req.request_id,
            actions: (!actions.is_empty()).then(|| actions_to_proto(&actions)),
            kind: Some(kind),
        },
        Err(e) => pb::SinkTaskResponse {
            request_id: req.request_id,
            actions: e.retry_after_ms.map(|ms| pb::SinkContextActions {
                retry_timeout_ms: Some(ms),
                ..Default::default()
            }),
            kind: Some(Rs::Error(error_to_proto(&e))),
        },
    }
}

/// Executes a source task request on a handle and builds the response.
pub async fn handle_source_request(
    handle: &mut dyn SourceTaskHandle,
    req: pb::SourceTaskRequest,
) -> pb::SourceTaskResponse {
    use pb::source_task_request::Kind as Rq;
    use pb::source_task_response::Kind as Rs;
    let result: ConnectResult<Rs> = match req.kind {
        Some(Rq::Start(s)) => {
            let offsets = s
                .offsets
                .iter()
                .map(|o| {
                    let p = o.partition.as_ref().map_or(Ok(Value::Null), |v| {
                        franzoxide_connect_data::value_from_proto(v, None)
                    })?;
                    let off = o.offset.as_ref().map_or(Ok(Value::Null), |v| {
                        franzoxide_connect_data::value_from_proto(v, None)
                    })?;
                    Ok((p, off))
                })
                .collect::<Result<Vec<_>, franzoxide_connect_data::DataError>>();
            match offsets {
                Ok(offsets) => handle
                    .start(
                        &s.class_name,
                        &s.connector_name,
                        s.task_id,
                        &config_from_proto(&s.config),
                        offsets,
                    )
                    .await
                    .map(|_| Rs::Ok(pb::Ok {})),
                Err(e) => Err(e.into()),
            }
        }
        Some(Rq::Poll(p)) => handle.poll(p.max_records).await.map(|records| {
            Rs::Records(pb::RecordBatch {
                records: records
                    .iter()
                    .map(franzoxide_connect_data::record_to_proto)
                    .collect(),
            })
        }),
        Some(Rq::Commit(c)) => handle
            .commit(c.metadata.iter().map(metadata_from_proto).collect())
            .await
            .map(|_| Rs::Ok(pb::Ok {})),
        Some(Rq::Stop(_)) => handle.stop().await.map(|_| Rs::Ok(pb::Ok {})),
        None => Err(ConnectError::new("empty source request")),
    };
    pb::SourceTaskResponse {
        request_id: req.request_id,
        kind: Some(result.unwrap_or_else(|e| Rs::Error(error_to_proto(&e)))),
    }
}
