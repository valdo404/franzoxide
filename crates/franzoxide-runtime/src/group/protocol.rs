//! `ConnectProtocol` (eager, v0): member metadata and assignments exchanged
//! through the group coordinator, byte-compatible with the Java worker.

use std::collections::BTreeMap;

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::store::ConnectorTaskId;

/// Protocol name of the eager Connect protocol.
pub const EAGER_PROTOCOL: &str = "default";
/// Group protocol type.
pub const PROTOCOL_TYPE: &str = "connect";
const VERSION: i16 = 0;
/// Task id standing for the connector instance itself.
const CONNECTOR_TASK: i32 = -1;

pub const NO_ERROR: i16 = 0;
pub const CONFIG_MISMATCH: i16 = 1;

/// Member metadata (`ConnectProtocol.WorkerState`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerState {
    pub url: String,
    pub config_offset: i64,
}

/// What a member runs in a generation (`ConnectProtocol.Assignment`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Assignment {
    pub error: i16,
    pub leader: String,
    pub leader_url: String,
    pub config_offset: i64,
    pub connectors: Vec<String>,
    pub tasks: Vec<ConnectorTaskId>,
}

#[derive(Debug, thiserror::Error)]
#[error("malformed Connect protocol message: {0}")]
pub struct ProtocolError(&'static str);

fn put_string(buf: &mut BytesMut, s: &str) {
    buf.put_i16(s.len() as i16);
    buf.put_slice(s.as_bytes());
}

fn need(buf: &impl Buf, n: usize, what: &'static str) -> Result<(), ProtocolError> {
    if buf.remaining() < n {
        Err(ProtocolError(what))
    } else {
        Ok(())
    }
}

fn get_string(buf: &mut Bytes) -> Result<String, ProtocolError> {
    need(buf, 2, "string length")?;
    let len = buf.get_i16();
    if len < 0 {
        return Ok(String::new());
    }
    need(buf, len as usize, "string")?;
    String::from_utf8(buf.split_to(len as usize).to_vec()).map_err(|_| ProtocolError("utf-8"))
}

impl WorkerState {
    pub fn encode(&self) -> Bytes {
        let mut buf = BytesMut::new();
        buf.put_i16(VERSION);
        put_string(&mut buf, &self.url);
        buf.put_i64(self.config_offset);
        buf.freeze()
    }

    /// Accepts any version: later versions only append fields.
    pub fn decode(mut buf: Bytes) -> Result<Self, ProtocolError> {
        need(&buf, 2, "version")?;
        let _version = buf.get_i16();
        let url = get_string(&mut buf)?;
        need(&buf, 8, "config offset")?;
        Ok(WorkerState {
            url,
            config_offset: buf.get_i64(),
        })
    }
}

impl Assignment {
    pub fn failed(&self) -> bool {
        self.error != NO_ERROR
    }

    pub fn encode(&self) -> Bytes {
        let mut by_connector: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
        for c in &self.connectors {
            by_connector.entry(c).or_default().push(CONNECTOR_TASK);
        }
        for t in &self.tasks {
            by_connector
                .entry(&t.connector)
                .or_default()
                .push(t.task as i32);
        }
        let mut buf = BytesMut::new();
        buf.put_i16(VERSION);
        buf.put_i16(self.error);
        put_string(&mut buf, &self.leader);
        put_string(&mut buf, &self.leader_url);
        buf.put_i64(self.config_offset);
        buf.put_i32(by_connector.len() as i32);
        for (connector, ids) in by_connector {
            put_string(&mut buf, connector);
            buf.put_i32(ids.len() as i32);
            for id in ids {
                buf.put_i32(id);
            }
        }
        buf.freeze()
    }

    pub fn decode(mut buf: Bytes) -> Result<Self, ProtocolError> {
        need(&buf, 4, "header")?;
        let _version = buf.get_i16();
        let error = buf.get_i16();
        let leader = get_string(&mut buf)?;
        let leader_url = get_string(&mut buf)?;
        need(&buf, 12, "offset")?;
        let config_offset = buf.get_i64();
        let n = buf.get_i32().max(0);
        let mut a = Assignment {
            error,
            leader,
            leader_url,
            config_offset,
            ..Default::default()
        };
        for _ in 0..n {
            let connector = get_string(&mut buf)?;
            need(&buf, 4, "task count")?;
            let k = buf.get_i32().max(0);
            for _ in 0..k {
                need(&buf, 4, "task id")?;
                match buf.get_i32() {
                    CONNECTOR_TASK => a.connectors.push(connector.clone()),
                    t if t >= 0 => a
                        .tasks
                        .push(ConnectorTaskId::new(connector.clone(), t as u32)),
                    _ => return Err(ProtocolError("negative task id")),
                }
            }
        }
        Ok(a)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_state_bytes_match_java() {
        let s = WorkerState {
            url: "http://w1:8083/".into(),
            config_offset: 5,
        };
        let b = s.encode();
        // version, string length + bytes, offset
        let mut expected = vec![0, 0, 0, 15];
        expected.extend_from_slice(b"http://w1:8083/");
        expected.extend_from_slice(&5i64.to_be_bytes());
        assert_eq!(&b[..], &expected[..]);
        assert_eq!(WorkerState::decode(b).unwrap(), s);
    }

    #[test]
    fn assignment_round_trip() {
        let a = Assignment {
            error: NO_ERROR,
            leader: "w1-uuid".into(),
            leader_url: "http://w1:8083/".into(),
            config_offset: 42,
            connectors: vec!["a".into()],
            tasks: vec![ConnectorTaskId::new("a", 1), ConnectorTaskId::new("b", 0)],
        };
        let decoded = Assignment::decode(a.encode()).unwrap();
        assert_eq!(decoded, a);
        assert!(Assignment::decode(Bytes::from_static(&[0, 0, 0])).is_err());
    }
}
