//! `EagerAssignor`: connectors then tasks, round-robin over the members
//! sorted by id, with one iterator shared by both passes.

use std::collections::BTreeMap;

use super::protocol::{Assignment, CONFIG_MISMATCH, NO_ERROR, WorkerState};
use crate::store::ClusterConfigState;

/// Computes the assignment of every member. `snapshot` must be the leader's
/// config state; if a member has read further, every member gets a
/// `CONFIG_MISMATCH` error and rejoins after catching up.
pub fn assign(
    leader_id: &str,
    members: &BTreeMap<String, WorkerState>,
    snapshot: &ClusterConfigState,
) -> BTreeMap<String, Assignment> {
    let leader_url = members
        .get(leader_id)
        .map(|m| m.url.clone())
        .unwrap_or_default();
    let max_offset = members
        .values()
        .map(|m| m.config_offset)
        .max()
        .unwrap_or(-1);
    let base = Assignment {
        error: NO_ERROR,
        leader: leader_id.to_string(),
        leader_url,
        config_offset: snapshot.offset,
        ..Default::default()
    };
    if max_offset > snapshot.offset {
        return members
            .keys()
            .map(|id| {
                (
                    id.clone(),
                    Assignment {
                        error: CONFIG_MISMATCH,
                        config_offset: max_offset,
                        ..base.clone()
                    },
                )
            })
            .collect();
    }

    let mut out: BTreeMap<String, Assignment> = members
        .keys()
        .map(|id| (id.clone(), base.clone()))
        .collect();
    if members.is_empty() {
        return out;
    }
    let ids: Vec<&String> = members.keys().collect();
    let mut next = ids.iter().cycle();
    for connector in snapshot.connectors.keys() {
        let id = next.next().expect("non-empty");
        out.get_mut(*id).unwrap().connectors.push(connector.clone());
    }
    for connector in snapshot.connectors.keys() {
        for task in snapshot.tasks(connector) {
            let id = next.next().expect("non-empty");
            out.get_mut(*id).unwrap().tasks.push(task);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::ConnectorTaskId;
    use franzoxide_config::ConfigMap;

    fn state(offset: i64) -> WorkerState {
        WorkerState {
            url: "http://x/".into(),
            config_offset: offset,
        }
    }

    #[test]
    fn round_robin_like_java() {
        let mut snap = ClusterConfigState {
            offset: 10,
            ..Default::default()
        };
        for (c, n) in [("a", 2), ("b", 1)] {
            snap.connectors.insert(c.into(), ConfigMap::new());
            snap.task_counts.insert(c.into(), n);
        }
        let members: BTreeMap<_, _> = [("m1".to_string(), state(10)), ("m2".to_string(), state(9))]
            .into_iter()
            .collect();
        let a = assign("m1", &members, &snap);
        assert_eq!(a["m1"].connectors, vec!["a"]);
        assert_eq!(a["m2"].connectors, vec!["b"]);
        assert_eq!(
            a["m1"].tasks,
            vec![ConnectorTaskId::new("a", 0), ConnectorTaskId::new("b", 0)]
        );
        assert_eq!(a["m2"].tasks, vec![ConnectorTaskId::new("a", 1)]);
        assert_eq!(a["m2"].leader, "m1");

        let behind = assign("m1", &members, &ClusterConfigState { offset: 8, ..snap });
        assert!(
            behind
                .values()
                .all(|a| a.error == CONFIG_MISMATCH && a.config_offset == 10)
        );
    }
}
