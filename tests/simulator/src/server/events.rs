// /v1/events — per-tenant SSE change stream per drive9-server-api-spec.md:
// - Structural ops (`rename`, `delete`, `mkdir`, `copy`) emit `event: reset`
//   with `reason: "structural_change"`.
// - Content writes emit `event: file_changed` carrying `seq`, `path`, `op`,
//   `actor` (from X-Dat9-Actor), and `ts`.
// - Both event kinds optionally carry inode-aware invalidation metadata
//   (`node_id`, `parent_node_id`, `event_meta`) matching `/v2/meta/*` and
//   `pkg/inofs/extensions/remote/sse.go`.
// - `since == 0` (or omitted) performs initial sync: sends
//   `event: reset` (`reason: "initial_sync"`, `seq: head`) + `heartbeat`.
// - `since > 0`: if covered by the retained ring (up to LOG_CAP = 8192 events,
//   well above the >1000-event paginated backlog test), replays all frames with
//   `seq > since` followed by `heartbeat`; if `since` predates retention or is
//   ahead of `head`, emits `event: reset` (`reason: "seq_too_old"`) + `heartbeat`.
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use tokio::sync::broadcast;

const LOG_CAP: usize = 8192;
pub const HEARTBEAT_SECS: u64 = 15;

#[derive(Clone, Default, Debug, serde::Serialize)]
pub struct EventMeta {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub src_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dst_parent_node_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dst_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replaced_node_id: Option<String>,
}

impl EventMeta {
    pub fn src_name(name: impl Into<String>) -> Option<Self> {
        let s = name.into();
        if s.is_empty() {
            None
        } else {
            Some(Self {
                src_name: Some(s),
                ..Default::default()
            })
        }
    }

    pub fn is_empty(&self) -> bool {
        self.src_name.is_none()
            && self.dst_parent_node_id.is_none()
            && self.dst_name.is_none()
            && self.replaced_node_id.is_none()
    }
}

#[derive(Clone, Default, Debug)]
pub struct RichEvent {
    pub path: String,
    pub op: String,
    pub actor: String,
    pub node_id: Option<String>,
    pub parent_node_id: Option<String>,
    pub event_meta: Option<EventMeta>,
}

pub enum InitialPlan {
    InitialSync { head: u64 },
    Replay { head: u64, frames: Vec<String> },
    SeqTooOld { head: u64 },
}

pub struct Hub {
    inner: Mutex<HubInner>,
    tx: broadcast::Sender<String>,
}

struct HubInner {
    seq: u64,
    log: VecDeque<(u64, String)>,
}

fn is_structural_op(op: &str) -> bool {
    matches!(op, "rename" | "delete" | "mkdir" | "copy")
}

impl Hub {
    fn new() -> Hub {
        let (tx, _) = broadcast::channel(1024);
        Hub {
            inner: Mutex::new(HubInner {
                seq: 0,
                log: VecDeque::new(),
            }),
            tx,
        }
    }

    #[allow(dead_code)]
    pub fn publish(&self, path: &str, op: &str, actor: &str) {
        self.publish_rich(RichEvent {
            path: path.to_string(),
            op: op.to_string(),
            actor: actor.to_string(),
            node_id: None,
            parent_node_id: None,
            event_meta: None,
        });
    }

    pub fn publish_rich(&self, ev: RichEvent) -> u64 {
        let (seq, frame) = {
            let mut g = self.inner.lock().unwrap();
            g.seq += 1;
            let seq = g.seq;
            let frame = if is_structural_op(&ev.op) {
                let mut payload = serde_json::json!({
                    "seq": seq,
                    "reason": "structural_change",
                    "path": ev.path,
                    "op": ev.op,
                });
                if !ev.actor.is_empty() {
                    payload["actor"] = serde_json::json!(ev.actor);
                }
                if let Some(id) = ev.node_id.as_deref().filter(|s| !s.is_empty()) {
                    payload["node_id"] = serde_json::json!(id);
                }
                if let Some(pid) = ev.parent_node_id.as_deref().filter(|s| !s.is_empty()) {
                    payload["parent_node_id"] = serde_json::json!(pid);
                }
                if let Some(meta) = ev.event_meta.as_ref().filter(|m| !m.is_empty()) {
                    payload["event_meta"] = serde_json::json!(meta);
                }
                format!("event: reset\ndata: {payload}\n\n")
            } else {
                let mut payload = serde_json::json!({
                    "seq": seq,
                    "path": ev.path,
                    "op": ev.op,
                    "actor": ev.actor,
                    "ts": crate::server::store::now_millis(),
                });
                if let Some(id) = ev.node_id.as_deref().filter(|s| !s.is_empty()) {
                    payload["node_id"] = serde_json::json!(id);
                }
                if let Some(pid) = ev.parent_node_id.as_deref().filter(|s| !s.is_empty()) {
                    payload["parent_node_id"] = serde_json::json!(pid);
                }
                if let Some(meta) = ev.event_meta.as_ref().filter(|m| !m.is_empty()) {
                    payload["event_meta"] = serde_json::json!(meta);
                }
                format!("event: file_changed\ndata: {payload}\n\n")
            };
            g.log.push_back((seq, frame.clone()));
            if g.log.len() > LOG_CAP {
                g.log.pop_front();
            }
            (seq, frame)
        };
        let _ = self.tx.send(frame);
        seq
    }

    pub fn head(&self) -> u64 {
        self.inner.lock().unwrap().seq
    }

    pub fn plan_connect(&self, since: Option<u64>) -> (InitialPlan, broadcast::Receiver<String>) {
        let g = self.inner.lock().unwrap();
        let rx = self.tx.subscribe();
        let head = g.seq;
        let Some(s) = since else {
            return (InitialPlan::InitialSync { head }, rx);
        };
        if s == 0 {
            return (InitialPlan::InitialSync { head }, rx);
        }
        if s > head {
            return (InitialPlan::SeqTooOld { head }, rx);
        }
        if s == head {
            return (
                InitialPlan::Replay {
                    head,
                    frames: Vec::new(),
                },
                rx,
            );
        }
        let oldest = g.log.front().map(|(seq, _)| *seq).unwrap_or(head + 1);
        if s + 1 < oldest {
            return (InitialPlan::SeqTooOld { head }, rx);
        }
        let frames = g
            .log
            .iter()
            .filter(|(seq, _)| *seq > s)
            .map(|(_, f)| f.clone())
            .collect();
        (InitialPlan::Replay { head, frames }, rx)
    }
}

#[derive(Default)]
pub struct Hubs {
    map: Mutex<HashMap<String, Arc<Hub>>>,
}

impl Hubs {
    pub fn for_tenant(&self, tenant: &str) -> Arc<Hub> {
        let mut map = self.map.lock().unwrap();
        map.entry(tenant.to_string())
            .or_insert_with(|| Arc::new(Hub::new()))
            .clone()
    }

    pub fn drop_tenant(&self, tenant: &str) {
        self.map.lock().unwrap().remove(tenant);
    }
}
