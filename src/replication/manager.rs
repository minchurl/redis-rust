use tokio::sync::Mutex;

use crate::protocol::resp::value::RespValue;

#[derive(Debug, Clone)]
pub enum ReplicationRole {
    Master {
        replid: String,
        repl_offset: u64,
    },
    Replica {
        master_host: String,
        master_port: u16,
    },
}

struct ReplicationState {
    role: ReplicationRole,
}

pub struct ReplicationManager {
    state: Mutex<ReplicationState>,
}

impl ReplicationManager {
    pub fn new(role: ReplicationRole) -> Self {
        Self {
            state: Mutex::new(ReplicationState { role }),
        }
    }

    pub async fn role(&self) -> ReplicationRole {
        self.state.lock().await.role.clone()
    }

    pub async fn info_replication(&self) -> RespValue {
        match self.role().await {
            ReplicationRole::Master {
                replid,
                repl_offset,
            } => {
                let res = format!(
                    "role:master\r\nmaster_replid:{}\r\nmaster_repl_offset:{}",
                    replid, repl_offset
                );
                RespValue::BulkString(res.into_bytes())
            }
            ReplicationRole::Replica { .. } => RespValue::BulkString("role:slave".into()),
        }
    }
}
