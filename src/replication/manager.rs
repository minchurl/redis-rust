use tokio::sync::Mutex;

use crate::protocol::resp::value::RespValue;

#[derive(Debug, Clone)]
pub enum ReplicationRole {
    Master(MasterState),
    Replica(ReplicaState),
}

#[derive(Debug, Clone)]
pub struct MasterState {
    pub replid: String,
    pub repl_offset: u64,
}

#[derive(Debug, Clone)]
pub struct ReplicaState {
    pub master_host: String,
    pub master_port: u16,
    pub master_replid: Option<String>,
    pub processed_offset: u64,
}

pub struct ReplicationManager {
    role: Mutex<ReplicationRole>,
}

impl ReplicationManager {
    pub fn new(role: ReplicationRole) -> Self {
        Self {
            role: Mutex::new(role),
        }
    }

    pub async fn role(&self) -> ReplicationRole {
        self.role.lock().await.clone()
    }

    pub async fn set_replica_master_sync_state(&self, replid: String, offset: u64) {
        let mut role = self.role.lock().await;
        if let ReplicationRole::Replica(replica_state) = &mut *role {
            replica_state.master_replid = Some(replid);
            replica_state.processed_offset = offset;
        }
    }

    pub async fn info_replication(&self) -> RespValue {
        match self.role().await {
            ReplicationRole::Master(master_state) => {
                let res = format!(
                    "role:master\r\nmaster_replid:{}\r\nmaster_repl_offset:{}",
                    master_state.replid, master_state.repl_offset
                );
                RespValue::BulkString(res.into_bytes())
            }
            ReplicationRole::Replica(_) => RespValue::BulkString("role:slave".into()),
        }
    }
}
