use std::{collections::VecDeque, sync::Arc};

use crate::{
    command::data::command::DataCommand,
    replication::manager::{ReplicationManager, ReplicationRole},
    replication::worker::master_worker::MasterWorkerRegistry,
    storage::engine::MemoryStore,
};

#[derive(Debug, Clone, Copy)]
pub enum TxnState {
    None,
    Queuing,
}

#[derive(Clone)]
pub struct AppContext {
    pub db: Arc<MemoryStore>,
    pub replication: Arc<ReplicationManager>,
    pub master_workers: Option<Arc<MasterWorkerRegistry>>,
}

impl AppContext {
    pub fn new(replication_role: ReplicationRole) -> Self {
        let is_master = matches!(replication_role, ReplicationRole::Master(_));
        Self {
            db: Arc::new(MemoryStore::new()),
            replication: Arc::new(ReplicationManager::new(replication_role)),
            master_workers: if is_master {
                Some(Arc::new(MasterWorkerRegistry::new()))
            } else {
                None
            },
        }
    }

    pub fn spawn_connection(&self) -> ConnectionContext {
        ConnectionContext::new()
    }

    pub async fn is_master(&self) -> bool {
        matches!(self.replication.role().await, ReplicationRole::Master(_))
    }
}

pub struct ConnectionContext {
    pub txn_queue: VecDeque<DataCommand>,
    pub txn_state: TxnState,
}

impl ConnectionContext {
    pub fn new() -> Self {
        Self {
            txn_queue: VecDeque::new(),
            txn_state: TxnState::None,
        }
    }

    pub fn is_queuing(&self) -> bool {
        matches!(self.txn_state, TxnState::Queuing)
    }
}
