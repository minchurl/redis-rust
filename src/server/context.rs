use std::{collections::VecDeque, sync::Arc};

use crate::{
    command::data::command::DataCommand,
    replication::manager::{ReplicationManager, ReplicationRole},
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
}

impl AppContext {
    pub fn new(replication_role: ReplicationRole) -> Self {
        Self {
            db: Arc::new(MemoryStore::new()),
            replication: Arc::new(ReplicationManager::new(replication_role)),
        }
    }

    pub fn spawn_connection(&self) -> ConnectionContext {
        ConnectionContext::new()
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
