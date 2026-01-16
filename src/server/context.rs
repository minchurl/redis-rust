use std::{collections::VecDeque, sync::Arc};

use tokio::sync::Mutex;

use crate::{
    command::{command::Command, data_command::DataCommand},
    storage::engine::MemoryStore,
};

#[derive(Debug, Clone, Copy)]
pub enum TxnState {
    None,
    Queuing,
}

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

pub struct ServerContext {
    pub db: Arc<MemoryStore>,
    pub txn_queue: VecDeque<DataCommand>,
    pub txn_state: TxnState,
    pub replication: Arc<Mutex<ReplicationRole>>,
}

impl ServerContext {
    pub fn new(replication: ReplicationRole) -> Self {
        Self {
            db: Arc::new(MemoryStore::new()),
            txn_queue: VecDeque::new(),
            txn_state: TxnState::None,
            replication: Arc::new(Mutex::new(replication)),
        }
    }

    pub fn spawn(&self) -> Self {
        Self {
            db: self.db.clone(),
            txn_queue: VecDeque::new(),
            txn_state: TxnState::None,
            replication: self.replication.clone(),
        }
    }

    pub fn is_queuing(&self) -> bool {
        matches!(self.txn_state, TxnState::Queuing)
    }
}
