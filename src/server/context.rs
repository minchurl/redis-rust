use std::{collections::VecDeque, sync::Arc};

use crate::{
    command::{command::Command, data_command::DataCommand},
    storage::engine::MemoryStore,
};

#[derive(Debug, Clone, Copy)]
pub enum TxnState {
    None,
    Queuing,
    Aborted,
}

pub struct ServerContext {
    pub db: Arc<MemoryStore>,
    pub txn_queue: VecDeque<DataCommand>,
    pub txn_state: TxnState,
}

impl ServerContext {
    pub fn new() -> Self {
        Self {
            db: Arc::new(MemoryStore::new()),
            txn_queue: VecDeque::new(),
            txn_state: TxnState::None,
        }
    }

    pub fn spawn(&self) -> Self {
        Self {
            db: self.db.clone(),
            txn_queue: VecDeque::new(),
            txn_state: TxnState::None,
        }
    }

    pub fn is_queuing(&self) -> bool {
        !matches!(self.txn_state, TxnState::Queuing)
    }
}
