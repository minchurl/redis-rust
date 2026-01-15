use std::{collections::VecDeque, sync::Arc};

use crate::{command::command::Command, storage::engine::MemoryStore};

#[derive(Debug, Clone, Copy)]
pub enum TransactionState {
    None,
    Queuing,
    Aborted,
}

pub struct ServerContext {
    pub db: Arc<MemoryStore>,
    pub transaction_queue: VecDeque<Command>,
    pub transaction_state: TransactionState,
}

impl ServerContext {
    pub fn new() -> Self {
        Self {
            db: Arc::new(MemoryStore::new()),
            transaction_queue: VecDeque::new(),
            transaction_state: TransactionState::None,
        }
    }

    pub fn spawn(&self) -> Self {
        Self {
            db: self.db.clone(),
            transaction_queue: VecDeque::new(),
            transaction_state: TransactionState::None,
        }
    }
}
