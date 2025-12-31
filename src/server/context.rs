use std::sync::Arc;

use crate::storage::memory::MemoryStore;

#[derive(Clone)]
pub struct ServerContext {
    pub db: Arc<MemoryStore>,
}
