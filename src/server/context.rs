use std::sync::Arc;

use crate::storage::engine::MemoryStore;

#[derive(Clone)]
pub struct ServerContext {
    pub db: Arc<MemoryStore>,
}
