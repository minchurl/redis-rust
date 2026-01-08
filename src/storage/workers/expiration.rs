use std::{sync::Arc, time::Duration};

use crate::storage::engine::MemoryStore;

/// Background task to delete expired keys and clean type metadata.
pub async fn run(db: Arc<MemoryStore>) {
    loop {
        let processed = db.expire_step().await;
        if !processed {
            tokio::time::sleep(Duration::from_millis(1000)).await;
        }
    }
}
