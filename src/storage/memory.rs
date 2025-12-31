use std::collections::HashMap;

use tokio::sync::Mutex;

pub struct MemoryStore {
    inner: Mutex<HashMap<Vec<u8>, Vec<u8>>>,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(HashMap::new()),
        }
    }

    pub async fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.inner.lock().await.get(key).cloned()
    }

    pub async fn set(&self, key: Vec<u8>, value: Vec<u8>) {
        self.inner.lock().await.insert(key, value);
    }
}
