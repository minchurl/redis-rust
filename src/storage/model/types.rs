use std::collections::HashMap;

use tokio::sync::RwLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RedisType {
    String,
    List,
    Stream,
}

pub struct TypeMap {
    inner: RwLock<HashMap<Vec<u8>, RedisType>>,
}

impl TypeMap {
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(HashMap::new()),
        }
    }
}

impl TypeMap {
    pub async fn get(&self, key: &[u8]) -> Option<RedisType> {
        self.inner.read().await.get(key).copied()
    }

    pub async fn set(&self, key: &[u8], t: RedisType) {
        self.inner.write().await.insert(key.to_vec(), t);
        ()
    }

    pub async fn remove(&self, key: &[u8]) {
        self.inner.write().await.remove(key);
    }
}
