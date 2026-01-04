use std::time::Duration;

use tokio::time::Instant;

use crate::storage::{expire_heap::ExpireHeap, kv::KvStore, list::ListStore};

pub struct MemoryStore {
    kv: KvStore,
    list: ListStore,
    expire_heap: ExpireHeap,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self {
            kv: KvStore::new(),
            list: ListStore::new(),
            expire_heap: ExpireHeap::new(),
        }
    }
}

impl MemoryStore {
    pub async fn kv_get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.kv.get(key).await
    }

    pub async fn kv_set(&self, key: Vec<u8>, value: Vec<u8>) {
        self.kv.set(key, value).await;
    }

    pub async fn kv_set_ex(&self, key: Vec<u8>, value: Vec<u8>, expire_at: Instant) {
        self.kv.set_ex(key.clone(), value, expire_at).await;
        self.expire_heap.push(key, expire_at).await;
    }

    pub async fn kv_set_keep_ex(&self, key: Vec<u8>, value: Vec<u8>) {
        self.kv.set_keep_ex(key, value).await;
    }
}

impl MemoryStore {
    pub async fn list_rpush(&self, key: Vec<u8>, append_elements: Vec<Vec<u8>>) -> usize {
        self.list.rpush(key, append_elements).await
    }

    pub async fn list_lrange(&self, key: &[u8], start: i64, stop: i64) -> Vec<Vec<u8>> {
        self.list.lrange(key, start, stop).await
    }

    pub async fn list_lpush(&self, key: Vec<u8>, append_elements: Vec<Vec<u8>>) -> usize {
        self.list.lpush(key, append_elements).await
    }

    pub async fn list_llen(&self, key: &[u8]) -> usize {
        self.list.llen(key).await
    }

    pub async fn list_lpop(&self, key: &[u8], count: i64) -> Vec<Vec<u8>> {
        self.list.lpop(key, count).await
    }

    pub async fn list_blpop(&self, key: Vec<u8>, timeout: Option<Duration>) -> Option<Vec<u8>> {
        self.list.blpop(key, timeout).await
    }
}

impl MemoryStore {
    pub async fn run_expiration_worker(&self) {
        loop {
            match self.expire_heap.top().await {
                Some(key) => {
                    self.kv.delete_if_expired(&key).await;
                }
                None => {
                    tokio::time::sleep(Duration::from_millis(1000)).await;
                }
            }
        }
    }
}
