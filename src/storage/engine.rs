use std::time::Duration;

use tokio::time::Instant;

use crate::storage::{
    expire_heap::ExpireHeap,
    kv::KvStore,
    list::ListStore,
    stream::{StreamEntryId, StreamStore},
    types::{RedisType, TypeMap},
};

pub struct MemoryStore {
    kv: KvStore,
    list: ListStore,
    stream: StreamStore,
    expire_heap: ExpireHeap,
    type_map: TypeMap,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self {
            kv: KvStore::new(),
            list: ListStore::new(),
            stream: StreamStore::new(),
            expire_heap: ExpireHeap::new(),
            type_map: TypeMap::new(),
        }
    }
}

impl MemoryStore {
    pub async fn kv_get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.kv.get(key).await
    }

    pub async fn kv_set(&self, key: &[u8], value: Vec<u8>) {
        self.kv.set(key, value).await;
        self.type_map.set(key, RedisType::String).await;
    }

    pub async fn kv_set_ex(&self, key: &[u8], value: Vec<u8>, expire_at: Instant) {
        self.kv.set_ex(key, value, expire_at).await;
        self.expire_heap.push(key, expire_at).await;
        self.type_map.set(key, RedisType::String).await;
    }

    pub async fn kv_set_keep_ex(&self, key: &[u8], value: Vec<u8>) {
        self.kv.set_keep_ex(key, value).await;
        self.type_map.set(key, RedisType::String).await;
    }
}

impl MemoryStore {
    pub async fn list_rpush(&self, key: &[u8], append_elements: Vec<Vec<u8>>) -> usize {
        let res = self.list.rpush(key, append_elements).await;
        self.type_map.set(key, RedisType::List).await;
        res
    }

    pub async fn list_lrange(&self, key: &[u8], start: i64, stop: i64) -> Vec<Vec<u8>> {
        self.list.lrange(key, start, stop).await
    }

    pub async fn list_lpush(&self, key: &[u8], append_elements: Vec<Vec<u8>>) -> usize {
        let res = self.list.lpush(key, append_elements).await;
        self.type_map.set(key, RedisType::List).await;
        res
    }

    pub async fn list_llen(&self, key: &[u8]) -> usize {
        self.list.llen(key).await
    }

    pub async fn list_lpop(&self, key: &[u8], count: i64) -> Vec<Vec<u8>> {
        self.list.lpop(key, count).await
    }

    pub async fn list_blpop(&self, key: &[u8], timeout: Option<Duration>) -> Option<Vec<u8>> {
        self.list.blpop(key, timeout).await
    }
}

impl MemoryStore {
    pub async fn stream_xadd(
        &self,
        key: &[u8],
        ms: Option<u64>,
        seq: Option<u64>,
        fields: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> String {
        let res = self.stream.xadd(key, ms, seq, fields).await;
        self.type_map.set(key, RedisType::Stream).await;
        format!("{}-{}", res.ms, res.seq)
    }
}

impl MemoryStore {
    pub async fn get_type(&self, key: &[u8]) -> &str {
        match self.type_map.get(key).await {
            Some(RedisType::String) => "string",
            Some(RedisType::List) => "list",
            Some(RedisType::Stream) => "stream",
            None => "none",
        }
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
