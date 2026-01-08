use std::time::Duration;

use tokio::time::Instant;

use crate::{
    protocol::resp::value::RespValue,
    storage::{
        expire_heap::ExpireHeap,
        kv::KvStore,
        list::ListStore,
        stream::{StreamAddError, StreamEntryId, StreamStore},
        types::{RedisType, TypeMap},
    },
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
    pub async fn kv_get(&self, key: &[u8]) -> RespValue {
        match self.kv.get(key).await {
            Some(v) => RespValue::BulkString(v),
            None => RespValue::NullBulkString,
        }
    }

    pub async fn kv_set(&self, key: &[u8], value: Vec<u8>) -> RespValue {
        self.kv.set(key, value).await;
        self.type_map.set(key, RedisType::String).await;
        RespValue::SimpleString("OK".into())
    }

    pub async fn kv_set_ex(&self, key: &[u8], value: Vec<u8>, expire_at: Instant) -> RespValue {
        self.kv.set_ex(key, value, expire_at).await;
        self.expire_heap.push(key, expire_at).await;
        self.type_map.set(key, RedisType::String).await;
        RespValue::SimpleString("OK".into())
    }

    pub async fn kv_set_keep_ex(&self, key: &[u8], value: Vec<u8>) -> RespValue {
        self.kv.set_keep_ex(key, value).await;
        self.type_map.set(key, RedisType::String).await;
        RespValue::SimpleString("OK".into())
    }
}

impl MemoryStore {
    pub async fn list_rpush(&self, key: &[u8], append_elements: Vec<Vec<u8>>) -> RespValue {
        let res = self.list.rpush(key, append_elements).await;
        self.type_map.set(key, RedisType::List).await;
        RespValue::Integer(res as i64)
    }

    pub async fn list_lrange(&self, key: &[u8], start: i64, stop: i64) -> RespValue {
        let res = self.list.lrange(key, start, stop).await;
        RespValue::Array(res.into_iter().map(RespValue::BulkString).collect())
    }

    pub async fn list_lpush(&self, key: &[u8], append_elements: Vec<Vec<u8>>) -> RespValue {
        let res = self.list.lpush(key, append_elements).await;
        self.type_map.set(key, RedisType::List).await;
        RespValue::Integer(res as i64)
    }

    pub async fn list_llen(&self, key: &[u8]) -> RespValue {
        let res = self.list.llen(key).await;
        RespValue::Integer(res as i64)
    }

    pub async fn list_lpop(&self, key: &[u8], count: i64) -> RespValue {
        let res = self.list.lpop(key, count).await;
        if res.is_empty() {
            RespValue::NullBulkString
        } else if res.len() == 1 {
            RespValue::BulkString(res[0].clone())
        } else {
            RespValue::Array(res.into_iter().map(RespValue::BulkString).collect())
        }
    }

    pub async fn list_blpop(&self, key: &[u8], timeout: Option<Duration>) -> RespValue {
        let res = self.list.blpop(key, timeout).await;
        if let Some(v) = res {
            RespValue::Array(vec![
                RespValue::BulkString(key.to_vec()),
                RespValue::BulkString(v),
            ])
        } else {
            RespValue::NullArray
        }
    }
}

impl MemoryStore {
    pub async fn stream_xadd(
        &self,
        key: &[u8],
        ms: Option<u64>,
        seq: Option<u64>,
        fields: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> RespValue {
        let res = self.stream.xadd(key, ms, seq, fields).await;
        self.type_map.set(key, RedisType::Stream).await;
        match res {
            Ok(id) => id.to_bulkstring(),
            Err(StreamAddError::IdLessOrEqual) => RespValue::SimpleError(
                "ERR The ID specified in XADD is equal or smaller than the target stream top item"
                    .to_string(),
            ),
            Err(StreamAddError::IdZero) => RespValue::SimpleError(
                "ERR The ID specified in XADD must be greater than 0-0".to_string(),
            ),
            Err(StreamAddError::ShouldNotHappened) => RespValue::SimpleError(
                "ERR The ID specified in XADD. Should Not Happened. Please contact the developer "
                    .to_string(),
            ),
        }
    }

    pub async fn stream_xrange(
        &self,
        key: &[u8],
        start_ms: u64,
        start_seq: u64,
        end_ms: u64,
        end_seq: u64,
    ) -> RespValue {
        let start_id = StreamEntryId {
            ms: start_ms,
            seq: start_seq,
        };
        let end_id = StreamEntryId {
            ms: end_ms,
            seq: end_seq,
        };
        let res = self.stream.xrange(key, start_id, end_id).await;
        let entries: Vec<RespValue> = res
            .into_iter()
            .map(|stream_entry| {
                let mut field_values = Vec::with_capacity(stream_entry.fields.len() * 2);
                for (field, value) in stream_entry.fields {
                    field_values.push(RespValue::BulkString(field));
                    field_values.push(RespValue::BulkString(value));
                }
                RespValue::Array(vec![
                    stream_entry.id.to_bulkstring(),
                    RespValue::Array(field_values),
                ])
            })
            .collect();
        RespValue::Array(entries)
    }
}

impl MemoryStore {
    pub async fn get_type(&self, key: &[u8]) -> RespValue {
        let res = match self.type_map.get(key).await {
            Some(RedisType::String) => "string",
            Some(RedisType::List) => "list",
            Some(RedisType::Stream) => "stream",
            None => "none",
        };
        RespValue::SimpleString(res.to_string())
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
