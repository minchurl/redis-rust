use std::time::Duration;

use tokio::time::Instant;

use crate::storage::{
    core::{
        expire_heap::ExpireHeap,
        kv::KvStore,
        list::ListStore,
        stream::{StreamAddError, StreamEntry, StreamEntryId, StreamStore},
    },
    model::{
        error::{EngineError, EngineResult},
        outcome::{
            BlpopOutcome, GetOutcome, IncrOutcome, LenOutcome, PopOutcome, PushOutcome,
            RangeOutcome, SetOutcome, XaddOutcome, XrangeOutcome, XreadOutcome,
        },
        stream_types::{StreamId, StreamReadItem, StreamReadResult, XreadStreamId},
        types::{RedisType, TypeMap},
    },
};

pub struct MemoryStore {
    kv: KvStore,
    expire_heap: ExpireHeap,
    list: ListStore,
    stream: StreamStore,
    type_map: TypeMap,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self {
            kv: KvStore::new(),
            expire_heap: ExpireHeap::new(),
            list: ListStore::new(),
            stream: StreamStore::new(),
            type_map: TypeMap::new(),
        }
    }
}

impl MemoryStore {
    async fn ensure_type(&self, key: &[u8], expected: RedisType) -> EngineResult<()> {
        if let Some(existing) = self.type_map.get(key).await {
            if existing != expected {
                return Err(EngineError::WrongType);
            }
        }
        Ok(())
    }

    pub async fn kv_get(&self, key: &[u8]) -> EngineResult<GetOutcome> {
        self.ensure_type(key, RedisType::String).await?;
        let res = match self.kv.get(key).await {
            Some(v) => GetOutcome::Hit(v),
            None => GetOutcome::Miss,
        };
        Ok(res)
    }

    pub async fn kv_set(&self, key: &[u8], value: Vec<u8>) -> EngineResult<SetOutcome> {
        self.kv.set(key, value).await;
        self.type_map.set(key, RedisType::String).await;
        Ok(SetOutcome)
    }

    pub async fn kv_set_ex(
        &self,
        key: &[u8],
        value: Vec<u8>,
        expire_at: Instant,
    ) -> EngineResult<SetOutcome> {
        self.kv.set_ex(key, value, expire_at).await;
        self.expire_heap.push(key, expire_at).await;
        self.type_map.set(key, RedisType::String).await;
        Ok(SetOutcome)
    }

    pub async fn kv_set_keep_ex(&self, key: &[u8], value: Vec<u8>) -> EngineResult<SetOutcome> {
        self.kv.set_keep_ex(key, value).await;
        self.type_map.set(key, RedisType::String).await;
        Ok(SetOutcome)
    }

    pub async fn kv_incr(&self, key: &[u8]) -> EngineResult<IncrOutcome> {
        match self.kv_get(key).await? {
            GetOutcome::Hit(v) => {
                let i = String::from_utf8(v)
                    .map_err(|_| EngineError::IncrNotIntegerOrOutOfRange)?
                    .parse::<i64>()
                    .map_err(|_| EngineError::IncrNotIntegerOrOutOfRange)?;

                let new_i = i
                    .checked_add(1)
                    .ok_or(EngineError::IncrNotIntegerOrOutOfRange)?;

                self.kv.set(key, new_i.to_string().into_bytes()).await;

                Ok(IncrOutcome { value: new_i })
            }
            GetOutcome::Miss => {
                self.kv_set(key, "1".into()).await?;
                Ok(IncrOutcome { value: 1 })
            }
        }
    }
}

impl MemoryStore {
    pub async fn list_rpush(
        &self,
        key: &[u8],
        append_elements: Vec<Vec<u8>>,
    ) -> EngineResult<PushOutcome> {
        self.ensure_type(key, RedisType::List).await?;
        let len = self.list.rpush(key, append_elements).await;
        self.type_map.set(key, RedisType::List).await;
        Ok(PushOutcome { len })
    }

    pub async fn list_lrange(
        &self,
        key: &[u8],
        start: i64,
        stop: i64,
    ) -> EngineResult<RangeOutcome> {
        self.ensure_type(key, RedisType::List).await?;
        let items = self.list.lrange(key, start, stop).await;
        Ok(RangeOutcome { items })
    }

    pub async fn list_lpush(
        &self,
        key: &[u8],
        append_elements: Vec<Vec<u8>>,
    ) -> EngineResult<PushOutcome> {
        self.ensure_type(key, RedisType::List).await?;
        let len = self.list.lpush(key, append_elements).await;
        self.type_map.set(key, RedisType::List).await;
        Ok(PushOutcome { len })
    }

    pub async fn list_llen(&self, key: &[u8]) -> EngineResult<LenOutcome> {
        self.ensure_type(key, RedisType::List).await?;
        let len = self.list.llen(key).await;
        Ok(LenOutcome { len })
    }

    pub async fn list_lpop(&self, key: &[u8], count: i64) -> EngineResult<PopOutcome> {
        self.ensure_type(key, RedisType::List).await?;
        let items = self.list.lpop(key, count).await;
        if items.is_empty() {
            Ok(PopOutcome::Empty)
        } else {
            Ok(PopOutcome::Items(items))
        }
    }

    pub async fn list_blpop(
        &self,
        key: &[u8],
        timeout: Option<Duration>,
    ) -> EngineResult<BlpopOutcome> {
        self.ensure_type(key, RedisType::List).await?;
        let out = match self.list.blpop(key, timeout).await {
            Some(value) => BlpopOutcome::Item {
                key: key.to_vec(),
                value,
            },
            None => BlpopOutcome::Timeout,
        };
        Ok(out)
    }
}

impl MemoryStore {
    pub async fn stream_xadd(
        &self,
        key: &[u8],
        ms: Option<u64>,
        seq: Option<u64>,
        fields: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> EngineResult<XaddOutcome> {
        self.ensure_type(key, RedisType::Stream).await?;
        let out = match self.stream.xadd(key, ms, seq, fields).await {
            Ok(id) => Ok(XaddOutcome {
                id: StreamId::from(id),
            }),
            Err(StreamAddError::IdLessOrEqual) => Err(EngineError::StreamIdLessOrEqual),
            Err(StreamAddError::IdZero) => Err(EngineError::StreamIdZero),
            Err(StreamAddError::ShouldNotHappened) => Err(EngineError::Internal),
        }?;
        self.type_map.set(key, RedisType::Stream).await;
        Ok(out)
    }

    pub async fn stream_xrange(
        &self,
        key: &[u8],
        start_id: StreamId,
        end_id: StreamId,
    ) -> EngineResult<XrangeOutcome> {
        self.ensure_type(key, RedisType::Stream).await?;

        let entries = self
            .stream
            .xrange(key, start_id.to_core(), end_id.to_core())
            .await;
        let mapped = entries
            .into_iter()
            .map(|entry| StreamReadItem::from(entry))
            .collect();
        Ok(XrangeOutcome { entries: mapped })
    }

    pub async fn stream_xread(
        &self,
        block_ms: Option<Duration>,
        targets: Vec<(Vec<u8>, XreadStreamId)>,
    ) -> EngineResult<XreadOutcome> {
        let filtered: Vec<(Vec<u8>, StreamEntryId)> = {
            let mut allowed = Vec::new();
            for (key, id) in targets {
                self.ensure_type(&key, RedisType::Stream).await?;
                let core_id = id.to_core(&self.stream, &key).await;
                allowed.push((key, core_id));
            }
            allowed
        };
        let refs: Vec<(&[u8], StreamEntryId)> =
            filtered.iter().map(|(k, id)| (k.as_slice(), *id)).collect();
        let raw: Vec<(Vec<u8>, Vec<StreamEntry>)> = self.stream.xread(block_ms, &refs).await;
        let streams: Vec<StreamReadResult> = raw
            .into_iter()
            .map(|(key, entries)| StreamReadResult {
                key,
                entries: entries
                    .into_iter()
                    .map(|entry| StreamReadItem::from(entry))
                    .collect(),
            })
            .collect();
        Ok(XreadOutcome { streams })
    }
}

impl MemoryStore {
    pub async fn get_type(&self, key: &[u8]) -> Option<RedisType> {
        self.type_map.get(key).await
    }
}

impl MemoryStore {
    pub async fn expire_step(&self) -> bool {
        let maybe_key = self.expire_heap.top().await;
        if let Some(key) = maybe_key {
            if self.kv.delete_if_expired(&key).await {
                self.type_map.remove(&key).await;
                return true;
            }
        }
        false
    }
}
