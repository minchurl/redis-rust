use crate::storage::core::stream::{StreamEntry, StreamEntryId, StreamStore};

#[derive(Clone, Copy)]
pub struct StreamId {
    pub ms: u64,
    pub seq: u64,
}

impl StreamId {
    pub fn from(id: StreamEntryId) -> Self {
        Self {
            ms: id.ms,
            seq: id.seq,
        }
    }
    pub fn to_core(&self) -> StreamEntryId {
        StreamEntryId {
            ms: self.ms,
            seq: self.seq,
        }
    }
    pub fn to_string_id(&self) -> String {
        format!("{}-{}", self.ms, self.seq)
    }
}

pub enum XreadStreamId {
    Id(StreamId),
    Last,
}

impl XreadStreamId {
    pub async fn to_core(&self, stream: &StreamStore, key: &[u8]) -> StreamEntryId {
        match self {
            XreadStreamId::Id(id) => id.to_core(),
            XreadStreamId::Last => stream.get_last_id(key).await.unwrap(),
        }
    }
}

#[derive(Clone)]
pub struct StreamReadItem {
    pub id: StreamId,
    pub fields: Vec<(Vec<u8>, Vec<u8>)>,
}

impl StreamReadItem {
    pub fn from(entry: StreamEntry) -> Self {
        Self {
            id: StreamId::from(entry.id),
            fields: entry.fields,
        }
    }
}

#[derive(Clone)]
pub struct StreamReadResult {
    pub key: Vec<u8>,
    pub entries: Vec<StreamReadItem>,
}
