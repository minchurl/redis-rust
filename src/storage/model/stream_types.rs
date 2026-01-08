use crate::storage::core::stream::{StreamEntry, StreamEntryId};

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
