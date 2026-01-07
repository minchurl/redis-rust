use std::{
    cmp::Ordering,
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use tokio::{stream, sync::Mutex};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamEntryId {
    pub ms: u64,
    pub seq: u64,
}

impl PartialOrd for StreamEntryId {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for StreamEntryId {
    fn cmp(&self, other: &Self) -> Ordering {
        if self.ms.cmp(&other.ms) == Ordering::Equal {
            self.seq.cmp(&other.seq)
        } else {
            self.ms.cmp(&other.ms)
        }
    }
}

struct StreamEntry {
    fields: Vec<(Vec<u8>, Vec<u8>)>,
}

struct StreamInner {
    entries: BTreeMap<StreamEntryId, StreamEntry>,
    last_id: Option<StreamEntryId>,
}

impl StreamInner {
    fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
            last_id: None,
        }
    }
    fn update_last_id(&mut self, new_id: StreamEntryId) {
        if let Some(id) = self.last_id {
            self.last_id = Some(id.max(new_id));
        } else {
            self.last_id = Some(new_id);
        }
    }

    fn assign_id(&mut self, provided_ms: Option<u64>, provided_seq: Option<u64>) -> StreamEntryId {
        if provided_ms.is_some() && provided_seq.is_some() {
            let new_id = StreamEntryId {
                ms: provided_ms.unwrap(),
                seq: provided_seq.unwrap(),
            };
            self.update_last_id(new_id);
            return new_id;
        } else {
            todo!()
            // let now = SystemTime::now()
            //     .duration_since(UNIX_EPOCH)
            //     .unwrap()
            //     .as_millis() as u64;
            // let res = if let Some(StreamEntryId { ms, seq }) = self.last_id {
            //     if ms == now {
            //         StreamEntryId { ms, seq: seq + 1 }
            //     } else {
            //         StreamEntryId { ms: now, seq: 0 }
            //     }
            // } else {
            //     StreamEntryId { ms: now, seq: 0 }
            // };
            // self.update_last_id(res);
            // return res;
        }
    }
}

struct Stream {
    inner: Mutex<StreamInner>,
}

impl Stream {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(StreamInner::new()),
        }
    }
}

pub struct StreamStore {
    stream_map: Mutex<HashMap<Vec<u8>, Arc<Stream>>>,
}

impl StreamStore {
    pub fn new() -> Self {
        Self {
            stream_map: Mutex::new(HashMap::new()),
        }
    }

    pub async fn xadd(
        &self,
        key: &[u8],
        ms: Option<u64>,
        seq: Option<u64>,
        fields: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> StreamEntryId {
        let stream = {
            let mut stream_map = self.stream_map.lock().await;
            stream_map
                .entry(key.to_vec())
                .or_insert_with(|| Arc::new(Stream::new()))
                .clone()
        };

        let mut stream_inner: tokio::sync::MutexGuard<'_, StreamInner> = stream.inner.lock().await;

        let id = stream_inner.assign_id(ms, seq);
        stream_inner.entries.insert(id, StreamEntry { fields });

        id
    }
}
