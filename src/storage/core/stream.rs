use std::{
    cmp::Ordering,
    collections::{BTreeMap, HashMap},
    ops::Bound::{Excluded, Unbounded},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
    u64,
};

use tokio::sync::Mutex;

#[derive(Debug, Clone, Copy)]
pub enum StreamAddError {
    IdLessOrEqual,
    IdZero,
    ShouldNotHappened,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamEntryId {
    pub ms: u64,
    pub seq: u64,
}

impl StreamEntryId {
    pub fn to_string_id(&self) -> String {
        format!("{}-{}", self.ms, self.seq)
    }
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

#[derive(Debug, Clone)]
pub struct StreamEntry {
    pub id: StreamEntryId,
    pub fields: Vec<(Vec<u8>, Vec<u8>)>,
}

struct StreamInner {
    entries: BTreeMap<StreamEntryId, StreamEntry>,
    last_id: StreamEntryId,
}

impl StreamInner {
    fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
            last_id: StreamEntryId { ms: 0, seq: 0 },
        }
    }

    fn assign_id(
        &mut self,
        provided_ms: Option<u64>,
        provided_seq: Option<u64>,
    ) -> Result<StreamEntryId, StreamAddError> {
        let new_id = match (provided_ms, provided_seq) {
            (Some(ms), Some(seq)) => self.full_id(ms, seq)?,
            (Some(ms), None) => self.next_id_for_ms(ms)?,
            _ => self.next_id_for_now()?,
        };
        self.last_id = new_id;
        Ok(new_id)
    }

    fn full_id(&self, ms: u64, seq: u64) -> Result<StreamEntryId, StreamAddError> {
        let new_id = StreamEntryId { ms, seq };
        if ms == 0 && seq == 0 {
            Err(StreamAddError::IdZero)
        } else if self.last_id >= new_id {
            Err(StreamAddError::IdLessOrEqual)
        } else {
            Ok(new_id)
        }
    }

    fn next_id_for_ms(&self, ms: u64) -> Result<StreamEntryId, StreamAddError> {
        if self.last_id.ms > ms {
            Err(StreamAddError::IdLessOrEqual)
        } else if self.last_id.ms == ms {
            Ok(StreamEntryId {
                ms: self.last_id.ms,
                seq: self.last_id.seq + 1,
            })
        } else {
            Ok(StreamEntryId { ms, seq: 0 })
        }
    }

    fn next_id_for_now(&self) -> Result<StreamEntryId, StreamAddError> {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        if now_ms < self.last_id.ms {
            // should not happened
            Err(StreamAddError::ShouldNotHappened)
        } else if now_ms == self.last_id.ms {
            Ok(StreamEntryId {
                ms: self.last_id.ms,
                seq: self.last_id.seq + 1,
            })
        } else {
            Ok(StreamEntryId { ms: now_ms, seq: 0 })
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
    ) -> Result<StreamEntryId, StreamAddError> {
        let stream = {
            let mut stream_map = self.stream_map.lock().await;
            stream_map
                .entry(key.to_vec())
                .or_insert_with(|| Arc::new(Stream::new()))
                .clone()
        };

        let mut stream_inner = stream.inner.lock().await;

        let id = stream_inner.assign_id(ms, seq)?;
        stream_inner.entries.insert(id, StreamEntry { id, fields });

        Ok(id)
    }

    pub async fn xrange(
        &self,
        key: &[u8],
        start_id: StreamEntryId,
        end_id: StreamEntryId,
    ) -> Vec<StreamEntry> {
        let stream: Arc<Stream> = {
            let stream_map = self.stream_map.lock().await;
            match stream_map.get(key) {
                Some(stream) => stream.clone(),
                None => return vec![],
            }
        };

        let stream_inner = stream.inner.lock().await;

        stream_inner
            .entries
            .range(start_id..=end_id)
            .map(|(_, entry)| entry.clone())
            .collect()
    }

    pub async fn xread(
        &self,
        stream_read_targets: &[(&[u8], StreamEntryId)],
    ) -> Vec<(Vec<u8>, Vec<StreamEntry>)> {
        let streams: Vec<(Vec<u8>, Arc<Stream>, StreamEntryId)> = {
            let stream_map = self.stream_map.lock().await;
            stream_read_targets
                .iter()
                .filter_map(|(key, id)| {
                    stream_map
                        .get(*key)
                        .map(|stream| (key.to_vec(), stream.clone(), *id))
                })
                .collect()
        };

        let mut results = Vec::new();
        for (key, stream, id) in streams {
            let stream_inner = stream.inner.lock().await;
            let entries: Vec<StreamEntry> = stream_inner
                .entries
                .range((Excluded(id), Unbounded))
                .map(|(_, entry)| entry.clone())
                .collect();
            if !entries.is_empty() {
                results.push((key, entries));
            }
        }

        results
    }
}
