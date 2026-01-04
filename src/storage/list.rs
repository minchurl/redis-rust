use std::{
    cmp::{max, min},
    collections::{HashMap, VecDeque},
    sync::Arc,
    time::Duration,
};

use tokio::{
    sync::{Mutex, Notify},
    time::Instant,
};

struct ListEntry {
    values: Mutex<VecDeque<Vec<u8>>>,
    notify: Notify,
}
impl ListEntry {
    fn new() -> Self {
        Self {
            values: Mutex::new(VecDeque::new()),
            notify: Notify::new(),
        }
    }
}

pub struct ListStore {
    map: Mutex<HashMap<Vec<u8>, Arc<ListEntry>>>,
}

impl ListStore {
    pub fn new() -> Self {
        Self {
            map: Mutex::new(HashMap::new()),
        }
    }
    pub async fn rpush(&self, key: &[u8], append_elements: Vec<Vec<u8>>) -> usize {
        let entry: Arc<ListEntry> = {
            let mut list_map = self.map.lock().await;
            list_map
                .entry(key.to_vec())
                .or_insert_with(|| Arc::new(ListEntry::new()))
                .clone()
        };
        let mut values = entry.values.lock().await;
        values.extend(append_elements);
        entry.notify.notify_one();
        values.len()
    }
    pub async fn lrange(&self, key: &[u8], start: i64, stop: i64) -> Vec<Vec<u8>> {
        let entry: Arc<ListEntry> = {
            let list_map = self.map.lock().await;
            match list_map.get(key) {
                Some(e) => e.clone(),
                None => return vec![],
            }
        };

        let values = entry.values.lock().await;
        let len = values.len() as i64;
        if len == 0 {
            return vec![];
        }

        // Normalize start
        let mut start = if start < 0 { len + start } else { start };
        // Normalize stop
        let mut stop = if stop < 0 { len + stop } else { stop };

        // Clamp to bounds
        start = start.max(0).min(len);
        stop = stop.max(0).min(len - 1);

        if start > stop {
            return vec![];
        }

        values
            .range(start as usize..=stop as usize)
            .cloned()
            .collect()
    }

    pub async fn lpush(&self, key: &[u8], append_elements: Vec<Vec<u8>>) -> usize {
        let entry: Arc<ListEntry> = {
            let mut list_map = self.map.lock().await;
            list_map
                .entry(key.to_vec())
                .or_insert_with(|| Arc::new(ListEntry::new()))
                .clone()
        };
        let mut values = entry.values.lock().await;
        for v in append_elements.into_iter() {
            values.push_front(v)
        }
        entry.notify.notify_one();
        values.len()
    }

    pub async fn llen(&self, key: &[u8]) -> usize {
        let entry: Arc<ListEntry> = {
            let list_map = self.map.lock().await;
            match list_map.get(key) {
                Some(e) => e.clone(),
                None => return 0,
            }
        };
        let values = entry.values.lock().await;

        values.len()
    }

    pub async fn lpop(&self, key: &[u8], count: i64) -> Vec<Vec<u8>> {
        let entry: Arc<ListEntry> = {
            let list_map = self.map.lock().await;
            match list_map.get(key) {
                Some(e) => e.clone(),
                None => return vec![],
            }
        };

        let mut values = entry.values.lock().await;
        let count: usize = min(max(count, 0) as usize, values.len());
        values.drain(0..count).collect()
    }

    pub async fn blpop(&self, key: &[u8], timeout: Option<Duration>) -> Option<Vec<u8>> {
        let deadline = timeout.map(|d| Instant::now() + d);

        let entry = {
            let mut list_map = self.map.lock().await;
            list_map
                .entry(key.to_vec())
                .or_insert_with(|| Arc::new(ListEntry::new()))
                .clone()
        };

        loop {
            {
                let mut values = entry.values.lock().await;
                if let Some(v) = values.pop_front() {
                    return Some(v);
                }
            }

            let remaining = match deadline {
                Some(t) => t.saturating_duration_since(Instant::now()),
                None => Duration::MAX,
            };

            if remaining.is_zero() {
                return None;
            }

            tokio::select! {
                _ = entry.notify.notified() => {
                    // wakeup, retry loop
                }
                _ = tokio::time::sleep(remaining) => {
                    return None;
                }
            }
        }
    }
}
