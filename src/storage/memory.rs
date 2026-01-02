use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap},
    sync::Arc,
    time::Duration,
};

use tokio::{sync::Mutex, time::Instant};

pub struct MemoryStore {
    map: Mutex<HashMap<Vec<u8>, Entry>>,
    list_map: Mutex<HashMap<Vec<u8>, Vec<Vec<u8>>>>,
    expire_heap: Mutex<ExpireHeap>,
}
struct Entry {
    value: Vec<u8>,
    expire_at: Option<Instant>,
}

impl Entry {
    fn is_expired(&self) -> bool {
        self.expire_at.map(|t| Instant::now() >= t).unwrap_or(false)
    }
}

impl MemoryStore {
    pub fn new() -> Self {
        Self {
            map: Mutex::new(HashMap::<Vec<u8>, Entry>::new()),
            list_map: Mutex::new(HashMap::<Vec<u8>, Vec<Vec<u8>>>::new()),
            expire_heap: Mutex::new(ExpireHeap::new()),
        }
    }
}

impl MemoryStore {
    pub async fn exists(&self, key: &[u8]) -> bool {
        let mut map = self.map.lock().await;
        match map.get(key) {
            Some(entry) => {
                if entry.is_expired() {
                    map.remove(key);
                    return false;
                }
                return true;
            }
            None => return false,
        }
    }

    pub async fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        let mut map = self.map.lock().await;
        match map.get(key) {
            Some(entry) => {
                if entry.is_expired() {
                    map.remove(key);
                    return None;
                }
                Some(entry.value.clone())
            }
            None => None,
        }
    }

    pub async fn set(&self, key: Vec<u8>, value: Vec<u8>) {
        self.map.lock().await.insert(
            key,
            Entry {
                value,
                expire_at: None,
            },
        );
    }

    pub async fn set_ex(&self, key: Vec<u8>, value: Vec<u8>, expire_at: Instant) {
        {
            self.map.lock().await.insert(
                key.clone(),
                Entry {
                    value,
                    expire_at: Some(expire_at),
                },
            );
        }

        self.expire_heap.lock().await.push(Reverse(ExpireEntry {
            key: key.clone(),
            expire_at,
        }));
    }

    pub async fn set_keep_ex(&self, key: Vec<u8>, value: Vec<u8>) {
        let mut map = self.map.lock().await;

        let expire_at = map.get(&key).and_then(|entry| entry.expire_at);

        map.insert(key, Entry { value, expire_at });
    }
}

impl MemoryStore {
    pub async fn rpush(&self, key: Vec<u8>, append_elements: Vec<Vec<u8>>) -> usize {
        let mut list_map = self.list_map.lock().await;

        if let Some(list) = list_map.get_mut(&key) {
            list.extend(append_elements);
            list.len()
        } else {
            let len = append_elements.len();
            list_map.insert(key, append_elements);
            len
        }
    }
}

pub type ExpireHeap = BinaryHeap<Reverse<ExpireEntry>>;

#[derive(Eq, PartialEq, Clone)]
pub struct ExpireEntry {
    key: Vec<u8>,
    expire_at: Instant,
}

impl ExpireEntry {
    pub fn new(key: Vec<u8>, expire_at: Instant) -> Self {
        Self { key, expire_at }
    }
}

impl Ord for ExpireEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.expire_at.cmp(&other.expire_at)
    }
}

impl PartialOrd for ExpireEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

pub async fn run_expiration_worker(store: Arc<MemoryStore>) {
    loop {
        let next = {
            let heap = store.expire_heap.lock().await;
            heap.peek().cloned()
        };

        match next {
            Some(Reverse(entry)) if entry.expire_at <= Instant::now() => {
                let entry = {
                    let mut heap = store.expire_heap.lock().await;
                    heap.pop().unwrap().0
                };

                let mut map = store.map.lock().await;
                if let Some(e) = map.get(&entry.key) {
                    if e.expire_at == Some(entry.expire_at) {
                        map.remove(&entry.key);
                    }
                }
            }
            _ => {
                tokio::time::sleep(Duration::from_millis(1000)).await;
            }
        }
    }
}
