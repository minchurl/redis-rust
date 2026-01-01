use std::{collections::HashMap, time::Duration};

use tokio::{sync::Mutex, time::Instant};

pub struct MemoryStore {
    map: Mutex<HashMap<Vec<u8>, Entry>>,
    list_map: Mutex<HashMap<Vec<u8>, Vec<Vec<u8>>>>,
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
        self.map.lock().await.insert(
            key,
            Entry {
                value,
                expire_at: Some(expire_at),
            },
        );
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
