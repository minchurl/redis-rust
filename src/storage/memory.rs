use std::{collections::HashMap, time::Duration};

use tokio::{sync::Mutex, time::Instant};

pub struct MemoryStore {
    map: Mutex<HashMap<Vec<u8>, Entry>>,
}
struct Entry {
    value: Vec<u8>,
    expire_at: Option<Instant>,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self {
            map: Mutex::new(HashMap::new()),
        }
    }

    pub async fn exists(&self, key: &[u8]) -> bool {
        let mut map = self.map.lock().await;
        match map.get(key) {
            Some(entry) => {
                if let Some(entry_expire_at) = entry.expire_at {
                    if Instant::now() >= entry_expire_at {
                        map.remove(key);
                        return false;
                    }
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
                if let Some(entry_expire_at) = entry.expire_at {
                    if Instant::now() >= entry_expire_at {
                        map.remove(key);
                        return None;
                    }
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

        let expire_at = map.get(key.as_slice()).and_then(|entry| entry.expire_at);

        map.insert(key, Entry { value, expire_at });
    }
}
