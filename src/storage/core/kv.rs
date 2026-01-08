use std::collections::HashMap;

use tokio::{sync::Mutex, time::Instant};

pub struct KvStore {
    map: Mutex<HashMap<Vec<u8>, Entry>>,
}

impl KvStore {
    pub fn new() -> Self {
        Self {
            map: Mutex::new(HashMap::new()),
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

    pub async fn set(&self, key: &[u8], value: Vec<u8>) {
        self.map.lock().await.insert(
            key.to_vec(),
            Entry {
                value,
                expire_at: None,
            },
        );
    }

    pub async fn set_ex(&self, key: &[u8], value: Vec<u8>, expire_at: Instant) {
        self.map.lock().await.insert(
            key.to_vec(),
            Entry {
                value,
                expire_at: Some(expire_at),
            },
        );
    }

    pub async fn set_keep_ex(&self, key: &[u8], value: Vec<u8>) {
        let mut map = self.map.lock().await;

        let expire_at = map.get(key).and_then(|entry| entry.expire_at);

        map.insert(key.to_vec(), Entry { value, expire_at });
    }

    pub async fn delete_if_expired(&self, key: &[u8]) -> bool {
        let mut map = self.map.lock().await;
        if let Some(entry) = map.get(key) {
            if let Some(expire_at) = entry.expire_at {
                if expire_at <= Instant::now() {
                    map.remove(key);
                    return true;
                }
            }
        }
        false
    }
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
