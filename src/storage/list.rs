use std::{
    cmp::{max, min},
    collections::HashMap,
};

use tokio::sync::Mutex;

pub struct ListStore {
    map: Mutex<HashMap<Vec<u8>, Vec<Vec<u8>>>>,
}

impl ListStore {
    pub fn new() -> Self {
        Self {
            map: Mutex::new(HashMap::new()),
        }
    }
    pub async fn rpush(&self, key: Vec<u8>, append_elements: Vec<Vec<u8>>) -> usize {
        let mut list_map = self.map.lock().await;

        if let Some(list) = list_map.get_mut(&key) {
            list.extend(append_elements);
            list.len()
        } else {
            let len = append_elements.len();
            list_map.insert(key, append_elements);
            len
        }
    }
    pub async fn lrange(&self, key: &[u8], start: i64, stop: i64) -> Vec<Vec<u8>> {
        let list_map = self.map.lock().await;
        if let Some(list) = list_map.get(key) {
            if list.len() == 0 {
                return vec![];
            }
            let start: usize = max(start, 0) as usize;
            let stop: usize = min(stop + 1, list.len() as i64) as usize;
            if start > stop {
                return vec![];
            }

            list[start..stop].iter().cloned().collect::<Vec<Vec<u8>>>()
        } else {
            vec![]
        }
    }
}
