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
            let len: i64 = list.len() as i64;
            if len == 0 {
                return vec![];
            }

            let start: usize = if start < -len {
                0
            } else if start < 0 {
                (len + start) as usize
            } else {
                start as usize
            };

            let stop: usize = if stop < -len {
                0
            } else if stop < 0 {
                (len + stop) as usize
            } else if stop < len {
                stop as usize
            } else {
                (len - 1) as usize
            } + 1;

            if start > stop {
                return vec![];
            }

            list[start..stop].iter().cloned().collect::<Vec<Vec<u8>>>()
        } else {
            vec![]
        }
    }

    pub async fn lpush(&self, key: Vec<u8>, mut append_elements: Vec<Vec<u8>>) -> usize {
        let mut list_map = self.map.lock().await;

        append_elements.reverse();

        if let Some(list) = list_map.get_mut(&key) {
            list.splice(0..0, append_elements);
            list.len()
        } else {
            let len = append_elements.len();
            list_map.insert(key, append_elements);
            len
        }
    }

    pub async fn llen(&self, key: &[u8]) -> usize {
        let mut list_map = self.map.lock().await;
        if let Some(list) = list_map.get_mut(key) {
            list.len()
        } else {
            0
        }
    }

    pub async fn lpop(&self, key: &[u8], count: i64) -> Vec<Vec<u8>> {
        let mut list_map = self.map.lock().await;
        if let Some(list) = list_map.get_mut(key) {
            let count: usize = min(max(count, 0) as usize, list.len());
            list.drain(0..count).collect()
        } else {
            vec![]
        }
    }
}
