use std::collections::HashMap;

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
}
