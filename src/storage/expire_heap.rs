use std::{cmp::Reverse, collections::BinaryHeap};

use tokio::{sync::Mutex, time::Instant};

#[derive(Eq, PartialEq, Clone)]
pub struct ExpireEntry {
    key: Vec<u8>,
    expire_at: Instant,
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

pub struct ExpireHeap {
    inner: Mutex<BinaryHeap<Reverse<ExpireEntry>>>,
}

impl ExpireHeap {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(BinaryHeap::new()),
        }
    }

    /// push entry into heap
    pub async fn push(&self, key: &[u8], expire_at: Instant) {
        let mut inner = self.inner.lock().await;
        inner.push(Reverse(ExpireEntry {
            key: key.to_vec(),
            expire_at,
        }))
    }

    /// get the entry's key which has smallest expire_at and expire_at <= Instant::now()
    /// if there exists no element which satisfies that condition, return None
    pub async fn top(&self) -> Option<Vec<u8>> {
        let mut inner = self.inner.lock().await;

        let top_element = inner.peek().cloned();

        match top_element {
            Some(Reverse(entry)) if entry.expire_at <= Instant::now() => {
                Some(inner.pop().unwrap().0.key)
            }
            _ => None,
        }
    }
}
