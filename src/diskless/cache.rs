//! A bounded FIFO of immutable, range-addressed Kafka batches.
use bytes::Bytes;
use std::collections::{HashMap, VecDeque};

type Range = (String, u64, u64);
#[derive(Default)]
pub(super) struct Cache {
    entries: HashMap<Range, Bytes>,
    order: VecDeque<Range>,
    bytes: usize,
}
impl Cache {
    const LIMIT: usize = 16 * 1024 * 1024;
    pub fn get(&self, key: &str, start: u64, size: u64) -> Option<Bytes> {
        self.entries.get(&(key.to_owned(), start, size)).cloned()
    }
    pub fn insert(&mut self, key: &str, start: u64, size: u64, data: Bytes) {
        let k = (key.to_owned(), start, size);
        if data.len() > Self::LIMIT || self.entries.contains_key(&k) {
            return;
        }
        while self.bytes + data.len() > Self::LIMIT || self.order.len() >= 1024 {
            let oldest = self
                .order
                .pop_front()
                .expect("eviction requires a cached entry");
            self.bytes -= self.entries.remove(&oldest).unwrap().len();
        }
        self.bytes += data.len();
        self.order.push_back(k.clone());
        self.entries.insert(k, data);
    }
}
