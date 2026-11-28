//! FIFO cache of immutable Blob ranges. A packed object can serve any contained batch.
use bytes::Bytes;
use std::collections::{BTreeMap, HashMap, VecDeque};

pub(super) struct Cache {
    objects: HashMap<String, BTreeMap<u64, Bytes>>,
    order: VecDeque<(String, u64)>,
    bytes: usize,
    limit: usize,
}

impl Cache {
    pub fn new(limit: usize) -> Self {
        Self {
            objects: HashMap::new(),
            order: VecDeque::new(),
            bytes: 0,
            limit,
        }
    }

    pub fn get(&self, key: &str, start: u64, size: u64) -> Option<Bytes> {
        let (&base, data) = self.objects.get(key)?.range(..=start).next_back()?;
        let offset = usize::try_from(start - base).ok()?;
        let end = offset.checked_add(usize::try_from(size).ok()?)?;
        (end <= data.len()).then(|| data.slice(offset..end))
    }

    pub fn insert(&mut self, key: &str, start: u64, data: Bytes) {
        if data.is_empty() || data.len() > self.limit {
            return;
        }
        // Concurrent readers can fetch overlapping spans. Keep the first cached
        // span and preserve unambiguous lookup by the preceding object offset.
        let Some(end) = start.checked_add(data.len() as u64) else {
            return;
        };
        if let Some(ranges) = self.objects.get(key)
            && let Some((&prior, bytes)) = ranges.range(..end).next_back()
            && prior + bytes.len() as u64 > start
        {
            return;
        }
        while self.bytes > self.limit - data.len() || self.order.len() >= 1024 {
            let (old_key, base) = self.order.pop_front().unwrap();
            let ranges = self.objects.get_mut(&old_key).unwrap();
            self.bytes -= ranges.remove(&base).unwrap().len();
            if ranges.is_empty() {
                self.objects.remove(&old_key);
            }
        }
        self.bytes += data.len();
        self.order.push_back((key.to_owned(), start));
        self.objects
            .entry(key.to_owned())
            .or_default()
            .insert(start, data);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packed_ranges_obey_the_byte_budget_and_never_cross_gaps() {
        let mut cache = Cache::new(6);
        cache.insert("a", 2, Bytes::from_static(b"abcd"));
        cache.insert("a", 8, Bytes::from_static(b"xy"));
        assert_eq!(cache.get("a", 3, 2).unwrap(), &b"bc"[..]);
        assert!(cache.get("a", 5, 4).is_none());
        cache.insert("b", 0, Bytes::from_static(b"123"));
        assert!(cache.get("a", 3, 2).is_none());
        assert_eq!(cache.get("a", 8, 2).unwrap(), &b"xy"[..]);
        assert_eq!(cache.bytes, 5);
        let mut disabled = Cache::new(0);
        disabled.insert("a", 0, Bytes::from_static(b"x"));
        assert!(disabled.get("a", 0, 1).is_none());
    }
}
