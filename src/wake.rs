//! Process-local waiters receive committed changes from every broker via PostgreSQL LISTEN.
use crate::diskless::catalog::Catalog;
use postgres::fallible_iterator::FallibleIterator;
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::io;
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread;
use std::time::{Duration, Instant};

type Key = (String, i32);
const MAX_HEADS: usize = 4096;
// A silently stalled listener cannot keep serving a head forever. Hits never
// renew the deadline. During a detected disconnect all fetches use the catalog.
const HEAD_TTL: Duration = Duration::from_secs(5);

#[derive(Clone, Copy)]
struct Head {
    start: i64,
    end: i64,
    verified: Option<Instant>,
}

#[derive(Default)]
struct Heads {
    listening: bool,
    generation: u64,
    entries: HashMap<Key, Head>,
    order: VecDeque<Key>,
}

impl Heads {
    fn entry(&mut self, key: Key) -> &mut Head {
        if !self.entries.contains_key(&key) {
            if self.entries.len() >= MAX_HEADS {
                self.entries.remove(&self.order.pop_front().unwrap());
            }
            self.order.push_back(key.clone());
        }
        self.entries.entry(key).or_insert(Head {
            start: 0,
            end: 0,
            verified: None,
        })
    }

    fn insert(&mut self, key: Key, start: i64, end: i64) {
        let known = self.entry(key);
        // A SQL read or locally acknowledged publication can be ahead of LISTEN.
        if known.start <= start && known.end <= end {
            *known = Head {
                start,
                end,
                verified: Some(Instant::now()),
            };
        }
    }

    fn reset(&mut self) {
        self.generation = self.generation.wrapping_add(1);
        self.entries.clear();
        self.order.clear();
    }
}
#[derive(Default)]
pub struct Wake {
    waiters: Mutex<HashMap<usize, Weak<Ticket>>>,
    heads: Mutex<Heads>,
}
pub struct Ticket {
    keys: BTreeSet<Key>,
    signal: Mutex<bool>,
    event: Condvar,
    owner: Weak<Wake>,
}
impl Drop for Ticket {
    fn drop(&mut self) {
        if let Some(w) = self.owner.upgrade() {
            w.waiters
                .lock()
                .unwrap()
                .remove(&(self as *const Self as usize));
        }
    }
}
impl Ticket {
    pub fn wait(&self, timeout: Duration) {
        drop(
            self.event
                .wait_timeout_while(self.signal.lock().unwrap(), timeout, |ready| !*ready)
                .unwrap(),
        );
    }
}
impl Wake {
    // The generation ticket prevents an in-flight catalog read from repopulating
    // a head after a notification or a LISTEN session boundary.
    pub fn empty_head(&self, key: &Key, offset: i64) -> Result<(i64, i64), u64> {
        let heads = self.heads.lock().unwrap();
        if heads.listening
            && let Some(head) = heads.entries.get(key)
            && offset == head.end
            && head.verified.is_some_and(|t| t.elapsed() < HEAD_TTL)
        {
            return Ok((head.start, head.end));
        }
        Err(heads.generation)
    }

    pub fn remember(&self, key: Key, generation: u64, start: i64, end: i64) {
        let mut heads = self.heads.lock().unwrap();
        if heads.listening && generation == heads.generation {
            heads.insert(key, start, end);
        }
    }

    // The local producer can receive its commit before this process consumes
    // the corresponding NOTIFY. Fence an older cached head before sending ACK.
    pub fn acknowledged(&self, topic: &str, partition: i32, base: i64) {
        let key = (topic.to_owned(), partition);
        let mut heads = self.heads.lock().unwrap();
        if !heads.listening {
            return;
        }
        let head = heads.entry(key.clone());
        if head.end > base {
            return;
        }
        // Older notifications already in the socket must not revive a head
        // preceding this batch. Its actual end may exceed this lower bound.
        head.end = base + 1;
        head.verified = None;
        heads.generation = heads.generation.wrapping_add(1);
        drop(heads);
        self.signal(Some((&key.0, key.1)));
    }

    fn listener_state(&self, listening: bool) {
        let mut heads = self.heads.lock().unwrap();
        heads.listening = listening;
        heads.reset();
        drop(heads);
        self.signal(None);
    }

    fn notified(&self, payload: &str) {
        let mut heads = self.heads.lock().unwrap();
        let key = if let Ok((name, p, start, end)) =
            serde_json::from_str::<(String, i32, i64, i64)>(payload)
            && 0 <= start
            && start <= end
        {
            let key = (name, p);
            heads.generation = heads.generation.wrapping_add(1);
            heads.insert(key.clone(), start, end);
            Some(key)
        } else {
            // Branch deletion, legacy payload, or an unrecognized notification.
            heads.reset();
            None
        };
        drop(heads);
        self.signal(key.as_ref().map(|(name, p)| (name.as_str(), *p)));
    }

    pub fn observe(self: &Arc<Self>, keys: impl Iterator<Item = Key>) -> Arc<Ticket> {
        let ticket = Arc::new(Ticket {
            keys: keys.collect(),
            signal: Mutex::default(),
            event: Condvar::new(),
            owner: Arc::downgrade(self),
        });
        self.waiters
            .lock()
            .unwrap()
            .insert(Arc::as_ptr(&ticket) as usize, Arc::downgrade(&ticket));
        ticket
    }
    pub fn signal(&self, key: Option<(&str, i32)>) {
        // Release the registry before dropping any strong reference (Ticket::drop unregisters).
        let listeners: Vec<_> = self
            .waiters
            .lock()
            .unwrap()
            .values()
            .filter_map(Weak::upgrade)
            .collect();
        for t in listeners {
            if key.is_none_or(|(n, p)| t.keys.contains(&(n.to_owned(), p))) {
                *t.signal.lock().unwrap() = true;
                t.event.notify_one();
            }
        }
    }
    pub fn listen(catalog: &Catalog) -> io::Result<Arc<Self>> {
        let wake = Arc::new(Self::default());
        let weak = Arc::downgrade(&wake);
        let config = catalog.config.clone();
        let cluster = uuid::Uuid::parse_str(&catalog.cluster_id).map_err(io::Error::other)?;
        let listen = format!("LISTEN kbr_{}", cluster.simple());
        let open = move || {
            let mut c = kafka_rust_core::catalog_db::connect(&config)?;
            c.batch_execute(&listen)
                .map_err(kafka_rust_core::catalog_db::database_error)?;
            Ok::<_, io::Error>(c)
        };
        let mut client = open()?;
        wake.listener_state(true);
        thread::Builder::new()
            .name("kafka-fetch-notifications".into())
            .spawn(move || {
                while weak.strong_count() > 0 {
                    let message = {
                        let mut notifications = client.notifications();
                        notifications.timeout_iter(Duration::from_secs(2)).next()
                    };
                    match message {
                        Ok(Some(n)) => {
                            if let Some(w) = weak.upgrade() {
                                w.notified(n.payload());
                            }
                        }
                        Ok(None) if !client.is_closed() => {}
                        _ => {
                            if let Some(w) = weak.upgrade() {
                                w.listener_state(false);
                            }
                            while weak.strong_count() > 0 {
                                if let Ok(c) = open() {
                                    client = c;
                                    if let Some(w) = weak.upgrade() {
                                        w.listener_state(true);
                                    }
                                    break;
                                }
                                thread::sleep(Duration::from_millis(250));
                            }
                        }
                    }
                }
            })?;
        Ok(wake)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fresh_heads_survive_only_their_listen_session_and_generation() {
        let wake = Wake::default();
        let key = ("topic".to_owned(), 1);
        wake.listener_state(true);
        let generation = wake.empty_head(&key, 2).unwrap_err();
        wake.notified(r#"["topic",1,0,3]"#);
        wake.remember(key.clone(), generation, 0, 2);
        assert!(wake.empty_head(&key, 2).is_err());
        assert_eq!(wake.empty_head(&key, 3), Ok((0, 3)));
        wake.acknowledged("topic", 1, 3);
        wake.notified(r#"["topic",1,0,3]"#);
        assert!(wake.empty_head(&key, 3).is_err());
        assert!(wake.empty_head(&key, 4).is_err());
        wake.notified(r#"["topic",1,0,4]"#);
        wake.notified(r#"["topic",1,2,4]"#);
        wake.notified(r#"["topic",1,0,3]"#);
        assert_eq!(wake.empty_head(&key, 4), Ok((2, 4)));
        let before_disconnect = wake.empty_head(&key, 5).unwrap_err();
        wake.listener_state(false);
        assert!(wake.empty_head(&key, 4).is_err());
        wake.remember(key.clone(), wake.empty_head(&key, 4).unwrap_err(), 2, 4);
        assert!(wake.empty_head(&key, 4).is_err());
        wake.listener_state(true);
        wake.remember(key.clone(), before_disconnect, 2, 4);
        assert!(wake.empty_head(&key, 4).is_err());
        wake.notified(r#"["topic",1,2,5]"#);
        wake.heads
            .lock()
            .unwrap()
            .entries
            .get_mut(&key)
            .unwrap()
            .verified = Some(Instant::now() - HEAD_TTL);
        assert!(wake.empty_head(&key, 5).is_err());
        wake.notified(r#"["topic",1,2,6]"#);
        let before_deletion = wake.empty_head(&key, 7).unwrap_err();
        wake.notified("null");
        wake.remember(key.clone(), before_deletion, 2, 6);
        assert!(wake.empty_head(&key, 6).is_err());
    }
}
