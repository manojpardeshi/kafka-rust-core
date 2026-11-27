//! Process-local waiters receive committed changes from every broker via PostgreSQL LISTEN.
use crate::diskless::catalog::Catalog;
use postgres::fallible_iterator::FallibleIterator;
use std::collections::{BTreeSet, HashMap};
use std::io;
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread;
use std::time::Duration;

type Key = (String, i32);
#[derive(Default)]
pub struct Wake {
    waiters: Mutex<HashMap<usize, Weak<Ticket>>>,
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
                                let key = serde_json::from_str::<Key>(n.payload()).ok();
                                w.signal(key.as_ref().map(|(n, p)| (n.as_str(), *p)));
                            }
                        }
                        Ok(None) if !client.is_closed() => {}
                        _ => {
                            while weak.strong_count() > 0 {
                                if let Ok(c) = open() {
                                    client = c;
                                    if let Some(w) = weak.upgrade() {
                                        w.signal(None);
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
