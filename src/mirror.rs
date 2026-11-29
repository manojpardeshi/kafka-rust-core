//! Follow one upstream Kafka topic into the diskless root, preserving source offsets.
mod source;

use self::source::Source;
use crate::diskless::{Diskless, MAX_BATCHES, OBJECT_TARGET_BYTES};
use bytes::Bytes;
use kafka_rust_core::branch::ROOT;
use sha2::{Digest, Sha256};
use std::io;
use std::thread;
use std::time::{Duration, Instant};

pub(crate) const USAGE: &str = "kafka-broker mirror --source HOST:PORT --topic TOPIC";

pub(crate) fn run(mut args: impl Iterator<Item = String>) -> io::Result<()> {
    let (mut bootstrap, mut topic) = (None, None);
    while let Some(flag) = args.next() {
        let dest = match flag.as_str() {
            "--source" => &mut bootstrap,
            "--topic" => &mut topic,
            "--help" | "-h" => {
                println!("{USAGE}");
                return Ok(());
            }
            _ => return Err(io::Error::new(io::ErrorKind::InvalidInput, USAGE)),
        };
        let value = args
            .next()
            .filter(|v| !v.is_empty() && !v.starts_with("--"));
        if dest.is_some() || value.is_none() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, USAGE));
        }
        *dest = value;
    }
    let (Some(bootstrap), Some(topic)) = (bootstrap, topic) else {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, USAGE));
    };
    follow(&bootstrap, &topic)
}

struct Cursor {
    next: i64,
    epoch: Option<i32>,
}

fn follow(bootstrap: &str, topic: &str) -> io::Result<()> {
    let mut source = Source::open(bootstrap, topic)?;
    let bounds = source.bounds()?;
    let store = Diskless::open(ROOT)?;
    let heads = store.mirror_positions(topic, &source.cluster_id, source.topic_id, &bounds)?;
    let mut cursors = Vec::with_capacity(heads.len());
    for (partition, next) in heads.into_iter().enumerate() {
        let (start, end) = bounds[partition];
        let partition = partition as i32;
        let tail = store.mirror_tail(topic, partition)?;
        let mut epoch = None;
        if let Some((base, last_epoch, digest)) = tail {
            epoch = Some(last_epoch);
            // Verify retained evidence before following a new connection to the source.
            // When the previous batch has expired, Fetch still sends its leader epoch.
            if base >= start {
                let batches = source.fetch(partition, base)?;
                if !batches
                    .first()
                    .is_some_and(|bytes| Sha256::digest(bytes)[..] == digest)
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("source history differs at {topic}-{partition} offset {base}"),
                    ));
                }
            }
        }
        eprintln!(
            "mirror ready topic={topic} partition={partition} source_start={start} source_end={end} next_offset={next}"
        );
        cursors.push(Cursor { next, epoch });
    }

    let mut checked_at = Instant::now();
    loop {
        // Fetch fences the topic ID and current offset. Refresh metadata as well to
        // catch changes to the source partition set even when the topic is idle.
        if checked_at.elapsed() >= Duration::from_secs(5) {
            let refreshed = source.bounds()?;
            if refreshed.len() != cursors.len() {
                return Err(io::Error::other("source partition count changed"));
            }
            for (p, ((start, end), cursor)) in refreshed.into_iter().zip(&cursors).enumerate() {
                if !(start..=end).contains(&cursor.next) {
                    return Err(io::Error::other(format!(
                        "mirror cursor {} outside source range {start}..={end} for {topic}-{p}",
                        cursor.next
                    )));
                }
            }
            checked_at = Instant::now();
        }
        let mut advanced = false;
        for (partition, cursor) in cursors.iter_mut().enumerate() {
            let partition = partition as i32;
            let fetched = source.fetch_after(partition, cursor.next, cursor.epoch)?;
            let mut batches = fetched.as_slice();
            while !batches.is_empty() {
                let (pack, remaining) = batches.split_at(pack_len(batches));
                let next = store.mirror_append_batches(
                    topic,
                    source.topic_id,
                    partition,
                    cursor.next,
                    pack,
                )?;
                let last = pack.last().unwrap(); // all headers were validated before commit
                cursor.epoch = Some(i32::from_be_bytes(last[12..16].try_into().unwrap()));
                cursor.next = next;
                advanced = true;
                eprintln!(
                    "mirror checkpoint topic={topic} partition={partition} next_offset={next}"
                );
                batches = remaining;
            }
        }
        if !advanced {
            thread::sleep(Duration::from_millis(250));
        }
    }
}

// Apply the ordinary diskless object targets to each upstream Fetch response.
// A single larger batch must stay intact.
fn pack_len(batches: &[Bytes]) -> usize {
    let mut bytes = 0;
    for (index, batch) in batches.iter().take(MAX_BATCHES).enumerate() {
        bytes += batch.len();
        if bytes > OBJECT_TARGET_BYTES && index > 0 {
            return index;
        }
    }
    batches.len().min(MAX_BATCHES)
}
