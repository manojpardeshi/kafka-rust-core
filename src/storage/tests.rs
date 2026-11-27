use super::*;
use std::sync::{Arc, Mutex};
use tempfile::tempdir;

fn varint(n: i64, out: &mut Vec<u8>) {
    let mut v = ((n as u64) << 1) ^ ((n >> 63) as u64);
    while v >= 128 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn checksum(batch: &mut [u8]) {
    let crc = crc32c::crc32c(&batch[21..]);
    batch[17..21].copy_from_slice(&crc.to_be_bytes());
}

fn batch(timestamps: &[i64]) -> Vec<u8> {
    let mut raw = vec![0; 61];
    raw[16] = 2;
    let count = timestamps.len() as i32;
    raw[23..27].copy_from_slice(&(count - 1).to_be_bytes());
    raw[27..35].copy_from_slice(&timestamps[0].to_be_bytes());
    raw[35..43].copy_from_slice(&timestamps.iter().max().unwrap().to_be_bytes());
    raw[43..57].fill(0xff);
    raw[57..61].copy_from_slice(&count.to_be_bytes());
    for (offset, &timestamp) in timestamps.iter().enumerate() {
        let mut record = vec![0];
        varint(timestamp - timestamps[0], &mut record);
        varint(offset as i64, &mut record);
        varint(-1, &mut record); // Null key, zero-length value.
        varint(0, &mut record);
        varint(1, &mut record); // One header, with a null value.
        varint(1, &mut record);
        record.push(b'h');
        varint(-1, &mut record);
        varint(record.len() as i64, &mut raw);
        raw.extend(record);
    }
    let size = (raw.len() - 12) as i32;
    raw[8..12].copy_from_slice(&size.to_be_bytes());
    checksum(&mut raw);
    raw
}

fn with_base(mut raw: Vec<u8>, base: i64) -> Vec<u8> {
    raw[..8].copy_from_slice(&base.to_be_bytes());
    raw
}

#[test]
fn rolls_segments_and_rebuilds_batch_and_timestamp_indexes() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("topic/0");
    let mut log = Log::open(&path, 128).unwrap();
    let first = batch(&[10, 30, 20]);
    let second = batch(&[5, 30]);
    let all = [first.clone(), with_base(second.clone(), 3)].concat();
    assert_eq!(
        log.append(&[first.clone(), second.clone()].concat())
            .unwrap(),
        0
    );
    assert!(segment_path(&path, 3).is_file());
    drop(log);
    let mut log = Log::open(&path, 128).unwrap();
    assert_eq!(log.end_offset(), 5);
    assert_eq!(log.fetch(0, usize::MAX).unwrap(), all);
    assert_eq!(log.fetch(1, 1).unwrap(), first);
    assert_eq!(log.fetch(2, all.len() - 1).unwrap(), first);
    assert_eq!(log.fetch(4, 1).unwrap(), with_base(second.clone(), 3));
    assert!(log.fetch(0, 0).unwrap().is_empty());
    assert!(log.fetch(5, 1024).unwrap().is_empty());
    assert!(log.fetch(-1, 1024).is_err());
    assert!(log.fetch(6, 1024).is_err());
    assert_eq!(log.offset_at(-2).unwrap(), (-1, 0));
    assert_eq!(log.offset_at(-1).unwrap(), (-1, 5));
    assert_eq!(log.offset_at(8).unwrap(), (10, 0));
    assert_eq!(log.offset_at(21).unwrap(), (30, 1));
    assert_eq!(log.offset_at(-3).unwrap(), (30, 1));
    assert_eq!(log.offset_at(31).unwrap(), (-1, -1));
    assert_eq!(log.append(&second).unwrap(), 5);
}

#[test]
fn invalid_record_sets_leave_partition_unchanged() {
    let dir = tempdir().unwrap();
    let mut log = Log::open(dir.path(), 1024).unwrap();
    let valid = batch(&[0, 1]);
    let mut failures = vec![Vec::new(), valid[..60].to_vec()];
    for (position, byte) in [
        (16, 1),
        (57, 1),
        (26, 2),
        (64, 12),
        (61, 127),
        (65, 3),
        (21, 0x00),
    ] {
        let mut bad = valid.clone();
        bad[position] = byte;
        if position == 21 {
            bad[22] = 7; // Unknown codec.
        }
        checksum(&mut bad);
        failures.push(bad);
    }
    let mut bad_crc = valid.clone();
    bad_crc[17] ^= 1;
    failures.push(bad_crc);
    for bad in failures {
        assert!(log.append(&bad).is_err());
        if !bad.is_empty() {
            assert!(log.append(&[valid.clone(), bad].concat()).is_err());
        }
        assert_eq!(log.end_offset(), 0);
        assert_eq!(fs::metadata(segment_path(dir.path(), 0)).unwrap().len(), 0);
    }
    assert_eq!(log.append(&valid).unwrap(), 0);
}

#[test]
fn recovery_removes_only_an_incomplete_active_tail() {
    let dir = tempdir().unwrap();
    let raw = batch(&[100]);
    let next = with_base(raw.clone(), 1);
    let path = segment_path(dir.path(), 0);
    for tear in [1, 8, 11, 12, 25, next.len() - 1] {
        fs::write(&path, [raw.as_slice(), &next[..tear]].concat()).unwrap();
        let mut log = Log::open(dir.path(), 4096).unwrap();
        assert_eq!(log.end_offset(), 1);
        assert_eq!(fs::metadata(&path).unwrap().len(), raw.len() as u64);
        assert_eq!(log.append(&raw).unwrap(), 1);
    }
    let mut damaged = next.clone();
    damaged[17] ^= 1;
    let complete = [raw.clone(), damaged].concat();
    fs::write(&path, &complete).unwrap();
    assert_eq!(
        Log::open(dir.path(), 4096).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(fs::read(&path).unwrap(), complete);
    fs::write(&path, [raw.as_slice(), &next[..30]].concat()).unwrap();
    fs::write(segment_path(dir.path(), 1), &next).unwrap();
    assert!(Log::open(dir.path(), 4096).is_err());
    assert_eq!(fs::metadata(&path).unwrap().len(), raw.len() as u64 + 30);
}

#[test]
fn recovery_rejects_missing_or_reordered_offsets() {
    let dir = tempdir().unwrap();
    let raw = batch(&[1, 2]);
    fs::write(segment_path(dir.path(), 0), &raw).unwrap();
    fs::write(segment_path(dir.path(), 3), with_base(raw.clone(), 3)).unwrap();
    assert!(Log::open(dir.path(), 1).is_err());
    fs::remove_file(segment_path(dir.path(), 3)).unwrap();
    fs::write(
        segment_path(dir.path(), 0),
        [raw.clone(), with_base(raw, 1)].concat(),
    )
    .unwrap();
    assert!(Log::open(dir.path(), 1).is_err());
}

#[test]
fn write_failure_poisons_until_reopened_without_publishing_an_offset() {
    let dir = tempdir().unwrap();
    let mut log = Log::open(dir.path(), 2048).unwrap();
    let raw = batch(&[1]);
    log.append(&raw).unwrap();
    // Substituting a read-only handle produces a real failed write even as root.
    log.active = File::open(segment_path(dir.path(), 0)).unwrap();
    assert!(log.append(&raw).is_err());
    assert_eq!(log.end_offset(), 1);
    assert!(log.append(&raw).is_err());
    assert!(log.fetch(0, 10).is_err());
    drop(log);
    let mut log = Log::open(dir.path(), 2048).unwrap();
    assert_eq!(log.fetch(0, 10).unwrap(), raw);
    assert_eq!(log.append(&raw).unwrap(), 1);
}

#[test]
fn serialized_concurrent_producers_get_distinct_durable_ranges() {
    let dir = tempdir().unwrap();
    let log = Arc::new(Mutex::new(Log::open(dir.path(), 300).unwrap()));
    let mut offsets = std::thread::scope(|scope| {
        let mut workers = Vec::new();
        for worker in 0..6 {
            let log = Arc::clone(&log);
            workers.push(scope.spawn(move || {
                (0..4)
                    .map(|i| log.lock().unwrap().append(&batch(&[worker, i])).unwrap())
                    .collect::<Vec<_>>()
            }));
        }
        workers
            .into_iter()
            .flat_map(|worker| worker.join().unwrap())
            .collect::<Vec<_>>()
    });
    offsets.sort_unstable();
    assert_eq!(offsets, (0..48).step_by(2).collect::<Vec<_>>());
    drop(log);
    let log = Log::open(dir.path(), 300).unwrap();
    assert_eq!(log.end_offset(), 48);
}

#[test]
fn compressed_records_keep_wire_bytes_and_are_validated_on_recovery() {
    use flate2::{Compression, write::GzEncoder};
    use lz4_flex::frame::FrameEncoder;
    use std::io::Write;

    let mut original = batch(&[100, 10, 120, 30]);
    // The searchable maximum must come from the actual records.
    original[35..43].copy_from_slice(&999_i64.to_be_bytes());
    let records = &original[61..];
    let mut gzip = GzEncoder::new(Vec::new(), Compression::default());
    gzip.write_all(records).unwrap();
    let mut lz4 = FrameEncoder::new(Vec::new());
    lz4.write_all(records).unwrap();
    let mut xerial = b"\x82SNAPPY\0\0\0\0\x01\0\0\0\x01".to_vec();
    for chunk in records.chunks(9) {
        let compressed = snap::raw::Encoder::new().compress_vec(chunk).unwrap();
        xerial.extend_from_slice(&(compressed.len() as u32).to_be_bytes());
        xerial.extend(compressed);
    }
    let codecs = [
        (1_u16, gzip.finish().unwrap()),
        (2, xerial),
        (2, snap::raw::Encoder::new().compress_vec(records).unwrap()),
        (3, lz4.finish().unwrap()),
        (4, zstd::stream::encode_all(records, 3).unwrap()),
    ];
    for (codec, encoded) in codecs {
        let encode_batch = |compressed: &[u8]| {
            let mut batch = original[..61].to_vec();
            batch.extend(compressed);
            let length = (batch.len() - 12) as i32;
            batch[8..12].copy_from_slice(&length.to_be_bytes());
            batch[21..23].copy_from_slice(&codec.to_be_bytes());
            checksum(&mut batch);
            batch
        };
        let compressed = encode_batch(&encoded);
        let dir = tempdir().unwrap();
        let mut log = Log::open(dir.path(), 1024).unwrap();
        assert_eq!(log.append(&compressed).unwrap(), 0);
        assert!(
            log.append(&encode_batch(&encoded[..encoded.len() - 1]))
                .is_err()
        );
        if codec == 3 {
            assert!(
                log.append(&encode_batch(&encoded[..encoded.len() - 4]))
                    .is_err()
            );
        }
        let mut short_count = compressed.clone();
        short_count[23..27].copy_from_slice(&2_i32.to_be_bytes());
        short_count[57..61].copy_from_slice(&3_i32.to_be_bytes());
        checksum(&mut short_count);
        assert!(log.append(&short_count).is_err());
        let mut corrupt_crc = compressed.clone();
        corrupt_crc[17] ^= 1;
        assert!(log.append(&corrupt_crc).is_err());
        drop(log);
        let log = Log::open(dir.path(), 1024).unwrap();
        assert_eq!(log.end_offset(), 4);
        assert_eq!(log.fetch(0, 1024).unwrap(), compressed);
        assert_eq!(log.offset_at(110).unwrap(), (120, 2));
        assert_eq!(log.offset_at(121).unwrap(), (-1, -1));
    }
}
