use std::io;

use super::invalid;

pub(super) const PREFIX: usize = 12;
const HEADER: usize = 61;
// A damaged length field must not cause an unbounded allocation during startup.
const MAX_BATCH_BYTES: usize = 128 * 1024 * 1024;

pub(super) fn length(prefix: &[u8]) -> io::Result<usize> {
    let field = prefix
        .get(8..PREFIX)
        .ok_or_else(|| invalid("short batch prefix"))?;
    let length = i32::from_be_bytes(field.try_into().unwrap());
    let size = usize::try_from(length).map_err(|_| invalid("negative batch length"))? + PREFIX;
    if !(HEADER..=MAX_BATCH_BYTES).contains(&size) {
        return Err(invalid("invalid batch length"));
    }
    Ok(size)
}

pub(super) struct Summary {
    pub count: i32,
    pub max_timestamp: i64,
}

pub(super) fn validate(batch: &[u8], mut on_record: impl FnMut(i32, i64)) -> io::Result<Summary> {
    if length(batch)? != batch.len() || batch[16] != 2 {
        return Err(invalid("invalid magic-2 record batch"));
    }
    let checksum = u32::from_be_bytes(batch[17..21].try_into().unwrap());
    if checksum != crc32c::crc32c(&batch[21..]) {
        return Err(invalid("record batch CRC32C mismatch"));
    }
    let attributes = u16::from_be_bytes(batch[21..23].try_into().unwrap());
    if attributes & 0b111 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "unsupported batch compression",
        ));
    }
    if attributes & 0x30 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "unsupported transactional or control batch",
        ));
    }
    let count = i32::from_be_bytes(batch[57..61].try_into().unwrap());
    let last_delta = i32::from_be_bytes(batch[23..27].try_into().unwrap());
    if count <= 0 || last_delta != count - 1 {
        return Err(invalid("invalid batch offset range"));
    }
    let base_timestamp = i64::from_be_bytes(batch[27..35].try_into().unwrap());
    let append_timestamp = i64::from_be_bytes(batch[35..43].try_into().unwrap());
    let mut max_timestamp = i64::MIN;
    let mut records = &batch[HEADER..];
    for offset in 0..count {
        let size = nonnegative(&mut records)?;
        let mut record = take(&mut records, size)?;
        take(&mut record, 1)?; // record attributes
        let delta = signed_varint(&mut record, 64)?;
        let timestamp = if attributes & 8 != 0 {
            append_timestamp
        } else {
            base_timestamp
                .checked_add(delta)
                .ok_or_else(|| invalid("timestamp overflow"))?
        };
        if signed_varint(&mut record, 32)? != i64::from(offset) {
            return Err(invalid("record offset delta is not contiguous"));
        }
        nullable_bytes(&mut record)?; // key
        nullable_bytes(&mut record)?; // value
        let headers = nonnegative(&mut record)?;
        for _ in 0..headers {
            let key_size = nonnegative(&mut record)?;
            let key = take(&mut record, key_size)?;
            std::str::from_utf8(key).map_err(|_| invalid("header key is not UTF-8"))?;
            nullable_bytes(&mut record)?;
        }
        if !record.is_empty() {
            return Err(invalid("bytes after record body"));
        }
        on_record(offset, timestamp);
        max_timestamp = max_timestamp.max(timestamp);
    }
    if !records.is_empty() {
        return Err(invalid("bytes after final record"));
    }
    Ok(Summary {
        count,
        max_timestamp,
    })
}

fn take<'a>(input: &mut &'a [u8], len: usize) -> io::Result<&'a [u8]> {
    let (value, rest) = input
        .split_at_checked(len)
        .ok_or_else(|| invalid("truncated record"))?;
    *input = rest;
    Ok(value)
}

fn signed_varint(input: &mut &[u8], bits: u32) -> io::Result<i64> {
    let mut raw = 0_u64;
    for shift in (0..bits).step_by(7) {
        let byte = take(input, 1)?[0];
        let payload = u64::from(byte & 0x7f);
        let remaining = bits - shift;
        if remaining < 7 && payload >= (1 << remaining) {
            return Err(invalid("varint overflow"));
        }
        raw |= payload << shift;
        if byte & 0x80 == 0 {
            return Ok((raw >> 1) as i64 ^ -((raw & 1) as i64));
        }
    }
    Err(invalid("varint overflow"))
}

fn nonnegative(input: &mut &[u8]) -> io::Result<usize> {
    usize::try_from(signed_varint(input, 32)?).map_err(|_| invalid("negative count or length"))
}

fn nullable_bytes(input: &mut &[u8]) -> io::Result<()> {
    let size = signed_varint(input, 32)?;
    if size != -1 {
        take(
            input,
            usize::try_from(size).map_err(|_| invalid("negative byte length"))?,
        )?;
    }
    Ok(())
}
