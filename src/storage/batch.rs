use std::borrow::Cow;
use std::io::{self, Read};

use super::invalid;

pub(crate) const PREFIX: usize = 12;
const HEADER: usize = 61;
// A damaged length field must not cause an unbounded allocation during startup.
const MAX_BATCH_BYTES: usize = 128 * 1024 * 1024;

pub(crate) fn length(prefix: &[u8]) -> io::Result<usize> {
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

pub(crate) struct Summary {
    pub count: i32,
    pub max_timestamp: i64,
}

pub(crate) fn validate(batch: &[u8], mut on_record: impl FnMut(i32, i64)) -> io::Result<Summary> {
    if length(batch)? != batch.len() || batch[16] != 2 {
        return Err(invalid("invalid magic-2 record batch"));
    }
    let checksum = u32::from_be_bytes(batch[17..21].try_into().unwrap());
    if checksum != crc32c::crc32c(&batch[21..]) {
        return Err(invalid("record batch CRC32C mismatch"));
    }
    let attributes = u16::from_be_bytes(batch[21..23].try_into().unwrap());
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
    let payload = records_payload(attributes & 7, &batch[HEADER..], MAX_BATCH_BYTES - HEADER)?;
    let mut records = payload.as_ref();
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

// Kafka compresses only the records following the magic-2 header. Keep the
// original bytes in storage and decode a bounded view for semantic validation.
fn records_payload(codec: u16, input: &[u8], limit: usize) -> io::Result<Cow<'_, [u8]>> {
    let output = match codec {
        0 => return Ok(Cow::Borrowed(input)),
        1 => read_bounded(flate2::read::MultiGzDecoder::new(input), limit),
        2 => decode_snappy(input, limit),
        3 => {
            // FrameDecoder accepts a physical EOF in place of an LZ4 end mark.
            // Kafka uses a complete standard frame for magic 2.
            if !input.starts_with(&[0x04, 0x22, 0x4d, 0x18]) {
                return Err(invalid("invalid LZ4 frame magic"));
            }
            let mut reader = StrictFrameInput(input);
            let bytes = read_bounded(lz4_flex::frame::FrameDecoder::new(&mut reader), limit)?;
            if !reader.0.is_empty() {
                return Err(invalid("trailing LZ4 data"));
            }
            Ok(bytes)
        }
        4 => {
            let mut decoder = zstd::stream::read::Decoder::with_buffer(input)
                .map_err(|_| invalid("invalid zstd stream"))?;
            decoder
                .window_log_max(MAX_BATCH_BYTES.ilog2())
                .map_err(|_| invalid("invalid zstd window"))?;
            read_bounded(decoder, limit)
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "unknown batch compression",
            ));
        }
    }?;
    Ok(Cow::Owned(output))
}

struct StrictFrameInput<'a>(&'a [u8]);

impl Read for StrictFrameInput<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.0.is_empty() && !buf.is_empty() {
            return Err(invalid("truncated LZ4 frame"));
        }
        self.0.read(buf)
    }
}

fn read_bounded(mut reader: impl Read, limit: usize) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut block = [0; 8192];
    loop {
        let size = reader
            .read(&mut block)
            .map_err(|_| invalid("corrupt compressed records"))?;
        if size == 0 {
            return Ok(bytes);
        }
        if size > limit - bytes.len() {
            return Err(invalid("decompressed record batch exceeds limit"));
        }
        bytes.extend_from_slice(&block[..size]);
    }
}

fn decode_snappy(mut input: &[u8], limit: usize) -> io::Result<Vec<u8>> {
    const MAGIC: &[u8] = b"\x82SNAPPY\0";
    let framed = input.starts_with(MAGIC);
    if framed {
        take(&mut input, MAGIC.len())?;
        let version = u32::from_be_bytes(take(&mut input, 4)?.try_into().unwrap());
        let compatible = u32::from_be_bytes(take(&mut input, 4)?.try_into().unwrap());
        if version == 0 || compatible != 1 {
            return Err(invalid("unsupported Xerial Snappy framing"));
        }
    }
    let mut output = Vec::new();
    let mut decoder = snap::raw::Decoder::new();
    while !input.is_empty() {
        let size = if framed {
            u32::from_be_bytes(take(&mut input, 4)?.try_into().unwrap()) as usize
        } else {
            input.len()
        };
        let chunk = take(&mut input, size)?;
        if chunk.is_empty() {
            return Err(invalid("empty Snappy chunk"));
        }
        let decoded =
            snap::raw::decompress_len(chunk).map_err(|_| invalid("invalid Snappy length"))?;
        let start = output.len();
        if decoded > limit - start {
            return Err(invalid("decompressed record batch exceeds limit"));
        }
        output.resize(start + decoded, 0);
        decoder
            .decompress(chunk, &mut output[start..])
            .map_err(|_| invalid("invalid Snappy records"))?;
    }
    Ok(output)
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn decompression_limit_applies_to_output_and_snappy_length_prefixes() {
        let bytes = [0; 4096];
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gzip.write_all(&bytes).unwrap();
        let mut lz4 = lz4_flex::frame::FrameEncoder::new(Vec::new());
        lz4.write_all(&bytes).unwrap();
        for (codec, frame) in [
            (1, gzip.finish().unwrap()),
            (2, snap::raw::Encoder::new().compress_vec(&bytes).unwrap()),
            (3, lz4.finish().unwrap()),
            (4, zstd::stream::encode_all(&bytes[..], 1).unwrap()),
        ] {
            assert_eq!(
                records_payload(codec, &frame, 4096).unwrap().as_ref(),
                bytes
            );
            assert!(records_payload(codec, &frame, 4095).is_err());
        }
        assert!(decode_snappy(&[255, 255, 255, 255, 15], 128).is_err());
        let mut chunks = b"\x82SNAPPY\0\0\0\0\x01\0\0\0\x01".to_vec();
        let encoded = snap::raw::Encoder::new().compress_vec(&bytes).unwrap();
        for _ in 0..2 {
            chunks.extend(&(encoded.len() as u32).to_be_bytes());
            chunks.extend(&encoded);
        }
        assert!(decode_snappy(&chunks, 4096).is_err());
    }
}
