//! The command tag and fields below are part of the replicated on-disk format.
//! Kafka batches are copied verbatim, except for their base offsets during application.
use crate::broker::{MAX_PARTITIONS, Topic, valid_name};
use std::io;
use uuid::Uuid;

pub(super) enum Command<'a> {
    Create(Topic),
    Append {
        name: &'a str,
        partition: i32,
        batches: &'a [u8],
    },
}

impl Command<'_> {
    pub(super) fn encode(&self) -> Vec<u8> {
        let (tag, name, number, payload) = match self {
            Self::Create(topic) => (
                1,
                topic.name.as_str(),
                topic.partitions,
                topic.id.as_bytes().as_slice(),
            ),
            Self::Append {
                name,
                partition,
                batches,
            } => (2, *name, *partition, *batches),
        };
        let mut out = Vec::with_capacity(6 + name.len() + payload.len());
        out.extend([tag, u8::try_from(name.len()).expect("validated topic name")]);
        out.extend_from_slice(name.as_bytes());
        out.extend_from_slice(&number.to_be_bytes());
        out.extend_from_slice(payload);
        out
    }

    pub(super) fn decode(input: &[u8]) -> io::Result<Command<'_>> {
        let invalid = || io::Error::new(io::ErrorKind::InvalidData, "malformed replicated command");
        let [tag, name_len, rest @ ..] = input else {
            return Err(invalid());
        };
        let (name, rest) = rest
            .split_at_checked(usize::from(*name_len))
            .ok_or_else(invalid)?;
        let name = std::str::from_utf8(name).map_err(|_| invalid())?;
        if !valid_name(name) {
            return Err(invalid());
        }
        let (number, payload) = rest.split_first_chunk::<4>().ok_or_else(invalid)?;
        let number = i32::from_be_bytes(*number);
        match tag {
            1 if (1..=MAX_PARTITIONS).contains(&number) => {
                let id = Uuid::from_slice(payload).map_err(|_| invalid())?;
                Ok(Command::Create(Topic {
                    name: name.to_owned(),
                    id,
                    partitions: number,
                }))
            }
            2 if number >= 0 => Ok(Command::Append {
                name,
                partition: number,
                batches: payload,
            }),
            _ => Err(invalid()),
        }
    }
}
