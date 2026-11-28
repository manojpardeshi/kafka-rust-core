#[path = "../admin.rs"]
mod admin;
use std::{env, process::ExitCode, time::SystemTime};

use chrono::DateTime;
use kafka_rust_core::{LICENSE_TEXT, branch::create_branch_partitions};

const HELP: &str = "\
Usage: kbr branch create NAME --from PARENT --topic TOPIC [--topic TOPIC ...] [--at RFC3339]
       kbr branch delete NAME
       kbr retention BRANCH --topic TOPIC --partition N --before OFFSET
       kbr maintain BRANCH --topic TOPIC [--retention-ms N] [--retention-bytes N] [--interval-seconds N] [--gc-min-age-seconds N]
       kbr gc [--min-age-seconds N]
       kbr admin serve 127.0.0.1:PORT
       kbr --license

Fork every partition of the selected topics at its current end, or at one timestamp with --at.
The timestamp requires a timezone, such as 2026-11-27T18:00:00Z.
Fractional seconds are rounded down to microsecond precision.
Use KAFKA_POSTGRES_URL for direct access, or KBR_ADMIN_ADDR and KBR_ADMIN_TOKEN for remote administration.";

struct CreateArgs<'a> {
    name: &'a str,
    parent: &'a str,
    topics: Vec<&'a str>,
    at: Option<SystemTime>,
}

fn parse_timestamp(value: &str) -> Result<SystemTime, String> {
    let invalid = || format!("invalid RFC3339 timestamp '{value}' for '--at'");
    if !value.is_ascii() || !matches!(value.as_bytes().get(10), Some(b'T' | b't')) {
        return Err(invalid());
    }
    let timestamp = DateTime::parse_from_rfc3339(value).map_err(|_| invalid())?;
    if timestamp.timestamp_subsec_nanos() >= 1_000_000_000 {
        return Err("'--at' does not support leap seconds".to_owned());
    }
    Ok(timestamp.into())
}

fn parse_create_args<'a>(args: &[&'a str]) -> Result<CreateArgs<'a>, String> {
    let mut args = args.iter().copied();
    let name = args
        .next()
        .filter(|value| !matches!(*value, "" | "--from" | "--topic"))
        .ok_or_else(|| "missing branch name after 'branch create'".to_owned())?;
    let mut parent = None;
    let mut topics = Vec::new();
    let mut at = None;

    while let Some(flag) = args.next() {
        let destination = match flag {
            "--from" => Some(&mut parent),
            "--topic" => None,
            "--at" => Some(&mut at),
            _ => return Err(format!("unexpected argument '{flag}'")),
        };
        if destination.as_ref().is_some_and(|value| value.is_some()) {
            return Err(format!("'{flag}' may only be supplied once"));
        }
        let value = args
            .next()
            .filter(|value| !matches!(*value, "" | "--from" | "--topic"))
            .ok_or_else(|| format!("'{flag}' requires a value"))?;
        if let Some(destination) = destination {
            *destination = Some(value);
        } else {
            topics.push(value);
        }
    }

    let parent = parent.ok_or_else(|| "missing required option '--from PARENT'".to_owned())?;
    if topics.is_empty() {
        return Err("missing required option '--topic TOPIC'".to_owned());
    }
    Ok(CreateArgs {
        name,
        parent,
        topics,
        at: at.map(parse_timestamp).transpose()?,
    })
}

fn main() -> ExitCode {
    let Ok(args) = env::args_os()
        .skip(1)
        .map(|arg| arg.into_string())
        .collect::<Result<Vec<_>, _>>()
    else {
        eprintln!("kbr: all arguments must be valid UTF-8\n\n{HELP}");
        return ExitCode::from(2);
    };
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    if let Some(status) = admin::dispatch(&args) {
        return status;
    }
    if args == ["--license"] {
        print!("{LICENSE_TEXT}");
        return ExitCode::SUCCESS;
    }
    if matches!(
        args.as_slice(),
        [] | ["-h" | "--help"]
            | ["branch", "-h" | "--help"]
            | ["branch", "create" | "delete", "-h" | "--help"]
            | ["maintain" | "gc" | "retention", "-h" | "--help"]
    ) {
        println!("{HELP}");
        return ExitCode::SUCCESS;
    }

    if matches!(
        args.as_slice(),
        ["branch", "delete", ..] | ["maintain" | "gc" | "retention", ..]
    ) {
        return maintenance(&args);
    }
    let parsed = match args.as_slice() {
        ["branch", "create", rest @ ..] => parse_create_args(rest),
        _ => Err("expected the 'branch create' command".to_owned()),
    };
    let args = match parsed {
        Ok(args) => args,
        Err(error) => {
            eprintln!("kbr: {error}\n\n{HELP}");
            return ExitCode::from(2);
        }
    };

    let url = match env::var("KAFKA_POSTGRES_URL") {
        Ok(url) if !url.trim().is_empty() => url,
        _ => {
            eprintln!("kbr: set KAFKA_POSTGRES_URL to the broker's PostgreSQL connection URL");
            return ExitCode::FAILURE;
        }
    };
    match create_branch_partitions(&url, args.name, args.parent, &args.topics, args.at) {
        Ok(partitions) => {
            if let [(topic, 0, offset)] = partitions.as_slice() {
                println!(
                    "Created branch '{}' from parent '{}' for topic '{}' at exclusive fork offset {}",
                    args.name, args.parent, topic, offset
                );
            } else {
                println!(
                    "Created branch '{}' from parent '{}'",
                    args.name, args.parent
                );
                let show_partitions = partitions.iter().any(|(_, partition, _)| *partition != 0);
                for (topic, partition, offset) in partitions {
                    if show_partitions {
                        println!(
                            "  '{topic}' partition {partition} at exclusive fork offset {offset}"
                        );
                    } else {
                        println!("  '{topic}' at exclusive fork offset {offset}");
                    }
                }
            }
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("kbr: could not create branch '{}': {error}", args.name);
            ExitCode::FAILURE
        }
    }
}

fn parse_policy<'a>(
    options: &[&'a str],
) -> Result<(&'a str, kafka_rust_core::lifecycle::RetentionPolicy), ()> {
    use std::collections::BTreeMap;
    let mut values = BTreeMap::new();
    for option in options.chunks(2) {
        let [name, value] = *option else {
            return Err(());
        };
        if !matches!(
            name,
            "--topic"
                | "--retention-ms"
                | "--retention-bytes"
                | "--interval-seconds"
                | "--gc-min-age-seconds"
        ) || values.insert(name, value).is_some()
        {
            return Err(());
        }
    }
    Ok((
        *values.get("--topic").ok_or(())?,
        kafka_rust_core::lifecycle::RetentionPolicy {
            age_ms: values
                .get("--retention-ms")
                .map(|v| v.parse())
                .transpose()
                .map_err(|_| ())?,
            bytes: values
                .get("--retention-bytes")
                .map(|v| v.parse())
                .transpose()
                .map_err(|_| ())?,
            interval_seconds: values
                .get("--interval-seconds")
                .unwrap_or(&"300")
                .parse()
                .map_err(|_| ())?,
            gc_grace_seconds: values
                .get("--gc-min-age-seconds")
                .unwrap_or(&"3600")
                .parse()
                .map_err(|_| ())?,
        },
    ))
}

fn maintenance(args: &[&str]) -> ExitCode {
    use kafka_rust_core::lifecycle::{collect_objects, delete_branch, retain_partition};
    let url = match env::var("KAFKA_POSTGRES_URL") {
        Ok(url) if !url.trim().is_empty() => url,
        _ => {
            eprintln!("kbr: set KAFKA_POSTGRES_URL");
            return ExitCode::FAILURE;
        }
    };
    let usage = || {
        eprintln!("{HELP}");
        ExitCode::from(2)
    };
    let result = match args {
        ["branch", "delete", name] => {
            delete_branch(&url, name).map(|()| format!("Deleted branch '{name}'"))
        }
        ["maintain", branch, options @ ..] => {
            let Ok((topic, policy)) = parse_policy(options) else {
                return usage();
            };
            policy.run(&url, branch, topic).map(|()| String::new())
        }
        ["gc"] => collect_objects(&url, 3600).map(|count| format!("Collected {count} objects")),
        ["gc", "--min-age-seconds", age] => {
            let Ok(age) = age.parse() else { return usage() };
            collect_objects(&url, age).map(|count| format!("Collected {count} objects"))
        }
        [
            "retention",
            branch,
            "--topic",
            topic,
            "--partition",
            index,
            "--before",
            before,
        ] => {
            let (Ok(index), Ok(before)) = (index.parse(), before.parse()) else {
                return usage();
            };
            retain_partition(&url, branch, topic, index, before).map(|start| {
                format!("Retained '{topic}' partition {index} on '{branch}' from offset {start}")
            })
        }
        _ => return usage(),
    };
    match result {
        Ok(message) => {
            println!("{message}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("kbr: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, UNIX_EPOCH};

    #[test]
    fn create_args_support_an_optional_cutoff_in_any_option_order() {
        let latest =
            parse_create_args(&["incident", "--from", "prod", "--topic", "orders"]).unwrap();
        assert_eq!(
            (latest.name, latest.parent, latest.topics, latest.at),
            ("incident", "prod", vec!["orders"], None)
        );

        let historical = parse_create_args(&[
            "incident",
            "--topic",
            "orders",
            "--at",
            "1970-01-01T05:30:00.000001Z",
            "--from",
            "prod",
        ])
        .unwrap();
        assert_eq!(
            historical.at,
            Some(UNIX_EPOCH + Duration::from_secs(19_800) + Duration::from_micros(1))
        );
    }

    #[test]
    fn create_args_collect_multiple_topics_in_argument_order() {
        let args = parse_create_args(&[
            "incident", "--topic", "orders", "--from", "prod", "--topic", "payments",
        ])
        .unwrap();
        assert_eq!(args.topics, ["orders", "payments"]);

        assert_eq!(
            parse_create_args(&["incident", "--from", "prod"])
                .err()
                .as_deref(),
            Some("missing required option '--topic TOPIC'")
        );
        assert_eq!(
            parse_create_args(&["incident", "--from", "prod", "--topic", "orders", "--topic"])
                .err()
                .as_deref(),
            Some("'--topic' requires a value")
        );
    }

    #[test]
    fn cutoff_applies_timezone_and_preserves_fractional_seconds() {
        assert_eq!(
            parse_timestamp("1970-01-01T05:30:00.123456900999+05:30").unwrap(),
            UNIX_EPOCH + Duration::from_nanos(123_456_900)
        );
        assert_eq!(
            parse_timestamp("1969-12-31t23:59:59.9999999z").unwrap(),
            UNIX_EPOCH - Duration::from_nanos(100)
        );
        assert_eq!(
            parse_timestamp("1969-12-31T19:00:00-05:00").unwrap(),
            UNIX_EPOCH
        );
    }

    #[test]
    fn cutoff_rejects_invalid_or_unrepresentable_timestamps() {
        for value in [
            "2026-11-27",
            "2026-11-27T18:00:00",
            "2026-11-27 18:00:00Z",
            "2026-11-27T18:00:00+0000",
            "2026-11-27T18:00:00−01:00",
            "2026-11-27T18:00:00+24:00",
            "2026-11-27T18:00:00.Z",
            "2026-11-27T18:00:00Z ",
            "2026-02-29T18:00:00Z",
            "2016-12-31T23:59:60Z",
        ] {
            assert!(parse_timestamp(value).is_err(), "{value}");
        }
    }

    #[test]
    fn create_args_reject_a_missing_or_repeated_cutoff() {
        let mut args = vec!["incident", "--from", "prod", "--topic", "orders", "--at"];
        assert_eq!(
            parse_create_args(&args).err().as_deref(),
            Some("'--at' requires a value")
        );
        args.extend(["2026-11-27T18:00:00Z", "--at", "2026-11-26T18:00:00Z"]);
        assert_eq!(
            parse_create_args(&args).err().as_deref(),
            Some("'--at' may only be supplied once")
        );
    }

    #[test]
    fn create_args_keep_at_valid_as_an_identifier() {
        let args = parse_create_args(&["--at", "--from", "prod", "--topic", "--at"]).unwrap();
        assert_eq!(
            (args.name, args.topics, args.at),
            ("--at", vec!["--at"], None)
        );
    }
}
