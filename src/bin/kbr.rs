use std::{env, process::ExitCode};

use kafka_rust_core::branch::create_branch;

const HELP: &str = "\
Usage: kbr branch create NAME --from PARENT --topic TOPIC

Create a branch at the parent topic's current end offset.
Set KAFKA_POSTGRES_URL to the broker's PostgreSQL connection URL.";

struct CreateArgs<'a> {
    name: &'a str,
    parent: &'a str,
    topic: &'a str,
}

fn parse_create_args<'a>(args: &[&'a str]) -> Result<CreateArgs<'a>, String> {
    let mut args = args.iter().copied();
    let name = args
        .next()
        .filter(|value| !matches!(*value, "" | "--from" | "--topic"))
        .ok_or_else(|| "missing branch name after 'branch create'".to_owned())?;
    let mut parent = None;
    let mut topic = None;

    while let Some(flag) = args.next() {
        let destination = match flag {
            "--from" => &mut parent,
            "--topic" => &mut topic,
            _ => return Err(format!("unexpected argument '{flag}'")),
        };
        if destination.is_some() {
            return Err(format!("'{flag}' may only be supplied once"));
        }
        *destination = Some(
            args.next()
                .filter(|value| !matches!(*value, "" | "--from" | "--topic"))
                .ok_or_else(|| format!("'{flag}' requires a value"))?,
        );
    }

    Ok(CreateArgs {
        name,
        parent: parent.ok_or_else(|| "missing required option '--from PARENT'".to_owned())?,
        topic: topic.ok_or_else(|| "missing required option '--topic TOPIC'".to_owned())?,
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
    if matches!(
        args.as_slice(),
        [] | ["-h" | "--help"]
            | ["branch", "-h" | "--help"]
            | ["branch", "create", "-h" | "--help"]
    ) {
        println!("{HELP}");
        return ExitCode::SUCCESS;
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
    match create_branch(&url, args.name, args.parent, args.topic) {
        Ok(branch) => {
            println!(
                "Created branch '{}' from parent '{}' for topic '{}' at exclusive fork offset {}",
                args.name, args.parent, args.topic, branch.fork_offset
            );
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("kbr: could not create branch '{}': {error}", args.name);
            ExitCode::FAILURE
        }
    }
}
