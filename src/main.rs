mod broker;
mod diskless;
mod endpoint;
mod groups;
mod metrics_http;
mod mirror;
mod protocol;
mod storage;
mod wake;

use broker::{Broker, Topic};
use std::env;
use std::io;
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

struct Settings {
    listen: String,
    advertised: Option<String>,
    metrics_listen: Option<String>,
    listeners: Vec<String>,
    diskless: bool,
    branch: String,
    data_dir: PathBuf,
    segment_bytes: u64,
}

impl Settings {
    fn parse() -> io::Result<Option<Self>> {
        let mut listen = "127.0.0.1:9092".to_owned();
        let mut advertised = None;
        let mut metrics_listen = None;
        let mut listeners = Vec::new();
        let mut diskless = false;
        let mut branch = None;
        let mut data_dir = None;
        let mut segment_bytes = None;
        let mut args = env::args().skip(1);
        while let Some(option) = args.next() {
            if option == "--license" {
                print!("{}", kafka_rust_core::LICENSE_TEXT);
                return Ok(None);
            }
            if option == "--help" || option == "-h" {
                println!(
                    "kafka-broker [--listen HOST:PORT] [--metrics-listen HOST:PORT] [--diskless [--branch NAME] [--branch-listener NAME,BIND,ADVERTISE]...] [--advertise HOST:PORT] [--data-dir PATH] [--segment-bytes N]\n       {}\n       kafka-broker --license",
                    mirror::USAGE
                );
                return Ok(None);
            }
            if option == "--diskless" {
                diskless = true;
                continue;
            }
            let value = args.next().ok_or_else(|| invalid("missing option value"))?;
            match option.as_str() {
                "--listen" => listen = value,
                "--metrics-listen" => metrics_listen = Some(value),
                "--advertise" => advertised = Some(value),
                "--branch" => branch = Some(value),
                "--branch-listener" => listeners.push(value),
                "--data-dir" => data_dir = Some(value.into()),
                "--segment-bytes" => {
                    segment_bytes =
                        Some(value.parse().map_err(|_| invalid("invalid segment size"))?);
                    if segment_bytes == Some(0) {
                        return Err(invalid("segment size must be positive"));
                    }
                }
                _ => return Err(invalid(&format!("unknown option {option}"))),
            }
        }
        if diskless && (data_dir.is_some() || segment_bytes.is_some()) {
            return Err(invalid(
                "--diskless uses PostgreSQL and Blob storage; omit local storage options",
            ));
        }
        if (branch.is_some() || !listeners.is_empty()) && !diskless {
            return Err(invalid("--branch requires --diskless"));
        }
        Ok(Some(Self {
            diskless,
            branch: branch.unwrap_or_else(|| kafka_rust_core::branch::ROOT.to_owned()),
            advertised,
            metrics_listen,
            listeners,
            listen,
            data_dir: data_dir.unwrap_or_else(|| PathBuf::from("data")),
            segment_bytes: segment_bytes.unwrap_or(128 * 1024 * 1024),
        }))
    }
}

fn main() -> io::Result<()> {
    let mut args = env::args().skip(1);
    if args.next().as_deref() == Some("mirror") {
        return mirror::run(args);
    }
    let Some(settings) = Settings::parse()? else {
        return Ok(());
    };
    let advertised = settings
        .advertised
        .unwrap_or_else(|| settings.listen.clone());
    let mut endpoints = vec![(settings.branch, settings.listen, advertised)];
    for spec in settings.listeners {
        let mut fields = spec.split(',');
        let (Some(branch), Some(bind), Some(advertise), None) =
            (fields.next(), fields.next(), fields.next(), fields.next())
        else {
            return Err(invalid("expected --branch-listener NAME,BIND,ADVERTISE"));
        };
        endpoints.push((branch.to_owned(), bind.to_owned(), advertise.to_owned()));
    }
    let mut listeners = Vec::new();
    for (branch, bind, advertised) in endpoints {
        let listener = TcpListener::bind(&bind)?;
        let (host, port) = endpoint::endpoint(&advertised)?;
        let broker = if settings.diskless {
            Broker::open_diskless(host, port, &branch)?
        } else {
            Broker::open(&settings.data_dir, settings.segment_bytes, host, port)?
        };
        listeners.push((listener, advertised, Arc::new(broker)));
    }
    // Bind and validate the entire configuration before serving any branch.
    let primary = listeners.remove(0);
    if let Some(address) = settings.metrics_listen {
        metrics_http::start(&address, primary.2.clone())?;
    }
    for (listener, advertise, broker) in listeners {
        thread::Builder::new().spawn(move || {
            if let Err(e) = serve_listener(listener, advertise, broker) {
                eprintln!("listener stopped: {e}");
                std::process::exit(1);
            }
        })?;
    }
    serve_listener(primary.0, primary.1, primary.2)
}

fn serve_listener(
    listener: TcpListener,
    advertised: String,
    broker: Arc<Broker>,
) -> io::Result<()> {
    eprintln!(
        "broker 1 listening on {}, advertising {advertised}",
        listener.local_addr()?
    );
    let active = Arc::new(AtomicUsize::new(0));
    for incoming in listener.incoming() {
        let stream = match incoming {
            Ok(s) => s,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        if active.load(Ordering::Relaxed) >= 128 {
            continue;
        }
        stream.set_read_timeout(Some(Duration::from_secs(300)))?;
        stream.set_write_timeout(Some(Duration::from_secs(60)))?;
        let broker = Arc::clone(&broker);
        let counter = Arc::clone(&active);
        counter.fetch_add(1, Ordering::Relaxed);
        if let Err(error) = thread::Builder::new().spawn(move || {
            struct Connection(Arc<AtomicUsize>);
            impl Drop for Connection {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, Ordering::Relaxed);
                }
            }
            let _connection = Connection(counter);
            if let Err(e) = protocol::serve(stream, &broker) {
                eprintln!("connection closed: {e}");
            }
        }) {
            active.fetch_sub(1, Ordering::Relaxed);
            eprintln!("could not start connection: {error}");
        }
    }
    Ok(())
}
