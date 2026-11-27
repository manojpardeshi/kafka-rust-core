mod broker;
mod cluster;
mod diskless;
mod groups;
mod protocol;
mod raft;
mod replica;
mod storage;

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
    cluster_config: Option<PathBuf>,
    diskless: bool,
    branch: String,
    data_dir: PathBuf,
    segment_bytes: u64,
}

impl Settings {
    fn parse() -> io::Result<Option<Self>> {
        let mut listen = "127.0.0.1:9092".to_owned();
        let mut advertised = None;
        let mut cluster_config = None;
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
                    "kafka-broker [--listen HOST:PORT] [--diskless [--branch NAME] | --cluster-config FILE] [--advertise HOST:PORT] [--data-dir PATH] [--segment-bytes N]\n       kafka-broker --license"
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
                "--advertise" => advertised = Some(value),
                "--branch" => branch = Some(value),
                "--cluster-config" => cluster_config = Some(value.into()),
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
        if diskless && (cluster_config.is_some() || data_dir.is_some() || segment_bytes.is_some()) {
            return Err(invalid(
                "--diskless uses PostgreSQL and Blob storage; omit cluster and local storage options",
            ));
        }
        if branch.is_some() && !diskless {
            return Err(invalid("--branch requires --diskless"));
        }
        Ok(Some(Self {
            diskless,
            branch: branch.unwrap_or_else(|| kafka_rust_core::branch::ROOT.to_owned()),
            advertised,
            cluster_config,
            listen,
            data_dir: data_dir.unwrap_or_else(|| PathBuf::from("data")),
            segment_bytes: segment_bytes.unwrap_or(128 * 1024 * 1024),
        }))
    }
}

fn main() -> io::Result<()> {
    let Some(settings) = Settings::parse()? else {
        return Ok(());
    };
    let listener = TcpListener::bind(&settings.listen)?;
    let (node_id, advertised, broker) = if let Some(path) = &settings.cluster_config {
        if settings.advertised.is_some() {
            return Err(invalid(
                "configure advertised endpoints in the cluster file",
            ));
        }
        let config = cluster::ClusterConfig::read(path)?;
        let node_id = config.node_id;
        let advertised = config.own_advertisement().to_owned();
        (
            node_id,
            advertised,
            Broker::open_cluster(&settings.data_dir, settings.segment_bytes, config)?,
        )
    } else {
        let advertised = settings.advertised.unwrap_or(settings.listen);
        let (host, port) = cluster::endpoint(&advertised)?;
        (
            1,
            advertised,
            if settings.diskless {
                Broker::open_diskless(host, port, &settings.branch)?
            } else {
                Broker::open(&settings.data_dir, settings.segment_bytes, host, port)?
            },
        )
    };
    let broker = Arc::new(broker);
    eprintln!(
        "broker {node_id} listening on {}, advertising {advertised}",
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
