mod broker;
mod protocol;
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
    advertised: String,
    data_dir: PathBuf,
    segment_bytes: u64,
}

impl Settings {
    fn parse() -> io::Result<Option<Self>> {
        let mut listen = "127.0.0.1:9092".to_owned();
        let mut advertised = None;
        let mut data_dir = PathBuf::from("data");
        let mut segment_bytes = 128 * 1024 * 1024;
        let mut args = env::args().skip(1);
        while let Some(option) = args.next() {
            if option == "--help" || option == "-h" {
                println!(
                    "kafka-broker [--listen HOST:PORT] [--advertise HOST:PORT] [--data-dir PATH] [--segment-bytes N]"
                );
                return Ok(None);
            }
            let value = args.next().ok_or_else(|| invalid("missing option value"))?;
            match option.as_str() {
                "--listen" => listen = value,
                "--advertise" => advertised = Some(value),
                "--data-dir" => data_dir = value.into(),
                "--segment-bytes" => {
                    segment_bytes = value.parse().map_err(|_| invalid("invalid segment size"))?;
                    if segment_bytes == 0 {
                        return Err(invalid("segment size must be positive"));
                    }
                }
                _ => return Err(invalid(&format!("unknown option {option}"))),
            }
        }
        Ok(Some(Self {
            advertised: advertised.unwrap_or_else(|| listen.clone()),
            listen,
            data_dir,
            segment_bytes,
        }))
    }
}

fn main() -> io::Result<()> {
    let Some(settings) = Settings::parse()? else {
        return Ok(());
    };
    let (host, port) = settings
        .advertised
        .rsplit_once(':')
        .ok_or_else(|| invalid("advertised address must include a port"))?;
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let port: u16 = port
        .parse()
        .map_err(|_| invalid("invalid advertised port"))?;
    if host.is_empty()
        || port == 0
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_unspecified())
    {
        return Err(invalid("supply a reachable --advertise HOST:PORT"));
    }
    let listener = TcpListener::bind(&settings.listen)?;
    let broker = Arc::new(Broker::open(
        &settings.data_dir,
        settings.segment_bytes,
        host.to_owned(),
        i32::from(port),
    )?);
    eprintln!(
        "broker 1 listening on {}, advertising {}",
        listener.local_addr()?,
        settings.advertised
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
