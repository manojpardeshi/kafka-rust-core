//! Exercise the Azure HTTP client with delayed responses on loopback.
use super::Blob;
use std::io::{self, BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

fn next_get(listener: &TcpListener) -> io::Result<(usize, TcpStream)> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut socket = loop {
        match listener.accept() {
            Ok((socket, _)) => break socket,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock && Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(2));
            }
            Err(e) => return Err(e),
        }
    };
    socket.set_read_timeout(Some(Duration::from_secs(5)))?;
    let mut request = BufReader::new(&mut socket).lines();
    let line = request.next().unwrap()?;
    let path = line
        .strip_prefix("GET ")
        .unwrap()
        .split(' ')
        .next()
        .unwrap();
    let id = path.rsplit('/').next().unwrap().parse::<usize>().unwrap();
    for header in request {
        if header?.is_empty() {
            break;
        }
    }
    Ok((id, socket))
}

#[test]
fn cold_gets_overlap_within_limit_and_return_in_order_then_hit_cache() -> io::Result<()> {
    for concurrency in [1, 2] {
        let server = TcpListener::bind("127.0.0.1:0")?;
        server.set_nonblocking(true)?;
        let endpoint = format!("http://{}/devstoreaccount1", server.local_addr()?);
        let blob = Blob::open_with(|key| {
            Ok(match key {
                "KAFKA_BLOB_READ_CONCURRENCY" => Some(concurrency.to_string()),
                "KAFKA_AZURE_USE_EMULATOR" => Some("true".into()),
                "KAFKA_AZURE_CONTAINER" => Some("test-ranges".into()),
                "KAFKA_AZURE_ENDPOINT" => Some(endpoint.clone()),
                _ => None,
            })
        })?;
        let keys: Vec<_> = (0..4).map(|id| id.to_string()).collect();
        let read = || {
            let mut observed = Vec::new();
            blob.visit_ranges(
                keys.iter()
                    .enumerate()
                    .map(|(id, key)| (key.as_str(), 0..1, id)),
                |id, bytes| {
                    observed.push((id, bytes.to_vec()));
                    Ok(())
                },
            )?;
            assert_eq!(
                observed,
                (0..4).map(|id| (id, vec![id as u8])).collect::<Vec<_>>()
            );
            Ok::<_, io::Error>(())
        };
        thread::scope(|scope| {
            let reader = scope.spawn(read);
            for first in (0..4).step_by(concurrency) {
                // Hold every request in this window. Serial reads cannot pass
                // the size-two case, and an unbounded reader opens extra sockets.
                let mut pending = (0..concurrency)
                    .map(|_| next_get(&server))
                    .collect::<io::Result<Vec<_>>>()?;
                pending.sort_by_key(|(id, _)| *id);
                assert_eq!(pending[0].0, first);
                thread::sleep(Duration::from_millis(25));
                assert_eq!(
                    server.accept().unwrap_err().kind(),
                    io::ErrorKind::WouldBlock
                );
                for (id, mut socket) in pending.into_iter().rev() {
                    write!(
                        socket,
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-0/1\r\nContent-Length: 1\r\nETag: \"range\"\r\nLast-Modified: Tue, 15 Nov 1994 08:12:31 GMT\r\nConnection: close\r\n\r\n"
                    )?;
                    socket.write_all(&[id as u8])?;
                }
            }
            reader.join().unwrap()
        })?;
        drop(server);
        read()?; // the second read must work with no Blob service available
        let mut delivered = Vec::new();
        let error = blob
            .visit_ranges(
                ["0", "/invalid", "2"]
                    .into_iter()
                    .map(|key| (key, 0..1, key)),
                |key, _| {
                    delivered.push(key);
                    Ok(())
                },
            )
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(delivered, ["0"]);
    }
    Ok(())
}
