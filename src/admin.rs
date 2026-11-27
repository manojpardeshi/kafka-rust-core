//! Authenticated management RPC on loopback (locally or via an SSH tunnel).
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::{Read, Write};
use std::{
    env, io,
    net::{SocketAddr, TcpListener, TcpStream},
    process::{Command, ExitCode},
    time::Duration,
};
use subtle::ConstantTimeEq;

#[derive(Serialize, Deserialize)]
struct Request {
    token: String,
    args: Vec<String>,
}
#[derive(Serialize, Deserialize)]
struct Reply {
    success: bool,
    message: String,
}
fn error(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg)
}
fn address(s: &str) -> io::Result<SocketAddr> {
    let addr: SocketAddr = s
        .parse()
        .map_err(|_| error("expected a loopback IP and port"))?;
    if !addr.ip().is_loopback() || addr.port() == 0 {
        return Err(error(
            "admin endpoint must be a loopback IP and nonzero port",
        ));
    }
    Ok(addr)
}
fn token() -> io::Result<String> {
    env::var("KBR_ADMIN_TOKEN")
        .ok()
        .filter(|v| (32..=1024).contains(&v.len()))
        .ok_or_else(|| error("set KBR_ADMIN_TOKEN to a secret of 32–1024 bytes"))
}
fn read_frame<T: serde::de::DeserializeOwned>(s: &mut TcpStream, max: usize) -> io::Result<T> {
    let mut len = [0u8; 4];
    s.read_exact(&mut len)?;
    let len = u32::from_be_bytes(len) as usize;
    if len > max {
        return Err(error("admin frame too large"));
    }
    let mut bytes = vec![0; len];
    s.read_exact(&mut bytes)?;
    serde_json::from_slice(&bytes).map_err(io::Error::other)
}
fn write_frame<T: Serialize>(s: &mut TcpStream, value: &T, max: usize) -> io::Result<()> {
    let bytes = serde_json::to_vec(value)?;
    if bytes.len() > max {
        return Err(error("admin frame too large"));
    }
    s.write_all(&(bytes.len() as u32).to_be_bytes())?;
    s.write_all(&bytes)
}
fn permitted(args: &[&str]) -> bool {
    matches!(
        args,
        ["branch", "create" | "delete", ..] | ["gc" | "retention", ..]
    )
}
fn handle(mut s: TcpStream, expected: &[u8]) -> io::Result<()> {
    s.set_read_timeout(Some(Duration::from_secs(5)))?;
    s.set_write_timeout(Some(Duration::from_secs(15)))?;
    let req: Request = read_frame(&mut s, 65536)?;
    let digest = Sha256::digest(req.token.as_bytes());
    let args: Vec<_> = req.args.iter().map(String::as_str).collect();
    let reply = if !bool::from(expected.ct_eq(digest.as_slice())) {
        Reply {
            success: false,
            message: "admin authentication failed".into(),
        }
    } else if !permitted(&args) {
        Reply {
            success: false,
            message: "unknown admin operation".into(),
        }
    } else {
        // Execute only this installed binary and its ordinary command parser.
        let result = Command::new(env::current_exe()?)
            .args(req.args)
            .env_remove("KBR_ADMIN_ADDR")
            .env_remove("KBR_ADMIN_TOKEN")
            .output()?;
        let success = result.status.success();
        Reply {
            success,
            message: String::from_utf8_lossy(if success {
                &result.stdout
            } else {
                &result.stderr
            })
            .into_owned(),
        }
    };
    write_frame(&mut s, &reply, 16 * 1024 * 1024)
}
fn serve(addr: &str) -> io::Result<()> {
    let secret = Sha256::digest(token()?.as_bytes());
    let listener = TcpListener::bind(address(addr)?)?;
    eprintln!("admin listening on {}", listener.local_addr()?);
    // Serialize administrative operations. Broker data-plane requests run independently.
    for incoming in listener.incoming() {
        match incoming {
            Ok(stream) => {
                if let Err(e) = handle(stream, &secret) {
                    eprintln!("admin connection: {}", e.kind());
                }
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
fn call(addr: &str, args: &[&str]) -> io::Result<()> {
    let mut s = TcpStream::connect_timeout(&address(addr)?, Duration::from_secs(5))?;
    s.set_read_timeout(Some(Duration::from_secs(300)))?;
    s.set_write_timeout(Some(Duration::from_secs(5)))?;
    write_frame(
        &mut s,
        &Request {
            token: token()?,
            args: args.iter().map(|s| s.to_string()).collect(),
        },
        65536,
    )?;
    let reply: Reply = read_frame(&mut s, 16 * 1024 * 1024)?;
    if !reply.success {
        return Err(io::Error::other(reply.message.trim_end().to_owned()));
    }
    print!("{}", reply.message);
    Ok(())
}
pub fn dispatch(args: &[&str]) -> Option<ExitCode> {
    let result = match args {
        ["admin", "serve", addr] => serve(addr),
        ["admin", ..] => Err(error("usage: kbr admin serve 127.0.0.1:PORT")),
        _ if permitted(args) => {
            let addr = env::var_os("KBR_ADMIN_ADDR")?;
            addr.into_string()
                .map_err(|_| error("invalid KBR_ADMIN_ADDR"))
                .and_then(|addr| call(&addr, args))
        }
        _ => return None,
    };
    Some(match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("kbr: {e}");
            ExitCode::FAILURE
        }
    })
}
