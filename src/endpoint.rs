use std::{io, net::IpAddr};
pub struct Node {
    pub id: i32,
    pub host: String,
    pub port: i32,
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

pub fn endpoint(address: &str) -> io::Result<(String, i32)> {
    let (host, port) = address
        .rsplit_once(':')
        .ok_or_else(|| invalid("address must include a port"))?;
    let host = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    let port: u16 = port
        .parse()
        .map_err(|_| invalid("invalid advertised port"))?;
    if port == 0
        || host.is_empty()
        || host.bytes().any(|b| b.is_ascii_whitespace())
        || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_unspecified())
    {
        return Err(invalid("supply a reachable advertised HOST:PORT"));
    }
    Ok((host.to_owned(), i32::from(port)))
}
