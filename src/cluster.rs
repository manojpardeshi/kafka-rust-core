use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File};
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::path::Path;

pub struct Node {
    pub id: i32,
    pub host: String,
    pub port: i32,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Member {
    id: i32,
    peer: SocketAddr,
    advertise: String,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ClusterConfig {
    pub cluster_id: String,
    pub node_id: i32,
    pub min_insync_replicas: usize,
    nodes: Vec<Member>,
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

impl ClusterConfig {
    pub fn read(path: &Path) -> io::Result<Self> {
        let mut cfg: Self = serde_json::from_reader(File::open(path)?)?;
        cfg.nodes.sort_by_key(|n| n.id);
        let ids: HashSet<_> = cfg.nodes.iter().map(|n| n.id).collect();
        let peers: HashSet<_> = cfg.nodes.iter().map(|n| n.peer).collect();
        let endpoints: HashSet<_> = cfg
            .nodes
            .iter()
            .map(|n| endpoint(&n.advertise))
            .collect::<io::Result<_>>()?;
        if cfg.cluster_id.is_empty()
            || cfg.cluster_id.len() > 128
            || cfg.nodes.len() != 3
            || ids.len() != 3
            || peers.len() != 3
            || endpoints.len() != 3
            || !ids.contains(&cfg.node_id)
            || !(2..=3).contains(&cfg.min_insync_replicas)
            || cfg
                .nodes
                .iter()
                .any(|n| n.id < 0 || n.peer.port() == 0 || n.peer.ip().is_unspecified())
        {
            return Err(invalid(
                "cluster requires an ID, three distinct fixed voters and endpoints, a member node_id, and min_insync_replicas 2 or 3",
            ));
        }
        Ok(cfg)
    }

    pub fn consensus_key(&self) -> io::Result<String> {
        // All voters must agree on the durability contract and all advertised identities.
        Ok(serde_json::to_string(&(
            &self.cluster_id,
            self.min_insync_replicas,
            &self.nodes,
        ))?)
    }

    pub fn peers(&self) -> BTreeMap<i32, SocketAddr> {
        self.nodes.iter().map(|n| (n.id, n.peer)).collect()
    }

    pub fn advertised_nodes(&self) -> io::Result<Vec<Node>> {
        self.nodes
            .iter()
            .map(|n| {
                let (host, port) = endpoint(&n.advertise)?;
                Ok(Node {
                    id: n.id,
                    host,
                    port,
                })
            })
            .collect()
    }

    pub fn own_advertisement(&self) -> &str {
        &self
            .nodes
            .iter()
            .find(|n| n.id == self.node_id)
            .expect("validated member")
            .advertise
    }

    pub fn bind_directory(&self, dir: &Path) -> io::Result<()> {
        let path = dir.join("cluster.json");
        match File::open(&path) {
            Ok(file) => {
                let previous: Self = serde_json::from_reader(file)?;
                if &previous != self {
                    return Err(invalid(
                        "the persisted cluster configuration differs from this configuration",
                    ));
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                for entry in fs::read_dir(dir)? {
                    let name = entry?.file_name();
                    if name != "broker.lock" && name != "cluster.tmp" {
                        return Err(invalid(
                            "a new cluster member requires an empty data directory",
                        ));
                    }
                }
                let tmp = dir.join("cluster.tmp");
                let mut f = File::create(&tmp)?;
                serde_json::to_writer_pretty(&mut f, self)?;
                f.sync_all()?;
                fs::rename(tmp, path)?;
                File::open(dir)?.sync_all()?;
            }
            Err(e) => return Err(e),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn directory_pins_sorted_voters_node_and_replication_policy() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("config");
        let dir = root.path().join("data");
        fs::create_dir(&dir).unwrap();
        let nodes: Vec<_> = (1..=3)
            .rev()
            .map(|id| {
                json!({"id":id, "peer":format!("127.0.0.1:{}", 9300+id),
            "advertise":format!("localhost:{}", 9200+id)})
            })
            .collect();
        let mut value =
            json!({"cluster_id":"sample","node_id":1,"min_insync_replicas":2,"nodes":nodes});
        let read = |v: &serde_json::Value| {
            fs::write(&path, serde_json::to_vec(v).unwrap()).unwrap();
            ClusterConfig::read(&path)
        };
        let original = read(&value).unwrap();
        original.bind_directory(&dir).unwrap();
        value["nodes"].as_array_mut().unwrap().reverse();
        read(&value).unwrap().bind_directory(&dir).unwrap();
        value["node_id"] = json!(2);
        let second = read(&value).unwrap();
        assert_eq!(
            original.consensus_key().unwrap(),
            second.consensus_key().unwrap()
        );
        assert!(second.bind_directory(&dir).is_err());
        value["min_insync_replicas"] = json!(3);
        assert_ne!(
            original.consensus_key().unwrap(),
            read(&value).unwrap().consensus_key().unwrap()
        );
        value["nodes"][0]["peer"] = value["nodes"][1]["peer"].clone();
        assert!(read(&value).is_err());
    }
}
