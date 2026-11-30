//! Listener configuration shared by all Kafka endpoints in this process.
use crate::{Broker, invalid, protocol};
use base64::{Engine, engine::general_purpose::STANDARD};
use rsasl::callback::{Context, Request, SessionCallback, SessionData};
use rsasl::mechanisms::scram::properties::ScramStoredPassword;
use rsasl::prelude::{SASLConfig, SessionError, Validation};
use rsasl::property::{AuthId, AuthzId};
use rsasl::validate::{Validate, ValidationError};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use rustls::{ServerConfig, ServerConnection, StreamOwned};
use serde::Deserialize;
use std::{collections::HashMap, env, fs::File, io, net::TcpStream, sync::Arc, time::Duration};

pub(crate) struct Security {
    tls: Arc<ServerConfig>,
    sasl: Arc<SASLConfig>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    username: String,
    iterations: u32,
    salt: String,
    stored_key: String,
    server_key: String,
}

struct Verifier {
    iterations: u32,
    salt: Vec<u8>,
    stored_key: [u8; 32],
    server_key: [u8; 32],
}

struct Users(HashMap<String, Verifier>);

impl Users {
    fn load(file: File) -> io::Result<Self> {
        let entries: Vec<Entry> =
            serde_json::from_reader(file).map_err(|_| invalid("invalid SCRAM credential file"))?;
        let mut users = HashMap::new();
        for entry in entries {
            let decode = |s| {
                STANDARD
                    .decode(s)
                    .map_err(|_| invalid("invalid base64 verifier"))
            };
            let key = |s| {
                decode(s)?
                    .try_into()
                    .map_err(|_| invalid("invalid SCRAM key length"))
            };
            let salt = decode(&entry.salt)?;
            if !(4096..=1_000_000).contains(&entry.iterations)
                || salt.len() < 16
                || entry.username.is_empty()
            {
                return Err(invalid("invalid SCRAM username, salt or iteration count"));
            }
            let verifier = Verifier {
                iterations: entry.iterations,
                salt,
                stored_key: key(&entry.stored_key)?,
                server_key: key(&entry.server_key)?,
            };
            if users.insert(entry.username, verifier).is_some() {
                return Err(invalid("duplicate SCRAM username"));
            }
        }
        if users.is_empty() {
            return Err(invalid("empty SCRAM credential file"));
        }
        Ok(Self(users))
    }
}

pub(crate) struct Authenticated;
impl Validation for Authenticated {
    type Value = bool;
}

impl SessionCallback for Users {
    fn callback(
        &self,
        _: &SessionData,
        context: &Context,
        request: &mut Request,
    ) -> Result<(), SessionError> {
        if let Some(user) = context
            .get_ref::<AuthId>()
            .and_then(|name| self.0.get(name))
        {
            request.satisfy::<ScramStoredPassword>(&ScramStoredPassword::new(
                user.iterations,
                &user.salt,
                &user.stored_key,
                &user.server_key,
            ))?;
        }
        Ok(())
    }

    fn validate(
        &self,
        _: &SessionData,
        context: &Context,
        result: &mut Validate<'_>,
    ) -> Result<(), ValidationError> {
        let id = context.get_ref::<AuthId>();
        let allowed = id.is_some_and(|name| self.0.contains_key(name))
            && context
                .get_ref::<AuthzId>()
                .is_none_or(|name| Some(name) == id);
        result.finalize::<Authenticated>(allowed);
        Ok(())
    }
}

impl Security {
    pub(crate) fn from_env() -> io::Result<Option<Self>> {
        let files = [
            "KBR_TLS_CERT_FILE",
            "KBR_TLS_KEY_FILE",
            "KBR_SCRAM_CREDENTIALS_FILE",
        ]
        .map(env::var_os);
        if files.iter().all(Option::is_none) {
            return Ok(None);
        }
        let [Some(cert), Some(key), Some(users)] = files else {
            return Err(invalid(
                "set KBR_TLS_CERT_FILE, KBR_TLS_KEY_FILE and KBR_SCRAM_CREDENTIALS_FILE together",
            ));
        };
        let chain = CertificateDer::pem_file_iter(cert)
            .map_err(|_| invalid("cannot open TLS certificate chain"))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| invalid("invalid TLS certificate chain"))?;
        let key = PrivateKeyDer::from_pem_file(key)
            .map_err(|_| invalid("cannot load TLS private key"))?;
        let tls =
            ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .map_err(|_| invalid("could not configure TLS versions"))?
                .with_no_client_auth()
                .with_single_cert(chain, key)
                .map_err(|_| invalid("invalid TLS certificate or key"))?;
        let sasl = SASLConfig::builder()
            .with_defaults()
            .with_callback(Users::load(File::open(users)?)?)
            .map_err(|_| invalid("could not configure SCRAM"))?;
        Ok(Some(Self {
            tls: Arc::new(tls),
            sasl,
        }))
    }

    pub(crate) fn serve(&self, socket: TcpStream, broker: &Broker) -> io::Result<()> {
        socket.set_read_timeout(Some(Duration::from_secs(15)))?;
        let conn = ServerConnection::new(self.tls.clone()).map_err(io::Error::other)?;
        let mut stream = StreamOwned::new(conn, socket);
        protocol::sasl::authenticate(&mut stream, broker, &self.sasl)?;
        stream
            .sock
            .set_read_timeout(Some(Duration::from_secs(300)))?;
        protocol::serve(stream, broker, true)
    }
}
