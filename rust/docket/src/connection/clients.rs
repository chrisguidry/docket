//! The redis-rs clients for each kind of server, built with docket's
//! connection settings.

use std::time::Duration;

use redis::cluster::ClusterClient;
use redis::sentinel::{SentinelClient, SentinelClientBuilder, SentinelServerType};
use redis::{Client, ConnectionAddr, IntoConnectionInfo, RedisResult, TlsMode};

use super::url::SentinelUrl;
use super::{Checked, Settings};

/// A client for the cluster that `nodes` belong to.
pub(super) fn cluster_client(
    nodes: impl IntoIterator<Item = impl IntoConnectionInfo>,
    settings: &Settings,
    response_timeout: Option<Duration>,
    credentials: Option<&Checked>,
) -> RedisResult<ClusterClient> {
    let (min_wait, max_wait) = settings.retry_millis();
    let builder = ClusterClient::builder(nodes)
        .connection_timeout(settings.connection_timeout)
        .retries(settings.retries)
        .min_retry_wait(min_wait)
        .max_retry_wait(max_wait)
        .tcp_settings(settings.tcp());
    let builder = match response_timeout {
        Some(timeout) => builder.response_timeout(timeout),
        None => builder,
    };
    let builder = match credentials {
        Some(provider) => builder.set_credentials_provider(provider.clone()),
        None => builder,
    };
    builder.build()
}

/// A client for one server, with docket's TCP settings.
pub(super) fn client(url: &str, ca: Option<&str>, settings: &Settings) -> RedisResult<Client> {
    let info = url.into_connection_info()?.set_tcp_settings(settings.tcp());
    #[cfg(feature = "tls")]
    if let Some(path) = ca {
        use rustls::pki_types::{CertificateDer, pem::PemObject};
        let root_cert = std::fs::read(path).map_err(|error| {
            redis::RedisError::from((
                redis::ErrorKind::InvalidClientConfig,
                "cannot read ssl_ca_certs",
                error.to_string(),
            ))
        })?;
        let invalid = || {
            redis::RedisError::from((
                redis::ErrorKind::InvalidClientConfig,
                "ssl_ca_certs must contain a valid PEM certificate bundle",
            ))
        };
        // redis-rs accepts a file without certificates as an empty trust store.
        if CertificateDer::pem_slice_iter(&root_cert).next().is_none() {
            return Err(invalid());
        }
        return Client::build_with_tls(
            info,
            redis::TlsCertificates {
                root_cert: Some(root_cert),
                client_tls: None,
            },
        )
        .map_err(|_| invalid());
    }
    #[cfg(not(feature = "tls"))]
    let _ = ca;
    Client::open(info)
}

pub(super) fn sentinel_client(
    sentinel: SentinelUrl,
    settings: &Settings,
) -> RedisResult<SentinelClient> {
    let tls = sentinel.tls.then_some(TlsMode::Secure);
    let addresses = sentinel
        .sentinels
        .into_iter()
        .map(|(host, port)| match tls {
            Some(_) => ConnectionAddr::TcpTls {
                host,
                port,
                insecure: false,
                tls_params: None,
            },
            None => ConnectionAddr::Tcp(host, port),
        });
    // Neither step fails for the addresses and TLS settings built here.
    SentinelClientBuilder::new(addresses, sentinel.service, SentinelServerType::Master).and_then(
        |builder| {
            let mut builder = builder
                .set_client_to_redis_db(sentinel.db)
                .set_client_to_redis_tcp_settings(settings.tcp())
                .set_client_to_sentinel_tcp_settings(settings.tcp());
            if let Some(tls) = tls {
                builder = builder
                    .set_client_to_redis_tls_mode(tls)
                    .set_client_to_sentinel_tls_mode(tls);
            }
            if let Some(username) = sentinel.username {
                builder = builder.set_client_to_redis_username(username);
            }
            if let Some(password) = sentinel.password {
                builder = builder.set_client_to_redis_password(password);
            }
            if let Some(username) = sentinel.daemon_username {
                builder = builder.set_client_to_sentinel_username(username);
            }
            if let Some(password) = sentinel.daemon_password {
                builder = builder.set_client_to_sentinel_password(password);
            }
            builder.build()
        },
    )
}
