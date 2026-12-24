#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::future::pending;
use std::time::{Duration, Instant};

use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresOptions, PostgresStorage, PostgresTls, TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use futures::future::join_all;
use testcontainers_modules::postgres::Postgres;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch::{Sender, channel};
use tokio::task::yield_now;

struct ProxyDsn(u16);

impl SecretHandleResolver for ProxyDsn {
    fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
        Ok(format!("postgres://postgres:postgres@127.0.0.1:{}/postgres", self.0).into_bytes())
    }
}

/// Forwards connections to PostgreSQL. After a change of the sender, the connections that exist stay
/// open and answer nothing, like those to an address that left the network. New ones work.
async fn proxy(target: String) -> (u16, Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("address").port();
    let (silence, _) = channel(());
    let silenced = silence.clone();
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            let mut silenced = silenced.subscribe();
            let target = target.clone();
            tokio::spawn(async move {
                let Ok(mut server) = TcpStream::connect(target).await else {
                    return;
                };
                let answered = tokio::select! {
                    _ = copy_bidirectional(&mut client, &mut server) => true,
                    _ = silenced.changed() => false,
                };
                if !answered {
                    pending::<()>().await;
                }
            });
        }
    });
    (port, silence)
}

#[tokio::test]
async fn silent_connections_do_not_block_the_pool() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL dead connections: set FLEKTOR_TEST_SERVICES=1 to run services");
        return;
    }

    // Arrange
    let container = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let (proxy_port, silence) = proxy(format!("{host}:{port}")).await;
    let options = PostgresOptions::new("postgres/proxy")
        .with_modules(PostgresBase::Minimal.modules())
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS configuration");
    let storage = PostgresStorage::connect(options, &ProxyDsn(proxy_port))
        .await
        .expect("connect");
    let pool = storage.pool();
    let opened = join_all((0..4).map(|_| pool.acquire())).await;
    assert!(opened.iter().all(Result::is_ok));
    drop(opened);
    while pool.num_idle() < 4 {
        yield_now().await;
    }

    // Act
    silence.send(()).expect("silence the open connections");
    let started = Instant::now();
    let answer: Result<i32, _> = sqlx::query_scalar("SELECT 1").fetch_one(pool).await;

    // Assert
    assert_eq!(answer.expect("a new connection answers"), 1);
    assert!(started.elapsed() < Duration::from_secs(10));
}
