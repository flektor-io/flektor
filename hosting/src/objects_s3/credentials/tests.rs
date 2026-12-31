use std::fs::write;

use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use url::Url;

use super::{S3CredentialProvider, S3WorkloadIdentityCredentials};

/// Answers each request with the next body and returns the requests that arrived.
async fn credential_endpoint(bodies: Vec<String>) -> (Url, JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let url = Url::parse(&format!(
        "http://{}/credentials",
        listener.local_addr().expect("address")
    ))
    .expect("url");
    let server = tokio::spawn(async move {
        let mut requests = Vec::new();
        for body in bodies {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let mut buffer = vec![0; 4096];
            let length = socket.read(&mut buffer).await.expect("read");
            requests.push(String::from_utf8_lossy(&buffer[..length]).into_owned());
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.expect("write");
        }
        requests
    });
    (url, server)
}

fn container_body(key: &str, expiration: &str) -> String {
    format!(
        r#"{{"AccessKeyId":"{key}","SecretAccessKey":"secret","Token":"session","Expiration":"{expiration}"}}"#
    )
}

#[tokio::test]
async fn an_expiring_credential_is_renewed_and_a_valid_one_is_reused() {
    // Arrange: the first credential is already inside the renewal window.
    let (url, server) = credential_endpoint(vec![
        container_body("first", "2000-01-01T00:00:00Z"),
        container_body("second", "2999-01-01T00:00:00Z"),
    ])
    .await;
    let directory = tempdir().expect("directory");
    let token = directory.path().join("token");
    write(&token, "agent-token\n").expect("token");
    let provider = S3WorkloadIdentityCredentials::container(url, Some(token)).expect("provider");

    // Act
    let first = provider.credentials().await.expect("first");
    let second = provider.credentials().await.expect("second");
    let third = provider.credentials().await.expect("third");

    // Assert
    assert_eq!(first.access_key.as_str(), "first");
    assert_eq!(second.access_key.as_str(), "second");
    assert_eq!(third.access_key.as_str(), "second");
    let requests = server.await.expect("server");
    assert_eq!(requests.len(), 2);
    assert!(requests[0].contains("authorization: agent-token"));
}

#[tokio::test]
async fn web_identity_reads_the_token_file_and_the_sts_response() {
    // Arrange
    let body = "<AssumeRoleWithWebIdentityResponse><Credentials>\
        <AccessKeyId>key</AccessKeyId><SecretAccessKey>secret</SecretAccessKey>\
        <SessionToken>session</SessionToken><Expiration>2999-01-01T00:00:00Z</Expiration>\
        </Credentials></AssumeRoleWithWebIdentityResponse>";
    let (url, server) = credential_endpoint(vec![body.to_owned()]).await;
    let directory = tempdir().expect("directory");
    let token = directory.path().join("token");
    write(&token, "web-identity-token").expect("token");
    let provider = S3WorkloadIdentityCredentials::web_identity(
        url,
        "arn:aws:iam::123456789012:role/flektor",
        "flektor",
        token,
    )
    .expect("provider");

    // Act
    let credentials = provider.credentials().await.expect("credentials");

    // Assert
    assert_eq!(credentials.access_key.as_str(), "key");
    assert_eq!(
        credentials
            .session_token
            .as_ref()
            .map(|token| token.as_str()),
        Some("session")
    );
    let requests = server.await.expect("server");
    assert!(requests[0].contains("Action=AssumeRoleWithWebIdentity"));
    assert!(requests[0].contains("WebIdentityToken=web-identity-token"));
}

#[test]
fn a_remote_credential_endpoint_without_tls_is_rejected() {
    let remote = Url::parse("http://sts.example.com/").expect("url");
    let agent = Url::parse("http://169.254.170.23/v1/credentials").expect("url");

    assert!(S3WorkloadIdentityCredentials::container(remote, None).is_err());
    assert!(S3WorkloadIdentityCredentials::container(agent.clone(), None).is_ok());
    assert!(S3WorkloadIdentityCredentials::web_identity(agent, "role", "name", "token").is_err());
}
