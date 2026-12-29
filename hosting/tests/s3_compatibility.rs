#![expect(
    clippy::expect_used,
    reason = "Integration fixtures use expect messages to identify setup and operation failures."
)]

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use chrono::{Duration as ChronoDuration, Utc};
use flektor_contracts::domain::context::NodeContext;
use flektor_host::objects_s3::{S3Client, S3CredentialHandles, S3Options};
use flektor_hosting_testkit::{
    FaultBehavior, FaultyHttpServer, FixtureS3Server, S3FixtureCredentials,
};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use url::Url;

struct FixtureSecretResolver;

impl SecretHandleResolver for FixtureSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        match handle {
            "fixture/access" => Ok(b"fixture-access".to_vec()),
            "fixture/secret" => Ok(b"fixture-secret".to_vec()),
            _ => Err(OperatorError::new(
                "secret.not_found",
                "unknown fixture secret handle",
            )),
        }
    }
}

async fn fixture_client() -> (FixtureS3Server, S3Client) {
    let fixture = FixtureS3Server::start(
        S3FixtureCredentials::new("fixture-access", "fixture-secret").expect("fixture credentials"),
    )
    .await
    .expect("fixture starts");
    let mut options = S3Options::new(
        Url::parse(&fixture.endpoint()).expect("fixture endpoint"),
        "us-east-1",
        "flektor-test",
    );
    options.prefix = "test".into();
    options.max_retries = 0;
    options.part_size = 5 * 1024 * 1024;
    let client = S3Client::new(
        options,
        S3CredentialHandles {
            access_key: "fixture/access".into(),
            secret_key: "fixture/secret".into(),
        },
        Arc::new(FixtureSecretResolver),
    )
    .expect("S3 client");
    (fixture, client)
}

fn client_for_fault_server(server: &FaultyHttpServer) -> S3Client {
    let mut options = S3Options::new(
        Url::parse(&format!("http://{}", server.address())).expect("fault endpoint"),
        "us-east-1",
        "flektor-test",
    );
    options.prefix.clear();
    options.max_retries = 0;
    options.timeout = Duration::from_secs(5);
    S3Client::new(
        options,
        S3CredentialHandles {
            access_key: "fixture/access".into(),
            secret_key: "fixture/secret".into(),
        },
        Arc::new(FixtureSecretResolver),
    )
    .expect("S3 client")
}

#[tokio::test]
async fn signed_object_round_trip_lists_and_deletes_object() {
    // Arrange
    let (fixture, client) = fixture_client().await;
    let context = NodeContext::new();
    let key = client.object_key("round-trip/object").expect("object key");
    let payload = Bytes::from_static(b"fixture payload");

    // Act
    client
        .put_object(&context, &key, payload.clone(), "application/octet-stream")
        .await
        .expect("put object");
    let exists_after_put = client
        .head_object(&context, &key)
        .await
        .expect("head object");
    let listed = client
        .list_objects_v2(&context, None, 100)
        .await
        .expect("list objects");
    let downloaded = client
        .get_object(&context, &key, 128)
        .await
        .expect("get object");
    client
        .delete_object(&context, &key)
        .await
        .expect("delete object");
    let exists_after_delete = client
        .head_object(&context, &key)
        .await
        .expect("head deleted object");

    // Assert
    assert!(exists_after_put);
    assert!(listed.keys.iter().any(|listed_key| listed_key == &key));
    assert_eq!(downloaded, payload);
    assert!(!exists_after_delete);
    assert_eq!(fixture.objects().len(), 0);
    fixture.shutdown().await.expect("fixture stops");
}

#[tokio::test]
async fn failed_object_put_is_not_stored_and_fault_is_consumed() {
    // Arrange
    let (fixture, client) = fixture_client().await;
    let context = NodeContext::new();
    let key = client.object_key("failed-put/object").expect("object key");
    let payload = Bytes::from_static(b"retry after injected failure");
    fixture.fail_next_put();

    // Act
    let failed_put = client
        .put_object(&context, &key, payload.clone(), "application/octet-stream")
        .await;
    let objects_after_failure = fixture.objects();
    let retry = client
        .put_object(&context, &key, payload.clone(), "application/octet-stream")
        .await;
    let objects_after_retry = fixture.objects();

    // Assert
    assert!(failed_put.is_err());
    assert!(objects_after_failure.is_empty());
    retry.expect("the one-shot failure is consumed");
    assert_eq!(
        objects_after_retry.get(&format!("/flektor-test/{key}")),
        Some(&payload.to_vec())
    );
    fixture.shutdown().await.expect("fixture stops");
}

#[tokio::test]
async fn signed_multipart_upload_completes_with_ordered_parts() {
    // Arrange
    let (fixture, client) = fixture_client().await;
    let context = NodeContext::new();
    let key = client.object_key("multipart/object").expect("object key");
    let first = vec![b'a'; 5 * 1024 * 1024];
    let final_part = b"last".to_vec();
    let upload_id = client
        .create_multipart_upload(&context, &key, "application/octet-stream")
        .await
        .expect("create multipart upload");

    // Act
    let first_part = client
        .upload_part(
            &context,
            &key,
            &upload_id,
            1,
            Bytes::from(first.clone()),
            false,
        )
        .await
        .expect("upload first part");
    let second_part = client
        .upload_part(
            &context,
            &key,
            &upload_id,
            2,
            Bytes::from(final_part.clone()),
            true,
        )
        .await
        .expect("upload final part");
    client
        .complete_multipart_upload(&context, &key, &upload_id, &[first_part, second_part])
        .await
        .expect("complete multipart upload");
    let downloaded = client
        .get_object(&context, &key, first.len() + final_part.len())
        .await
        .expect("get multipart object");

    // Assert
    assert_eq!(downloaded.len(), first.len() + final_part.len());
    assert!(downloaded.starts_with(&first));
    assert!(downloaded.ends_with(&final_part));
    assert_eq!(fixture.objects().len(), 1);
    fixture.shutdown().await.expect("fixture stops");
}

#[tokio::test]
async fn blocked_s3_request_observes_the_execution_deadline() {
    // Arrange
    let server = FaultyHttpServer::start(vec![(
        "/flektor-test/private-object".into(),
        FaultBehavior::HangForever,
    )])
    .await
    .expect("fault server starts");
    let client = client_for_fault_server(&server);
    let mut context = NodeContext::new();
    context.execution.deadline_at = Some(Utc::now() + ChronoDuration::milliseconds(100));

    // Act
    let result = client.get_object(&context, "private-object", 16).await;

    // Assert
    assert!(
        matches!(result, Err(ref error) if format!("{error:?}").contains("deadline elapsed")),
        "unexpected deadline result: {result:?}"
    );
    assert_eq!(server.requests().len(), 1);
    server.shutdown().await.expect("fault server stops");
}

#[tokio::test]
async fn blocked_s3_request_observes_operation_cancellation() {
    // Arrange
    let server = FaultyHttpServer::start(vec![(
        "/flektor-test/private-object".into(),
        FaultBehavior::HangForever,
    )])
    .await
    .expect("fault server starts");
    let client = client_for_fault_server(&server);
    let context = NodeContext::new();
    let cancellation = context.cancellation.clone();
    let request =
        tokio::spawn(async move { client.get_object(&context, "private-object", 16).await });
    server.wait_for_requests(1).await;

    // Act
    cancellation.cancel();
    let result = request.await.expect("request task joins");

    // Assert
    assert!(
        matches!(result, Err(ref error) if format!("{error:?}").contains("cancelled")),
        "unexpected cancellation result: {result:?}"
    );
    server.shutdown().await.expect("fault server stops");
}

#[tokio::test]
async fn disconnected_s3_error_redacts_object_key_and_credentials() {
    // Arrange
    let private_key = "private-object-key";
    let route = format!("/flektor-test/{private_key}");
    let server = FaultyHttpServer::start(vec![(route, FaultBehavior::ResetConnection)])
        .await
        .expect("fault server starts");
    let client = client_for_fault_server(&server);
    let context = NodeContext::new();

    // Act
    let result = client.get_object(&context, private_key, 16).await;

    // Assert
    let message = format!("{:?}", result.expect_err("disconnected request fails"));
    assert!(!message.contains(private_key));
    assert!(!message.contains("fixture-secret"));
    assert!(message.contains("S3 request failed"));
    server.shutdown().await.expect("fault server stops");
}

#[tokio::test]
async fn failed_s3_response_redacts_object_key_payload_and_credentials() {
    // Arrange
    let private_key = "private-response-key";
    let private_payload = "private-response-payload";
    let route = format!("/flektor-test/{private_key}");
    let server = FaultyHttpServer::start(vec![(
        route,
        FaultBehavior::Respond {
            status: 500,
            body: format!("{private_payload} fixture-secret").into_bytes(),
        },
    )])
    .await
    .expect("fault server starts");
    let client = client_for_fault_server(&server);
    let context = NodeContext::new();

    // Act
    let result = client.get_object(&context, private_key, 64).await;

    // Assert
    let message = format!("{:?}", result.expect_err("S3 error response fails"));
    assert!(!message.contains(private_key));
    assert!(!message.contains(private_payload));
    assert!(!message.contains("fixture-secret"));
    assert!(message.contains("S3 request failed"));
    server.shutdown().await.expect("fault server stops");
}
