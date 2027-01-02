use std::slice::from_ref;
use std::sync::{Arc, Mutex};

use axum::body::{Body, to_bytes};
use axum::http::Request;
use axum::routing::any;
use axum::{Json, Router};
use base64::engine::general_purpose::STANDARD;
use serde_json::{Value, from_slice, from_str, json};

use super::*;
use crate::client::{AppState, Flektor, ResponseLimits, Scope, Worker, test_http_client};

#[tokio::test]
async fn rfc020_12b_session_archive_routes_all_operations_with_the_selected_scope() {
    // Arrange
    let requests = Arc::new(Mutex::new(Vec::new()));
    let response_for = |path: &str, request: &Value| {
        let execution = json!({"executionId":"exec-1","runId":"run-1"});
        let info = json!({
            "archiveId":"archive-1",
            "execution":execution,
            "workflowId":"orders",
            "terminalStatus":"succeeded",
            "archivedAt":"2026-10-12T00:00:00Z",
            "restoredAt":"",
            "manifestDigest":"sha256:archive",
            "source":"retention",
            "ageSeconds":10
        });
        let event = json!({"kind":"finished","output":{"accepted":true}});
        let history = json!({
            "archiveId":"archive-1",
            "execution":execution,
            "workflowId":"orders",
            "terminalStatus":"succeeded",
            "archivedAt":"2026-10-12T00:00:00Z",
            "restoredAt":"",
            "manifestDigest":"sha256:archive",
            "source":"retention",
            "ageSeconds":10,
            "readPoint":7,
            "eventsJson":[STANDARD.encode(event.to_string())]
        });
        match path {
            INVOKE_METHOD => {
                let operation = request["operation"].as_str().expect("archive operation");
                let input: Value = from_str(request["inputJson"].as_str().expect("archive input"))
                    .expect("archive input JSON");
                let scope = request["scope"].clone();
                let output = match operation {
                    "export" => json!({
                        "archiveId":"archive-1",
                        "manifestDigest":"sha256:archive",
                        "readPoint":7,
                        "archivedAt":"2026-10-12T00:00:00Z"
                    }),
                    "purge" => json!({
                        "scope":scope,
                        "execution":input["execution"],
                        "archiveId":"archive-1",
                        "commandId":input["commandId"],
                        "fingerprint":"sha256:purge",
                        "verifiedAt":"2026-10-12T00:00:00Z",
                        "purgedAt":"2026-10-12T00:00:01Z",
                        "duplicate":false
                    }),
                    "purgeBlockers" => json!({"blockers": []}),
                    "setHold" => json!({
                        "scope":scope,
                        "execution":input["execution"],
                        "commandId":input["commandId"],
                        "fingerprint":"sha256:hold",
                        "held":input["held"],
                        "recordedAt":"2026-10-12T00:00:00Z",
                        "duplicate":false
                    }),
                    "getPolicy" => Value::Null,
                    "setPolicy" => json!({"revision":1,"policy":{}}),
                    _ => panic!("unexpected archive operation: {operation}"),
                };
                json!({"outputJson":output.to_string()})
            }
            QUERY_METHOD => json!({"executions":[info],"nextCursor":""}),
            GET_METHOD => history,
            RESTORE_METHOD => json!({"execution":history}),
            _ => panic!("unexpected archive route: {path}"),
        }
    };
    let recorded = Arc::clone(&requests);
    let router = Router::new().route(
        "/{*path}",
        any(move |request: Request<Body>| {
            let recorded = Arc::clone(&recorded);
            let response_for = response_for;
            async move {
                let path = request.uri().path().to_owned();
                let bytes = to_bytes(request.into_body(), usize::MAX)
                    .await
                    .expect("archive request body");
                let request: Value = from_slice(&bytes).expect("archive request JSON");
                recorded
                    .lock()
                    .expect("recorded archive requests")
                    .push((path.clone(), request.clone()));
                Json(response_for(&path, &request))
            }
        }),
    );
    let worker = Worker {
        state: Arc::new(
            AppState::new(
                test_http_client(),
                test_http_client(),
                "http://flektor.invalid".into(),
                None,
                ResponseLimits::default(),
            )
            .with_in_memory_router(router),
        ),
        scope: Scope::new("test-org", "commerce", "production"),
    };
    let session = Flektor::remote(worker);
    let scoped = session.with_scope("checkout", "staging");
    let execution = ExecutionRef::new("exec-1", "run-1");
    let event = json!({"kind": "finished", "output": {"accepted": true}});

    // Act
    let exported = session
        .archive()
        .export(&execution)
        .await
        .expect("archive export");
    let purged = scoped
        .archive()
        .purge(&execution, "purge-1")
        .await
        .expect("archive purge");
    let blockers = session
        .archive()
        .purge_blockers(&execution)
        .await
        .expect("archive purge blockers");
    let hold = scoped
        .archive()
        .set_hold(Some(&execution), "hold-1", true, "legal request")
        .await
        .expect("archive hold");
    let policy = session.archive().policy().await.expect("archive policy");
    let updated_policy = scoped
        .archive()
        .set_policy(&ArchivePolicySettings::default(), None, "policy-1")
        .await
        .expect("archive policy update");
    let page = session
        .archive()
        .query(&ArchiveQuery::default())
        .await
        .expect("archive query");
    let history = scoped
        .archive()
        .get(&execution)
        .await
        .expect("archive history");
    let restored = session
        .archive()
        .restore(&execution, "restore-1")
        .await
        .expect("archive restore");

    // Assert
    assert_eq!(exported.archive_id, "archive-1");
    assert_eq!(purged.command_id, "purge-1");
    assert!(blockers.is_empty());
    assert!(hold.held);
    assert!(policy.is_none());
    assert_eq!(updated_policy.revision, 1);
    assert_eq!(page.executions[0].execution, execution);
    assert_eq!(history.events.as_slice(), from_ref(&event));
    assert_eq!(restored.events.as_slice(), from_ref(&event));

    let requests = requests.lock().expect("recorded archive requests");
    assert_eq!(requests.len(), 9);
    assert_eq!(
        requests
            .iter()
            .map(|(path, _)| path.as_str())
            .collect::<Vec<_>>(),
        [
            INVOKE_METHOD,
            INVOKE_METHOD,
            INVOKE_METHOD,
            INVOKE_METHOD,
            INVOKE_METHOD,
            INVOKE_METHOD,
            QUERY_METHOD,
            GET_METHOD,
            RESTORE_METHOD,
        ]
    );
    assert_eq!(
        requests
            .iter()
            .take(6)
            .map(|(_, request)| request["operation"].as_str().expect("operation"))
            .collect::<Vec<_>>(),
        [
            "export",
            "purge",
            "purgeBlockers",
            "setHold",
            "getPolicy",
            "setPolicy"
        ]
    );
    for (index, (_, request)) in requests.iter().enumerate() {
        let expected_scope = if [1, 3, 5, 7].contains(&index) {
            json!({"organizationId":"test-org","projectId":"checkout","environment":"staging"})
        } else {
            json!({"organizationId":"test-org","projectId":"commerce","environment":"production"})
        };
        assert_eq!(request["scope"], expected_scope);
    }
    drop(requests);
}
