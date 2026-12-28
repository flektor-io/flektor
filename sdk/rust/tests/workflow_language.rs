use flektor_sdk::{Flektor, Scope};
use serde_json::{Value, json};

fn analysis_examples() -> [Value; 5] {
    [
        json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "order-fulfilment", "entry": ["reserve", "price"]},
            "nodes": [
                {"id": "reserve", "operation": "core.mapping", "timeout": 5000,
                 "retries": {"maxAttempts": 3, "backoffMs": 200,
                             "retryOn": {"errorCodes": ["NODE_TIMEOUT"]}},
                 "input": {"sku": "@event.sku"}},
                {"id": "price", "operation": "core.mapping", "input": {"amount": "@event.amount"}},
                {"id": "confirm", "operation": "core.end",
                 "input": {"sku": "@node.reserve.output.sku", "amount": "@node.price.output.amount"}},
                {"id": "reject", "operation": "core.end", "input": {"reason": "reservation failed"}}
            ],
            "edges": [
                {"from": {"all": ["reserve", "price"]}, "to": "confirm"},
                {"from": "reserve", "to": "reject", "on": "failed"}
            ]
        }),
        json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "notify-all", "entry": ["fan_out"]},
            "nodes": [
                {"id": "fan_out", "operation": "for_each",
                 "input": {"items": "@event.recipients", "as": "item", "maxConcurrency": 8,
                           "onError": "collect",
                           "body": [{"id": "render", "operation": "core.mapping",
                                     "input": {"to": "@item.address"}}],
                           "aggregate": {"mode": "concat", "source": "results"}}},
                {"id": "done", "operation": "core.end", "input": {"sent": "@node.fan_out.output.aggregate"}}
            ],
            "edges": [{"from": "fan_out", "to": "done"}]
        }),
        json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "poll-until-ready", "entry": ["check"]},
            "nodes": [
                {"id": "check", "operation": "core.mapping",
                 "repeat": {"mode": "until",
                            "condition": {"$eq": ["@node.check.output.state", "ready"]},
                            "intervalMs": 60000, "limit": 30, "onLimit": "fail"},
                 "input": {"state": "@event.state"}},
                {"id": "done", "operation": "core.end", "input": {"state": "@node.check.output.state"}}
            ],
            "edges": [{"from": "check", "to": "done"}]
        }),
        json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "charge-with-undo", "entry": ["saga"]},
            "nodes": [
                {"id": "saga", "operation": "try",
                 "input": {
                     "body": [{"id": "charge", "operation": "core.mapping",
                               "input": {"orderId": "@event.orderId"}}],
                     "compensate": [{"for": "charge",
                                     "with": {"id": "refund", "operation": "core.mapping",
                                              "input": {"orderId": "@event.orderId"}}}],
                     "finally": [{"id": "audit", "operation": "core.mapping",
                                  "input": {"orderId": "@event.orderId"}}]
                 }},
                {"id": "done", "operation": "core.end", "input": {"orderId": "@event.orderId"}}
            ],
            "edges": [{"from": "saga", "to": "done"}]
        }),
        json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "remind-in-three-days", "entry": ["day_one"]},
            "nodes": [
                {"id": "day_one", "operation": "core.delay", "input": {"durationMs": 86400000}},
                {"id": "day_two", "operation": "core.delay", "input": {"durationMs": 86400000}},
                {"id": "day_three", "operation": "core.delay", "input": {"durationMs": 86400000}},
                {"id": "remind", "operation": "core.end", "input": {"userId": "@event.userId"}}
            ],
            "edges": [
                {"from": "day_one", "to": "day_two"},
                {"from": "day_two", "to": "day_three"},
                {"from": "day_three", "to": "remind"}
            ]
        }),
    ]
}

#[tokio::test]
async fn workflow_language_analysis_examples_register_on_the_managed_engine_host() {
    // Arrange
    let host = Flektor::create(Scope::new("test-org", "workflow-language", "local"))
        .await
        .expect("managed Host");

    // Act and assert
    for (index, document) in analysis_examples().into_iter().enumerate() {
        host.register(document)
            .await
            .unwrap_or_else(|error| panic!("analysis example {index} registers: {error:?}"));
    }
    host.register(json!({
        "apiVersion": "1.0.0",
        "workflow": {"id": "failed-node-error-reference", "entry": ["charge"]},
        "nodes": [
            {"id": "charge", "operation": "core.mapping", "input": {"value": 1}},
            {"id": "review", "operation": "core.end", "input": {"approved": false}}
        ],
        "edges": [{
            "from": "charge",
            "to": "review",
            "on": "failed",
            "when": {"$eq": ["@node.charge.error.code", "CARD_DECLINED"]}
        }]
    }))
    .await
    .expect("edge conditions may reference the source node error");
    host.close().await.expect("close managed Host");
}
