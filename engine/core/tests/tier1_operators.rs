use proptest::collection::vec as CollectionVec;
use std::collections::BTreeMap as CollectionsBTreeMap;
use std::collections::HashMap;

use flektor_contracts::domain::runtime::{SecretMode, SecretScope, SecretString};
use flektor_contracts::domain::utils::MAX_ARRAY_ITEMS;
use flektor_core::expressions::{Env, Expr};
use proptest::prelude::*;
use serde_json::{Value, json};

fn evaluate(expression: &Value) -> Value {
    evaluate_with_env(expression, &Env::empty())
}

#[expect(
    clippy::expect_used,
    reason = "The table fixtures contain valid expressions whose evaluation is under test."
)]
fn evaluate_with_env(expression: &Value, environment: &Env<'_>) -> Value {
    Expr::compile(expression)
        .expect("expression compiles")
        .evaluate(environment)
        .expect("expression evaluates")
}

#[test]
fn tier1_types_numeric_text_and_unicode_vectors_are_stable() {
    assert_eq!(evaluate(&json!({"$typeOf": [null]})), json!("null"));
    assert_eq!(evaluate(&json!({"$isEmpty": ["🧪"]})), json!(false));
    assert_eq!(evaluate(&json!({"$between": [3, 1, 3]})), json!(true));
    assert_eq!(
        evaluate(&json!({"$add": [9_007_199_254_740_992_u64, 1]})),
        json!(9_007_199_254_740_993_u64)
    );
    assert_eq!(
        evaluate(&json!({"$div": {"left": 1, "right": 3, "precision": 18}})),
        json!("0.333333333333333333")
    );
    assert_eq!(
        evaluate(&json!({"$round": {"value": 1.25, "scale": 1, "mode": "HALF_EVEN"}})),
        json!(1.2)
    );
    assert_eq!(
        evaluate(&json!({"$sha3_256": [{"a": 1}]})),
        json!("a943baa087ebafbda2490731cbe9aa91708f0b66bd4055150e814fe74ce61c4a")
    );
    assert_eq!(
        evaluate(&json!({"$sha512": [{"a": 1}]})),
        json!(
            "efb7a8298f905ae743dbe2152e162415f62a16d2d5ac5c78816dcd57114e7a574729b813988f1d0984cf6f38c4fcc9a37ea9fec3da351983536f72785d7ab707"
        )
    );
    assert_eq!(
        evaluate(&json!({"$floor": {"value": -12.1, "scale": -1}})),
        json!(-20)
    );
    assert_eq!(evaluate(&json!({"$left": ["más💧", 2]})), json!("má"));
    assert_eq!(evaluate(&json!({"$upper": ["straße"]})), json!("STRASSE"));
    assert_eq!(evaluate(&json!({"$lower": ["İ"]})), json!("i\u{307}"));
    assert_eq!(
        evaluate(&json!({"$trim": ["\u{2003}ok\u{2003}"]})),
        json!("ok")
    );
    assert_eq!(evaluate(&json!({"$eq": ["é", "e\u{301}"]})), json!(false));
    assert_eq!(
        evaluate(&json!({"$substring": {"value": "a🧪bc", "start": 1, "count": 2}})),
        json!("🧪b")
    );
    assert!(
        Expr::compile(&json!({"$leftBytes": ["é", 1]}))
            .unwrap()
            .evaluate(&Env::empty())
            .is_err()
    );
}

#[test]
fn encoding_round_trips_and_path_decoding_preserves_segment_boundaries() {
    let bytes = json!([0, 1, 127, 128, 255]);
    let hex = evaluate(&json!({"$hexEncode": [bytes]}));
    assert_eq!(hex, json!("00017f80ff"));
    assert_eq!(evaluate(&json!({"$hexDecode": [hex]})), bytes);

    let base64 =
        evaluate(&json!({"$base64Encode": {"value": "hello", "variant": "url", "padding": false}}));
    assert_eq!(base64, json!("aGVsbG8"));
    assert_eq!(
        evaluate(&json!({"$base64Decode": {"value": base64, "variant": "url", "padding": false}})),
        json!([104, 101, 108, 108, 111])
    );
    assert_eq!(
        evaluate(&json!({"$urlEncodePath": ["a b/c"]})),
        json!("a%20b/c")
    );
    assert_eq!(
        evaluate(&json!({"$urlDecodePath": ["a%20b%2Fc"]})),
        json!("a b%2Fc")
    );
    assert_eq!(
        evaluate(&json!({"$jsonStringify": [{"z": 0, "a": 1}]})),
        json!("{\"a\":1,\"z\":0}")
    );
    assert_eq!(
        evaluate(&json!({"$jsonParse": ["{\"ok\":true}"]})),
        json!({"ok": true})
    );
}

#[test]
fn regex_compiles_literals_once_and_returns_numbered_and_named_captures() {
    let expression = json!({
        "$regexMatch": {"pattern": "(?P<first>fle)(ktor)", "value": "x-flektor"}
    });
    assert_eq!(
        evaluate(&expression),
        json!({
            "match": "flektor",
            "index": 2,
            "groups": {"0": "flektor", "1": "fle", "2": "ktor", "first": "fle"}
        })
    );
    assert!(Expr::compile(&json!({"$regexTest": {"pattern": "(", "value": "x"}})).is_err());
    assert!(
        evaluate(&json!({"$regexTest": {"pattern": "^flektor$", "value": "flektor"}}))
            .as_bool()
            .unwrap()
    );
}

#[test]
fn secret_hmac_is_explicitly_gated_and_uuid_is_replay_stable() {
    let expression = json!({
        "$hmac": {"algorithm": "sha256", "key": "@secret.signing", "value": {"id": 1}}
    });
    assert!(
        Expr::compile(&expression)
            .unwrap()
            .evaluate(&Env::empty())
            .is_err()
    );

    let scope = SecretScope::new(HashMap::from([(
        "signing".to_owned(),
        SecretString::new("key-material"),
    )]));
    let environment = Env {
        secrets: SecretMode::Expose(&scope),
        ..Env::empty()
    };
    let signature = evaluate_with_env(&expression, &environment);
    assert_eq!(
        signature,
        json!("ae0cab689b9511d3928c30de299e3717b895a8a861c7267d6d07371da278d537")
    );
    assert!(!signature.as_str().unwrap().contains("key-material"));

    let uuid = json!({"$uuid": []});
    let uuid = evaluate(&uuid);
    assert_eq!(uuid, json!("834a709b-a253-8ebe-bee1-397fd4f7bd28"));
    assert_eq!(uuid, evaluate(&json!({"$uuid": []})));
    assert_eq!(
        evaluate(&json!({"$hashBucket": {"value": "tenant", "salt": "rollout", "buckets": 17}})),
        json!(5)
    );
}

#[test]
fn weighted_pick_matches_the_shared_golden_vectors() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../contracts/1.0.0/fixtures/expressions/weighted-pick.json"
    ))
    .expect("weighted-pick fixture parses");
    let cases = fixture["cases"].as_array().expect("case array");

    assert_eq!(cases.len(), 50);
    for case in cases {
        let expression = json!({
            "$weightedPick": {
                "value": case["value"].clone(),
                "salt": case["salt"].clone(),
                "choices": case["choices"].clone()
            }
        });
        assert_eq!(evaluate(&expression), case["expected"], "{}", case["name"]);
    }
}

#[test]
fn weighted_pick_validates_limits_and_rejects_a_null_key() {
    for input in [
        json!({"value": null, "salt": "s", "choices": [["a", 1]]}),
        json!({"value": "k", "salt": "s", "choices": [["a", 0]]}),
        json!({"value": "k", "salt": "s", "choices": [["a", -1]]}),
        json!({"value": "k", "salt": "s", "choices": [["a", 1_000_001]]}),
        json!({"value": "k", "salt": "s", "choices": [["a", 1, "extra"]]}),
    ] {
        let expression = json!({"$weightedPick": input});
        assert!(
            Expr::compile(&expression)
                .expect("expression shape compiles")
                .evaluate(&Env::empty())
                .is_err(),
            "invalid expression should be rejected: {expression}"
        );
    }
}

#[test]
fn weighted_pick_distribution_is_within_one_percentage_point_for_100000_keys() {
    let expression = Expr::compile(&json!({
        "$weightedPick": {
            "value": "@event.key",
            "salt": "distribution-test",
            "choices": [["control", 80], ["challenger", 20]]
        }
    }))
    .expect("weighted-pick expression compiles");
    let mut challenger = 0;
    for index in 0..100_000 {
        let event = json!({"key": format!("tenant-{index}")});
        let environment = Env {
            event: &event,
            ..Env::empty()
        };
        if expression.evaluate(&environment).expect("key evaluates") == json!("challenger") {
            challenger += 1;
        }
    }
    let share = challenger as f64 / 100_000.0;
    assert!(
        (0.19..=0.21).contains(&share),
        "observed challenger share {share:.4}"
    );
}

#[test]
fn collection_and_object_operators_preserve_order_and_short_circuit_semantics() {
    assert_eq!(
        evaluate(&json!({"$map": {"from": [1, 2, 3], "to": {"$mul": ["@item", 2]}}})),
        json!([2, 4, 6])
    );
    assert_eq!(
        evaluate(&json!({"$flatMap": {"from": [1, 2], "to": ["@item", "@item"]}})),
        json!([1, 1, 2, 2])
    );
    assert_eq!(
        evaluate(&json!({"$some": {"from": [1, 2, 3], "where": {"$eq": ["@item", 2]}}})),
        json!(true)
    );
    assert_eq!(
        evaluate(&json!({"$countBy": {"from": [1, 1, 2], "by": "@item"}})),
        json!({"1": 2, "2": 1})
    );
    assert_eq!(
        evaluate(&json!({"$sortBy": {
            "from": [{"n": 1, "id": "a"}, {"n": 1, "id": "b"}, {"n": 0, "id": "c"}],
            "by": [{"path": "n", "order": "desc", "nulls": "last"}]
        }})),
        json!([{"n": 1, "id": "a"}, {"n": 1, "id": "b"}, {"n": 0, "id": "c"}])
    );
    assert_eq!(evaluate(&json!({"$nth": [[1, 2], 4]})), Value::Null);
    assert_eq!(
        evaluate(&json!({"$get": {"from": {"a": 1}, "path": "missing", "default": 7}})),
        json!(7)
    );
    assert_eq!(
        evaluate(&json!({"$fromEntries": [[ ["a", 1], ["b", 2] ]]})),
        json!({"a": 1, "b": 2})
    );
}

#[test]
fn nth_rejects_an_oversized_dynamic_source_array() {
    let event = json!({
        "items": vec![Value::Null; MAX_ARRAY_ITEMS + 1]
    });
    let environment = Env {
        event: &event,
        ..Env::empty()
    };
    let expression = Expr::compile(&json!({"$nth": ["@event.items", 0]})).unwrap();

    assert!(expression.evaluate(&environment).is_err());
}

proptest! {
    #[test]
    fn hex_encoding_round_trips_arbitrary_bounded_bytes(bytes in CollectionVec(any::<u8>(), 0..64)) {
        let input = json!(bytes);
        let encoded = evaluate(&json!({"$hexEncode": [input]}));
        let decoded = evaluate(&json!({"$hexDecode": [encoded]}));
        prop_assert_eq!(decoded, input);
    }

    #[test]
    fn base64_round_trips_all_alphabets_and_padding_forms(bytes in CollectionVec(any::<u8>(), 0..64)) {
        let input = json!(bytes);
        for (variant, padding) in [("standard", true), ("standard", false), ("url", true), ("url", false)] {
            let encoded = evaluate(&json!({"$base64Encode": {
                "value": input.clone(), "variant": variant, "padding": padding
            }}));
            let decoded = evaluate(&json!({"$base64Decode": {
                "value": encoded, "variant": variant, "padding": padding
            }}));
            prop_assert_eq!(decoded, input.clone());
        }
    }

    #[test]
    fn uri_component_and_path_encoding_round_trip_unicode_text(value in any::<String>()) {
        let event = json!(value.clone());
        let environment = Env {
            event: &event,
            ..Env::empty()
        };
        let component = evaluate_with_env(&json!({"$urlEncode": ["@event"]}), &environment);
        let component = evaluate_with_env(&json!({"$urlDecode": [component]}), &environment);
        let path = evaluate_with_env(&json!({"$urlEncodePath": ["@event"]}), &environment);
        let path = evaluate_with_env(&json!({"$urlDecodePath": [path]}), &environment);
        prop_assert_eq!(component, event.clone());
        prop_assert_eq!(path, event);
    }

    #[test]
    fn stable_sort_is_monotone(values in CollectionVec(-10_000_i32..10_000, 0..64)) {
        let output = evaluate(&json!({"$sort": {"from": values}}));
        let sorted = output.as_array().expect("sorted array");
        prop_assert!(sorted.windows(2).all(|pair| pair[0].as_i64() <= pair[1].as_i64()));
        prop_assert_eq!(evaluate(&json!({"$sort": {"from": output.clone()}})), output);
    }

    #[test]
    fn count_by_matches_a_naive_frequency_map(values in CollectionVec(0_u8..8, 0..64)) {
        let input = json!(values.clone());
        let output = evaluate(&json!({"$countBy": {"from": input, "by": "@item"}}));
        let mut expected = serde_json::Map::new();
        for value in values {
            let key = value.to_string();
            let next = expected.get(&key).and_then(Value::as_u64).unwrap_or(0) + 1;
            expected.insert(key, json!(next));
        }
        prop_assert_eq!(output, Value::Object(expected));
    }

    #[test]
    fn group_by_matches_a_naive_stable_partition(values in CollectionVec(0_u8..8, 0..64)) {
        let input = json!(values.clone());
        let output = evaluate(&json!({"$groupBy": {"from": input, "by": "@item"}}));
        let mut grouped = CollectionsBTreeMap::<String, Vec<u8>>::new();
        for value in values {
            grouped.entry(value.to_string()).or_default().push(value);
        }
        let expected = grouped
            .into_iter()
            .map(|(key, values)| (key, json!(values)))
            .collect::<serde_json::Map<_, _>>();
        prop_assert_eq!(output, Value::Object(expected));
    }
}
