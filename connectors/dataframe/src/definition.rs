use flektor_plugin_sdk::{
    CapabilityRequirement, ConnectorError, ConnectorPackageManifest, EffectClass,
    EffectDeclaration, OperatorDescriptor,
};
use serde_json::{Value, json};

use crate::dataframe::config::DataFrameConfig;

pub const KIND: &str = "FLEKTOR.DATA:FRAME";
pub const OWNER: &str = "flektor-dataframe";
pub const SQL_QUERY_CAPABILITY: &str = "flektor.sql.query.v1";
pub const CAPABILITY: &str = "flektor.dataframe.execute.v1";

pub struct DataframeConnector;

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: versioned dataframe capability."
)]
pub fn descriptor() -> OperatorDescriptor {
    OperatorDescriptor {
        kind: KIND.into(),
        schema_version: 5,
        label: "Data frame".into(),
        description: "Reads and transforms bounded tabular artifacts.".into(),
        category: "data".into(),
        icon: "table".into(),
        config_schema: json!({
            "type":"object",
            "additionalProperties":false,
            "required":["source", "output"],
            "properties":{
                "source":{
                    "type":"object",
                    "additionalProperties":false,
                    "required":["type"],
                    "properties":{
                        "type":{"type":"string", "enum":["artifact", "asset", "inline"]},
                        "format":{"type":"string", "enum":["csv", "parquet"]},
                        "payload":{"$ref":"#/$defs/payload"},
                        "asset":{"$ref":"#/$defs/assetPin"},
                        "csvOptions":{"$ref":"#/$defs/csvOptions"}
                    },
                    "allOf":[
                        {
                            "if":{"properties":{"format":{"const":"csv"}}, "required":["format"]},
                            "then":{"required":["csvOptions"]}
                        },
                        {
                            "if":{"properties":{"format":{"const":"parquet"}}, "required":["format"]},
                            "then":{"not":{"required":["csvOptions"]}}
                        },
                        {
                            "oneOf":[
                                {
                                    "required":["type", "format", "payload"],
                                    "properties":{
                                        "type":{"const":"inline"},
                                        "payload":{"properties":{"kind":{"const":"inline"}}}
                                    },
                                    "not":{"required":["asset"]}
                                },
                                {
                                    "required":["type", "format", "payload"],
                                    "properties":{
                                        "type":{"const":"artifact"},
                                        "payload":{"properties":{"kind":{"const":"artifact"}}}
                                    },
                                    "not":{"required":["asset"]}
                                },
                                {
                                    "required":["type", "asset"],
                                    "properties":{"type":{"const":"asset"}},
                                    "not":{"anyOf":[
                                        {"required":["format"]},
                                        {"required":["payload"]},
                                        {"required":["csvOptions"]}
                                    ]}
                                }
                            ]
                        }
                    ]
                },
                "output":{
                    "type":"object",
                    "additionalProperties":false,
                    "required":["format"],
                    "properties":{"format":{"type":"string", "enum":["csv", "parquet"]}}
                },
                "transformations":{
                    "type":"array",
                    "maxItems":128,
                    "items":{"$ref":"#/$defs/transform"}
                },
                "limits":{
                    "type":"object",
                    "maxProperties":16,
                    "properties":{
                        "maxRows":{"type":"integer", "minimum":1, "maximum":100000},
                        "maxColumns":{"type":"integer", "minimum":1, "maximum":1024},
                        "maxBytes":{"type":"integer", "minimum":1, "maximum":67108864},
                        "maxInputBytes":{"type":"integer", "minimum":1, "maximum":67108864},
                        "maxMemoryBytes":{"type":"integer", "minimum":1},
                        "maxArtifactBytes":{"type":"integer", "minimum":1, "maximum":67108864},
                        "maxThreads":{"type":"integer", "minimum":1, "maximum":256}
                    },
                    "additionalProperties":false
                },
                "onLimit":{"type":"string", "enum":["error"]}
            },
            "$defs":{
                "columnName":{"type":"string", "minLength":1, "maxLength":256},
                "columnList":{
                    "type":"array",
                    "minItems":1,
                    "maxItems":1024,
                    "items":{"$ref":"#/$defs/columnName"}
                },
                "payload":{
                    "oneOf":[
                        {
                            "type":"object",
                            "additionalProperties":false,
                            "required":["kind", "value"],
                            "properties":{
                                "kind":{"const":"inline"},
                                "value":{"oneOf":[
                                    {"type":"string", "maxLength":262144},
                                    {
                                        "type":"array",
                                        "maxItems":262144,
                                        "items":{"type":"integer", "minimum":0, "maximum":255}
                                    }
                                ]}
                            }
                        },
                        {
                            "type":"object",
                            "additionalProperties":false,
                            "required":["kind", "reference", "digest", "sizeBytes"],
                            "properties":{
                                "kind":{"const":"artifact"},
                                "reference":{"type":"string", "minLength":1},
                                "digest":{"type":"string", "pattern":"^sha256:[a-f0-9]{64}$"},
                                "sizeBytes":{"type":"integer", "minimum":0, "maximum":536870912},
                                "mediaType":{"type":"string", "minLength":1}
                            }
                        }
                    ]
                },
                "assetPin":{
                    "type":"object",
                    "additionalProperties":false,
                    "required":["id", "version", "digest"],
                    "properties":{
                        "id":{"type":"string", "minLength":1, "maxLength":128},
                        "version":{"type":"integer", "minimum":1},
                        "digest":{"type":"string", "pattern":"^sha256:[a-f0-9]{64}$"}
                    }
                },
                "csvOptions":{
                    "type":"object",
                    "additionalProperties":false,
                    "required":["delimiter", "hasHeader", "schema", "nullValues", "maxFieldBytes", "maxRowBytes"],
                    "properties":{
                        "delimiter":{"type":"string", "minLength":1, "maxLength":1, "pattern":"^[\\x00-\\x7F]$"},
                        "quote":{"oneOf":[
                            {"type":"null"},
                            {"type":"string", "minLength":1, "maxLength":1, "pattern":"^[\\x00-\\x7F]$"}
                        ]},
                        "hasHeader":{"const":true},
                        "schema":{
                            "type":"array",
                            "minItems":1,
                            "maxItems":1024,
                            "items":{
                                "type":"object",
                                "additionalProperties":false,
                                "required":["name", "dataType"],
                                "properties":{
                                    "name":{"$ref":"#/$defs/columnName"},
                                    "dataType":{"type":"string", "enum":["string", "bool", "i64", "u64", "f64", "decimal"]},
                                    "precision":{"type":"integer", "minimum":1, "maximum":38},
                                    "scale":{"type":"integer", "minimum":0, "maximum":38}
                                },
                                "allOf":[
                                    {
                                        "if":{"properties":{"dataType":{"const":"decimal"}}, "required":["dataType"]},
                                        "then":{"required":["precision", "scale"]}
                                    },
                                    {
                                        "if":{"properties":{"dataType":{"enum":["string", "bool", "i64", "u64", "f64"]}}, "required":["dataType"]},
                                        "then":{"not":{"anyOf":[{"required":["precision"]}, {"required":["scale"]}]}}
                                    }
                                ]
                            }
                        },
                        "nullValues":{
                            "type":"array",
                            "maxItems":32,
                            "items":{"type":"string", "maxLength":256}
                        },
                        "maxFieldBytes":{"type":"integer", "minimum":1},
                        "maxRowBytes":{"type":"integer", "minimum":1}
                    }
                },
                "transform":{
                    "oneOf":[
                        {
                            "type":"object",
                            "additionalProperties":false,
                            "required":["type", "columns"],
                            "properties":{
                                "type":{"const":"select"},
                                "columns":{"$ref":"#/$defs/columnList"}
                            }
                        },
                        {
                            "type":"object",
                            "additionalProperties":false,
                            "required":["type", "columns"],
                            "properties":{
                                "type":{"const":"rename"},
                                "columns":{
                                    "type":"object",
                                    "minProperties":1,
                                    "maxProperties":1024,
                                    "propertyNames":{"$ref":"#/$defs/columnName"},
                                    "additionalProperties":{"$ref":"#/$defs/columnName"}
                                }
                            }
                        },
                        {
                            "type":"object",
                            "additionalProperties":false,
                            "required":["type", "columns"],
                            "properties":{
                                "type":{"const":"cast"},
                                "columns":{
                                    "type":"object",
                                    "minProperties":1,
                                    "maxProperties":1024,
                                    "propertyNames":{"$ref":"#/$defs/columnName"},
                                    "additionalProperties":{"type":"string", "enum":["string", "bool", "i64", "u64", "f64"]}
                                }
                            }
                        },
                        {
                            "type":"object",
                            "additionalProperties":false,
                            "required":["type", "predicate"],
                            "properties":{
                                "type":{"const":"filter"},
                                "predicate":{"$ref":"#/$defs/predicate"}
                            }
                        },
                        {
                            "type":"object",
                            "additionalProperties":false,
                            "required":["type", "columns"],
                            "properties":{
                                "type":{"const":"sort"},
                                "columns":{
                                    "type":"array",
                                    "minItems":1,
                                    "maxItems":1024,
                                    "items":{
                                        "type":"object",
                                        "additionalProperties":false,
                                        "required":["column"],
                                        "properties":{
                                            "column":{"$ref":"#/$defs/columnName"},
                                            "descending":{"type":"boolean"}
                                        }
                                    }
                                }
                            }
                        },
                        {
                            "type":"object",
                            "additionalProperties":false,
                            "required":["type", "keys", "aggregations"],
                            "properties":{
                                "type":{"const":"group_by"},
                                "keys":{"$ref":"#/$defs/columnList"},
                                "aggregations":{
                                    "type":"array",
                                    "minItems":1,
                                    "maxItems":1024,
                                    "items":{
                                        "type":"object",
                                        "additionalProperties":false,
                                        "required":["operation", "column", "as"],
                                        "properties":{
                                            "operation":{"type":"string", "enum":["count", "sum", "min", "max", "mean"]},
                                            "column":{"$ref":"#/$defs/columnName"},
                                            "as":{"$ref":"#/$defs/columnName"}
                                        }
                                    }
                                }
                            }
                        },
                        {
                            "type":"object",
                            "additionalProperties":false,
                            "required":["type", "rows"],
                            "properties":{
                                "type":{"const":"limit"},
                                "rows":{"type":"integer", "minimum":0, "maximum":4294967295u64}
                            }
                        },
                        {
                            "type":"object",
                            "additionalProperties":false,
                            "required":["type"],
                            "properties":{"type":{"const":"drop_nulls"}}
                        },
                        {
                            "type":"object",
                            "additionalProperties":false,
                            "required":["type"],
                            "properties":{"type":{"const":"distinct"}}
                        }
                    ]
                },
                "predicate":{
                    "oneOf":[
                        {
                            "type":"object",
                            "additionalProperties":false,
                            "required":["type", "column", "operator", "value"],
                            "properties":{
                                "type":{"const":"compare"},
                                "column":{"$ref":"#/$defs/columnName"},
                                "operator":{"type":"string", "enum":["eq", "ne", "lt", "lte", "gt", "gte"]},
                                "value":{"type":["null", "boolean", "number", "string"]}
                            }
                        },
                        {
                            "type":"object",
                            "additionalProperties":false,
                            "required":["type", "conditions"],
                            "properties":{
                                "type":{"const":"and"},
                                "conditions":{
                                    "type":"array",
                                    "minItems":1,
                                    "maxItems":16,
                                    "items":{"$ref":"#/$defs/predicate"}
                                }
                            }
                        }
                    ]
                }
            }
        }).as_object().cloned().unwrap_or_default(),
        output_schema: json!({
            "type":"object",
            "additionalProperties":false,
            "required":["artifact", "rowCount", "columnCount", "columns", "byteCount", "digest", "engineVersion", "planFingerprint", "schemaFingerprint"],
            "properties":{
                "artifact":{"$ref":"#/$defs/payload"},
                "rowCount":{"type":"integer", "minimum":0},
                "columnCount":{"type":"integer", "minimum":1, "maximum":1024},
                "columns":{"type":"array", "maxItems":1024, "items":{"type":"string"}},
                "byteCount":{"type":"integer", "minimum":0, "maximum":67108864},
                "digest":{"type":"string", "pattern":"^sha256:[a-f0-9]{64}$"},
                "engineVersion":{"type":"string", "minLength":1},
                "planFingerprint":{"type":"string", "pattern":"^[a-f0-9]{64}$"},
                "schemaFingerprint":{"type":"string", "pattern":"^[a-f0-9]{64}$"}
            },
            "$defs":{
                "payload":{
                    "type":"object",
                    "additionalProperties":false,
                    "required":["kind", "reference", "digest", "sizeBytes"],
                    "properties":{
                        "kind":{"const":"artifact"},
                        "reference":{"type":"string", "minLength":1},
                        "digest":{"type":"string", "pattern":"^sha256:[a-f0-9]{64}$"},
                        "sizeBytes":{"type":"integer", "minimum":0, "maximum":67108864},
                        "mediaType":{"type":"string", "minLength":1}
                    }
                }
            }
        }).as_object().cloned().unwrap_or_default(),
        graph_rules: json!({"terminal": false}).as_object().cloned().unwrap_or_default(),
        capabilities: vec![CAPABILITY.into(), "data.read".into(), "bounded".into()],
        capability_requirements: if cfg!(feature = "dataframe") {
            Vec::new()
        } else {
            vec![CapabilityRequirement::standard(CAPABILITY)
                .expect("versioned dataframe capability")]
        },
        effect: Some(EffectDeclaration::fixed(EffectClass::AtLeastOnce)),
        ..Default::default()
    }
}

pub fn validator(config: &serde_json::Map<String, Value>) -> Result<(), ConnectorError> {
    let config = serde_json::from_value::<DataFrameConfig>(Value::Object(config.clone())).map_err(
        |_error| {
            ConnectorError::InvalidOperator(format!("{KIND} config: {error}", error = "<redacted>"))
        },
    )?;
    config
        .validate()
        .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
}

pub fn manifest() -> ConnectorPackageManifest {
    let mut manifest =
        ConnectorPackageManifest::new(OWNER, "flektor.data", env!("CARGO_PKG_VERSION"));
    manifest.permissions.insert("data.read".into());
    manifest
}

#[cfg(test)]
mod tests {
    use crate::dataframe::definition::{KIND, OWNER, descriptor};
    use flektor_plugin_sdk::DescriptorDigest;
    use std::slice::from_ref as SliceFromRef;

    #[test]
    fn definition_preserves_dataframe_identity() {
        assert_eq!(KIND, "FLEKTOR.DATA:FRAME");
        assert_eq!(OWNER, "flektor-dataframe");
        assert!(!descriptor().config_schema.is_empty());
    }

    #[test]
    fn effect_metadata_is_digest_bound_to_descriptor_schema_v5() {
        // Arrange
        let current = descriptor();
        let mut without_effect_metadata = current.clone();
        without_effect_metadata.effect = None;

        // Act
        let current_digest = DescriptorDigest::from_descriptors(SliceFromRef(&current))
            .expect("current descriptor digest");
        let previous_digest = DescriptorDigest::from_descriptors(&[without_effect_metadata])
            .expect("descriptor digest without retry metadata");

        // Assert
        assert_eq!(current.schema_version, 5);
        assert_ne!(current_digest, previous_digest);
    }

    #[test]
    fn descriptor_exposes_pinned_assets_and_decimal_csv_columns() {
        let schema = descriptor().config_schema;
        let source = &schema["properties"]["source"];
        let source_types = source["properties"]["type"]["enum"]
            .as_array()
            .expect("source type enum");
        let column_types = schema["$defs"]["csvOptions"]["properties"]["schema"]["items"]
            ["properties"]["dataType"]["enum"]
            .as_array()
            .expect("CSV data type enum");

        assert!(source_types.iter().any(|value| value == "asset"));
        assert!(column_types.iter().any(|value| value == "decimal"));
        assert_eq!(
            schema["$defs"]["csvOptions"]["properties"]["schema"]["items"]["properties"]["precision"]
                ["maximum"],
            38
        );
    }
}
