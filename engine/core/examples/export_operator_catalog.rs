use std::error::Error;
use std::io::{self, Write};

use flektor_core::expressions::{
    CATALOG_VERSION, OPERATORS, OperatorShape, ResultKind, TIME_ZONE_DATABASE_VERSION,
};
use serde_json::{Value, json};

fn result_kind(kind: ResultKind) -> &'static str {
    match kind {
        ResultKind::Boolean => "boolean",
        ResultKind::Number => "number",
        ResultKind::Text => "text",
        ResultKind::Collection => "collection",
        ResultKind::Object => "object",
        ResultKind::Any => "any",
    }
}

fn shape(shape: OperatorShape) -> Value {
    match shape {
        OperatorShape::Unary => json!({"kind": "unary"}),
        OperatorShape::FixedArray(arity) => json!({"kind": "fixedArray", "arity": arity}),
        OperatorShape::VariadicArray => json!({"kind": "variadicArray"}),
        OperatorShape::Object { required, optional } => json!({
            "kind": "object",
            "required": required,
            "optional": optional
        }),
        OperatorShape::Aggregate => json!({"kind": "aggregate"}),
        OperatorShape::Formula => json!({"kind": "formula"}),
    }
}

fn catalog() -> Result<Value, Box<dyn Error>> {
    let operators = OPERATORS
        .iter()
        .map(|descriptor| {
            let fields = descriptor
                .fields
                .iter()
                .map(|field| json!({"name": field.name, "kind": result_kind(field.kind)}))
                .collect::<Vec<_>>();
            let example: Value = serde_json::from_str(descriptor.example)?;
            let resources = descriptor.resource_profile();
            Ok(json!({
                "name": descriptor.name,
                "shape": shape(descriptor.shape),
                "result": result_kind(descriptor.result),
                "argumentKinds": descriptor.argument_kinds.iter().copied().map(result_kind).collect::<Vec<_>>(),
                "fields": fields,
                "pure": descriptor.pure,
                "introducedIn": descriptor.introduced_in,
                "summary": descriptor.summary,
                "resources": {
                    "complexity": resources.complexity,
                    "allocation": resources.allocation,
                    "outputBound": resources.output_bound
                },
                "example": example
            }))
        })
        .collect::<Result<Vec<_>, serde_json::Error>>()?;
    Ok(json!({
        "catalogVersion": CATALOG_VERSION,
        "timeZoneDatabaseVersion": TIME_ZONE_DATABASE_VERSION,
        "operators": operators
    }))
}

fn main() -> Result<(), Box<dyn Error>> {
    let output = serde_json::to_string_pretty(&catalog()?)?;
    let mut stdout = io::stdout().lock();
    stdout.write_all(output.as_bytes())?;
    stdout.write_all(b"\n")?;
    Ok(())
}
