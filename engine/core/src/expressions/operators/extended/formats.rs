use std::collections::BTreeMap;
use std::collections::HashSet as CollectionsHashSet;
use std::mem::take as MemTake;

use percent_encoding::percent_decode_str;
use quick_xml::Reader;
use quick_xml::XmlVersion;
use quick_xml::escape;
use quick_xml::events::Event;
use serde_json::{Map, Value};
use subtle::ConstantTimeEq;
use url::{Url, form_urlencoded};
use uuid::Uuid;
use xxhash_rust::xxh64::xxh64;

use crate::{EvaluationBudget, ExprError, JsonValue, OperatorId};
use flektor_contracts::domain::utils::{MAX_ARRAY_ITEMS, MAX_DEPTH};

const MAX_TABLE_BYTES: usize = 1024 * 1024;
const MAX_CSV_ROWS: usize = 1_000;
const MAX_CSV_COLUMNS: usize = 100;

struct FormatInput<'a> {
    id: OperatorId,
    value: &'a Value,
    budget: &'a EvaluationBudget,
}

pub(super) fn evaluate(
    id: OperatorId,
    raw: &Value,
    budget: &mut EvaluationBudget,
) -> Result<Value, ExprError> {
    match id {
        OperatorId::CsvParse
        | OperatorId::XmlParse
        | OperatorId::QueryParse
        | OperatorId::QueryBuild
        | OperatorId::UriParse
        | OperatorId::Crc32
        | OperatorId::Xxhash => evaluate_unary(id, unary_value(raw)?, budget),
        OperatorId::CsvFormat => csv_format(&FormatInput {
            id,
            value: raw,
            budget,
        }),
        OperatorId::UuidV5 | OperatorId::ConstantTimeEq => {
            let (left, right) = pair(raw)?;
            evaluate_pair(id, left, right, budget)
        }
        _ => Err(ExprError::UnknownOperator {
            operator: id.name().to_string(),
        }),
    }
}

pub(super) fn evaluate_unary(
    id: OperatorId,
    value: &Value,
    budget: &EvaluationBudget,
) -> Result<Value, ExprError> {
    let input = FormatInput { id, value, budget };
    match id {
        OperatorId::CsvParse => csv_parse(&input),
        OperatorId::XmlParse => xml_parse(&input),
        OperatorId::QueryParse => query_parse(&input),
        OperatorId::QueryBuild => query_build(&input),
        OperatorId::UriParse => uri_parse(&input),
        OperatorId::Crc32 | OperatorId::Xxhash => hash(&input),
        _ => Err(ExprError::UnknownOperator {
            operator: id.name().to_string(),
        }),
    }
}

pub(super) fn evaluate_pair(
    id: OperatorId,
    left: &Value,
    right: &Value,
    budget: &EvaluationBudget,
) -> Result<Value, ExprError> {
    match id {
        OperatorId::UuidV5 => {
            let namespace = left
                .as_str()
                .and_then(|value| Uuid::parse_str(value).ok())
                .ok_or_else(|| ExprError::msg("$uuidV5 namespace must be a UUID"))?;
            let name = right
                .as_str()
                .ok_or_else(|| ExprError::msg("$uuidV5 name must be text"))?;
            if name.len() > MAX_TABLE_BYTES {
                return Err(ExprError::msg("$uuidV5 name exceeds one MiB"));
            }
            let result = Uuid::new_v5(&namespace, name.as_bytes()).to_string();
            budget.ensure_output_bytes(result.len())?;
            Ok(Value::String(result))
        }
        OperatorId::ConstantTimeEq => {
            let left = left
                .as_str()
                .ok_or_else(|| ExprError::msg("$constantTimeEq requires strings"))?;
            let right = right
                .as_str()
                .ok_or_else(|| ExprError::msg("$constantTimeEq requires strings"))?;
            if left.len() > MAX_TABLE_BYTES || right.len() > MAX_TABLE_BYTES {
                return Err(ExprError::msg("$constantTimeEq input exceeds one MiB"));
            }
            Ok(Value::Bool(
                left.len() == right.len() && bool::from(left.as_bytes().ct_eq(right.as_bytes())),
            ))
        }
        _ => Err(ExprError::UnknownOperator {
            operator: id.name().to_string(),
        }),
    }
}

fn csv_parse(args: &FormatInput<'_>) -> Result<Value, ExprError> {
    let value = args.value;
    let budget = args.budget;
    let input = value
        .as_str()
        .ok_or_else(|| ExprError::msg("$csvParse requires text"))?;
    if input.len() > MAX_TABLE_BYTES {
        return Err(ExprError::msg("$csvParse input exceeds one MiB"));
    }
    let rows = parse_csv(input)?;
    let Some(headers) = rows.first() else {
        return Err(ExprError::msg("$csvParse requires a header row"));
    };
    if headers.is_empty() || headers.len() > MAX_CSV_COLUMNS {
        return Err(ExprError::msg("$csvParse column count is invalid"));
    }
    let mut unique = CollectionsHashSet::with_capacity(headers.len());
    if headers
        .iter()
        .any(|header| header.is_empty() || !unique.insert(header.clone()))
    {
        return Err(ExprError::msg(
            "$csvParse headers must be unique and non-empty",
        ));
    }
    if rows.len().saturating_sub(1) > MAX_CSV_ROWS {
        return Err(ExprError::CollectionTooLarge {
            operator: "$csvParse".into(),
            items: rows.len().saturating_sub(1),
            limit: MAX_CSV_ROWS,
        });
    }
    let mut output = Vec::with_capacity(rows.len().saturating_sub(1));
    let mut output_bytes = 2usize;
    for row in rows.iter().skip(1) {
        if row.len() != headers.len() {
            return Err(ExprError::msg(
                "$csvParse row width differs from its header",
            ));
        }
        let mut object = Map::new();
        for (header, value) in headers.iter().zip(row) {
            object.insert(header.clone(), Value::String(value.clone()));
        }
        let value = Value::Object(object);
        budget.ensure_output_array_append(&mut output_bytes, output.is_empty(), &value)?;
        output.push(value);
    }
    Ok(Value::Array(output))
}

fn parse_csv(input: &str) -> Result<Vec<Vec<String>>, ExprError> {
    let mut rows = Vec::new();
    let mut row = Vec::new();
    let mut field = String::new();
    let mut quoted = false;
    let mut closed_quote = false;
    let mut characters = input.chars().peekable();
    while let Some(character) = characters.next() {
        if quoted {
            match character {
                '"' if characters.peek() == Some(&'"') => {
                    characters.next();
                    field.push('"');
                }
                '"' => {
                    quoted = false;
                    closed_quote = true;
                }
                value => field.push(value),
            }
            continue;
        }
        if closed_quote && !matches!(character, ',' | '\r' | '\n') {
            return Err(ExprError::msg("$csvParse has text after a closing quote"));
        }
        match character {
            '"' if field.is_empty() && !closed_quote => quoted = true,
            '"' => {
                return Err(ExprError::msg(
                    "$csvParse quote appears inside an unquoted field",
                ));
            }
            ',' => {
                push_csv_field(&mut row, &mut field)?;
                closed_quote = false;
            }
            '\r' | '\n' => {
                if character == '\r' && characters.peek() == Some(&'\n') {
                    characters.next();
                }
                push_csv_field(&mut row, &mut field)?;
                closed_quote = false;
                push_csv_row(&mut rows, &mut row)?;
            }
            value => field.push(value),
        }
    }
    if quoted {
        return Err(ExprError::msg("$csvParse has an unclosed quoted field"));
    }
    if !field.is_empty() || !row.is_empty() || closed_quote {
        push_csv_field(&mut row, &mut field)?;
        push_csv_row(&mut rows, &mut row)?;
    }
    Ok(rows)
}

fn push_csv_field(row: &mut Vec<String>, field: &mut String) -> Result<(), ExprError> {
    if row.len() == MAX_CSV_COLUMNS {
        return Err(ExprError::CollectionTooLarge {
            operator: "$csvParse".into(),
            items: row.len() + 1,
            limit: MAX_CSV_COLUMNS,
        });
    }
    row.push(MemTake(field));
    Ok(())
}

fn push_csv_row(rows: &mut Vec<Vec<String>>, row: &mut Vec<String>) -> Result<(), ExprError> {
    if rows.len() == MAX_CSV_ROWS + 1 {
        return Err(ExprError::CollectionTooLarge {
            operator: "$csvParse".into(),
            items: rows.len(),
            limit: MAX_CSV_ROWS,
        });
    }
    rows.push(MemTake(row));
    Ok(())
}

fn csv_format(args: &FormatInput<'_>) -> Result<Value, ExprError> {
    let raw = args.value;
    let budget = args.budget;
    let object = raw
        .as_object()
        .ok_or_else(|| ExprError::msg("$csvFormat requires an object"))?;
    let columns = object
        .get("columns")
        .and_then(Value::as_array)
        .ok_or_else(|| ExprError::msg("$csvFormat columns must be an array"))?;
    let rows = object
        .get("rows")
        .and_then(Value::as_array)
        .ok_or_else(|| ExprError::msg("$csvFormat rows must be an array"))?;
    if columns.is_empty() || columns.len() > MAX_CSV_COLUMNS || rows.len() > MAX_CSV_ROWS {
        return Err(ExprError::msg(
            "$csvFormat table dimensions are out of bounds",
        ));
    }
    let mut headers = Vec::with_capacity(columns.len());
    let mut unique = CollectionsHashSet::with_capacity(columns.len());
    for column in columns {
        let column = column
            .as_str()
            .filter(|column| !column.is_empty())
            .ok_or_else(|| ExprError::msg("$csvFormat columns must be non-empty strings"))?;
        if !unique.insert(column.to_string()) {
            return Err(ExprError::msg("$csvFormat columns must be unique"));
        }
        headers.push(column);
    }
    let mut output = String::new();
    write_csv_row(&mut output, headers.iter().copied(), budget)?;
    for row in rows {
        let row = row
            .as_object()
            .ok_or_else(|| ExprError::msg("$csvFormat rows must contain objects"))?;
        let values = headers
            .iter()
            .map(|header| row.get(*header).map(value_text).transpose())
            .collect::<Result<Vec<_>, _>>()?;
        let values = headers
            .iter()
            .zip(values)
            .map(|(_, value)| value.unwrap_or_default());
        write_csv_row(&mut output, values, budget)?;
    }
    Ok(Value::String(output))
}

fn write_csv_row<I, S>(
    output: &mut String,
    fields: I,
    budget: &EvaluationBudget,
) -> Result<(), ExprError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    for (index, field) in fields.into_iter().enumerate() {
        let field = field.as_ref();
        if index > 0 {
            append_checked(output, ",", budget)?;
        }
        let must_quote = field.contains([',', '"', '\r', '\n']);
        if must_quote {
            append_checked(output, "\"", budget)?;
            for part in field.split_inclusive('"') {
                if let Some((prefix, quote_and_rest)) = part.split_once('"') {
                    append_checked(output, prefix, budget)?;
                    append_checked(output, "\"\"", budget)?;
                    append_checked(output, quote_and_rest, budget)?;
                } else {
                    append_checked(output, part, budget)?;
                }
            }
            append_checked(output, "\"", budget)?;
        } else {
            append_checked(output, field, budget)?;
        }
    }
    append_checked(output, "\r\n", budget)
}

fn value_text(value: &Value) -> Result<String, ExprError> {
    match value {
        Value::String(text) if text.len() <= MAX_TABLE_BYTES => Ok(text.clone()),
        Value::String(_) => Err(ExprError::msg("table value exceeds one MiB")),
        value => {
            if EvaluationBudget::serialized_size(value)? > MAX_TABLE_BYTES {
                return Err(ExprError::msg("table value exceeds one MiB"));
            }
            serde_json::to_string(&JsonValue::canonicalize_json(value))
                .map_err(|_| ExprError::msg("table value serialization failed"))
        }
    }
}

fn xml_parse(args: &FormatInput<'_>) -> Result<Value, ExprError> {
    let value = args.value;
    let budget = args.budget;
    let input = value
        .as_str()
        .ok_or_else(|| ExprError::msg("$xmlParse requires text"))?;
    if input.len() > MAX_TABLE_BYTES {
        return Err(ExprError::msg("$xmlParse input exceeds one MiB"));
    }
    let mut reader = Reader::from_str(input);
    reader.config_mut().trim_text(false);
    reader.config_mut().check_end_names = true;
    let mut stack = Vec::new();
    let mut root = None;
    let mut item_count = 0usize;
    let mut xml_version = XmlVersion::default();
    loop {
        match reader.read_event() {
            Ok(Event::Decl(declaration)) => {
                xml_version = declaration
                    .xml_version()
                    .map_err(|_| ExprError::msg("$xmlParse declaration is invalid"))?;
            }
            Ok(Event::Start(element)) => {
                if stack.len() >= MAX_DEPTH {
                    return Err(ExprError::msg("$xmlParse exceeds the maximum XML depth"));
                }
                let name = element.name().as_ref().to_string();
                let mut node = XmlNode::new(name);
                count_xml_items(&mut item_count, 1)?;
                for attribute in element.attributes() {
                    let attribute =
                        attribute.map_err(|_| ExprError::msg("$xmlParse attribute is invalid"))?;
                    let key = attribute.key.as_ref();
                    let value = attribute
                        .normalized_value(xml_version)
                        .map_err(|_| ExprError::msg("$xmlParse attribute value is invalid"))?;
                    count_xml_items(&mut item_count, 1)?;
                    node.attributes
                        .insert(format!("@{key}"), Value::String(value.into_owned()));
                }
                stack.push(node);
            }
            Ok(Event::Empty(element)) => {
                let name = element.name().as_ref().to_string();
                let mut node = XmlNode::new(name);
                count_xml_items(&mut item_count, 1)?;
                for attribute in element.attributes() {
                    let attribute =
                        attribute.map_err(|_| ExprError::msg("$xmlParse attribute is invalid"))?;
                    let key = attribute.key.as_ref();
                    let value = attribute
                        .normalized_value(xml_version)
                        .map_err(|_| ExprError::msg("$xmlParse attribute value is invalid"))?;
                    count_xml_items(&mut item_count, 1)?;
                    node.attributes
                        .insert(format!("@{key}"), Value::String(value.into_owned()));
                }
                attach_xml_node(node, &mut stack, &mut root)?;
            }
            Ok(Event::Text(text)) => {
                let decoded = text.xml_content(xml_version);
                let unescaped = escape::unescape(&decoded)
                    .map_err(|_| ExprError::msg("$xmlParse entity reference is invalid"))?;
                if let Some(node) = stack.last_mut() {
                    node.text.push_str(&unescaped);
                } else if !unescaped.trim().is_empty() {
                    return Err(ExprError::msg(
                        "$xmlParse has text outside the document element",
                    ));
                }
            }
            Ok(Event::CData(text)) => {
                let decoded = text.xml_content(xml_version);
                if let Some(node) = stack.last_mut() {
                    node.text.push_str(&decoded);
                }
            }
            Ok(Event::End(_)) => {
                let node = stack
                    .pop()
                    .ok_or_else(|| ExprError::msg("$xmlParse has an unexpected closing element"))?;
                attach_xml_node(node, &mut stack, &mut root)?;
            }
            Ok(Event::DocType(_)) => {
                return Err(ExprError::msg("$xmlParse does not allow DTDs"));
            }
            Ok(Event::Eof) => break,
            Ok(Event::Comment(_) | Event::PI(_)) => {}
            Ok(Event::GeneralRef(reference)) => {
                if stack.is_empty() {
                    return Err(ExprError::msg(
                        "$xmlParse has an entity reference outside the document element",
                    ));
                }
                let decoded = if let Some(character) = reference
                    .resolve_char_ref()
                    .map_err(|_| ExprError::msg("$xmlParse character reference is invalid"))?
                {
                    if !is_xml_character(character) {
                        return Err(ExprError::msg("$xmlParse character reference is invalid"));
                    }
                    character.to_string()
                } else {
                    match reference.as_ref() {
                        "amp" => "&".to_string(),
                        "lt" => "<".to_string(),
                        "gt" => ">".to_string(),
                        "apos" => "'".to_string(),
                        "quot" => "\"".to_string(),
                        _ => {
                            return Err(ExprError::msg(
                                "$xmlParse allows only predefined XML entities",
                            ));
                        }
                    }
                };
                if let Some(node) = stack.last_mut() {
                    node.text.push_str(&decoded);
                } else if !decoded.trim().is_empty() {
                    return Err(ExprError::msg(
                        "$xmlParse has text outside the document element",
                    ));
                }
            }
            Err(_) => return Err(ExprError::msg("$xmlParse XML is malformed")),
        }
    }
    if !stack.is_empty() {
        return Err(ExprError::msg("$xmlParse has an unclosed element"));
    }
    let root = root.ok_or_else(|| ExprError::msg("$xmlParse requires one document element"))?;
    let mut output = Map::new();
    output.insert(root.name.clone(), root.into_value());
    let result = Value::Object(output);
    budget.ensure_output_size(&result)?;
    Ok(result)
}

fn count_xml_items(count: &mut usize, additional: usize) -> Result<(), ExprError> {
    let next = count
        .checked_add(additional)
        .ok_or(ExprError::OutputSizeOverflow)?;
    if next > MAX_ARRAY_ITEMS {
        return Err(ExprError::CollectionTooLarge {
            operator: "$xmlParse".into(),
            items: next,
            limit: MAX_ARRAY_ITEMS,
        });
    }
    *count = next;
    Ok(())
}

fn is_xml_character(character: char) -> bool {
    matches!(character, '\u{0009}' | '\u{000a}' | '\u{000d}')
        || ('\u{0020}'..='\u{d7ff}').contains(&character)
        || ('\u{e000}'..='\u{fffd}').contains(&character)
        || ('\u{10000}'..='\u{10ffff}').contains(&character)
}

struct XmlNode {
    name: String,
    attributes: Map<String, Value>,
    text: String,
    children: Vec<XmlNode>,
}

impl XmlNode {
    fn new(name: String) -> Self {
        Self {
            name,
            attributes: Map::new(),
            text: String::new(),
            children: Vec::new(),
        }
    }

    fn into_value(self) -> Value {
        let mut fields = self.attributes;
        for child in self.children {
            let name = child.name.clone();
            let value = child.into_value();
            match fields.get_mut(&name) {
                Some(Value::Array(values)) => values.push(value),
                Some(existing) => {
                    *existing = Value::Array(vec![existing.clone(), value]);
                }
                None => {
                    fields.insert(name, value);
                }
            }
        }
        if !self.text.is_empty() {
            fields.insert("#text".into(), Value::String(self.text));
        }
        Value::Object(fields)
    }
}

fn attach_xml_node(
    node: XmlNode,
    stack: &mut [XmlNode],
    root: &mut Option<XmlNode>,
) -> Result<(), ExprError> {
    if let Some(parent) = stack.last_mut() {
        parent.children.push(node);
    } else if root.is_none() {
        *root = Some(node);
    } else {
        return Err(ExprError::msg("$xmlParse requires one document element"));
    }
    Ok(())
}

fn query_parse(args: &FormatInput<'_>) -> Result<Value, ExprError> {
    let value = args.value;
    let budget = args.budget;
    let input = value
        .as_str()
        .ok_or_else(|| ExprError::msg("$queryParse requires text"))?;
    if input.len() > MAX_TABLE_BYTES {
        return Err(ExprError::msg("$queryParse input exceeds one MiB"));
    }
    let query = input.strip_prefix('?').unwrap_or(input);
    let mut values: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut pair_count = 0usize;
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        pair_count += 1;
        if pair_count > MAX_ARRAY_ITEMS {
            return Err(ExprError::CollectionTooLarge {
                operator: "$queryParse".into(),
                items: pair_count,
                limit: MAX_ARRAY_ITEMS,
            });
        }
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        let key = decode_form_component(key)?;
        let value = decode_form_component(value)?;
        values.entry(key).or_default().push(value);
        if values.len() > MAX_ARRAY_ITEMS {
            return Err(ExprError::CollectionTooLarge {
                operator: "$queryParse".into(),
                items: values.len(),
                limit: MAX_ARRAY_ITEMS,
            });
        }
    }
    let mut output = Map::new();
    for (key, values) in values {
        let value = if values.len() == 1 {
            Value::String(values.into_iter().next().unwrap_or_default())
        } else {
            Value::Array(values.into_iter().map(Value::String).collect())
        };
        output.insert(key, value);
    }
    let result = Value::Object(output);
    budget.ensure_output_size(&result)?;
    Ok(result)
}

fn query_build(args: &FormatInput<'_>) -> Result<Value, ExprError> {
    let value = args.value;
    let budget = args.budget;
    let object = value
        .as_object()
        .ok_or_else(|| ExprError::msg("$queryBuild requires an object"))?;
    if object.len() > MAX_ARRAY_ITEMS {
        return Err(ExprError::CollectionTooLarge {
            operator: "$queryBuild".into(),
            items: object.len(),
            limit: MAX_ARRAY_ITEMS,
        });
    }
    let mut serializer = form_urlencoded::Serializer::new(String::new());
    let mut pair_count = 0usize;
    let mut output_bytes = 0usize;
    for (key, value) in object {
        match value {
            Value::Array(values) => {
                for value in values {
                    append_query_pair(
                        &mut serializer,
                        key,
                        value,
                        &mut pair_count,
                        &mut output_bytes,
                        budget,
                    )?;
                }
            }
            value => {
                append_query_pair(
                    &mut serializer,
                    key,
                    value,
                    &mut pair_count,
                    &mut output_bytes,
                    budget,
                )?;
            }
        }
    }
    let query = serializer.finish();
    budget.ensure_output_bytes(query.len())?;
    Ok(Value::String(query))
}

fn uri_parse(args: &FormatInput<'_>) -> Result<Value, ExprError> {
    let value = args.value;
    let budget = args.budget;
    let input = value
        .as_str()
        .ok_or_else(|| ExprError::msg("$uriParse requires text"))?;
    if input.len() > MAX_TABLE_BYTES {
        return Err(ExprError::msg("$uriParse input exceeds one MiB"));
    }
    let uri =
        Url::parse(input).map_err(|_| ExprError::msg("$uriParse requires an absolute URI"))?;
    if !uri.username().is_empty() || uri.password().is_some() {
        return Err(ExprError::msg("$uriParse does not return URI credentials"));
    }
    let mut output = Map::new();
    output.insert("scheme".into(), Value::String(uri.scheme().into()));
    output.insert(
        "host".into(),
        uri.host_str()
            .map_or(Value::Null, |host| Value::String(host.into())),
    );
    output.insert("port".into(), uri.port().map_or(Value::Null, Value::from));
    output.insert("path".into(), Value::String(uri.path().into()));
    output.insert(
        "query".into(),
        uri.query()
            .map_or(Value::Null, |query| Value::String(query.into())),
    );
    output.insert(
        "fragment".into(),
        uri.fragment()
            .map_or(Value::Null, |fragment| Value::String(fragment.into())),
    );
    let result = Value::Object(output);
    budget.ensure_output_size(&result)?;
    Ok(result)
}

fn hash(args: &FormatInput<'_>) -> Result<Value, ExprError> {
    let value = args.value;
    let id = args.id;
    let budget = args.budget;
    check_format_json_bounds(value, id, 0)?;
    if EvaluationBudget::serialized_size(value)? > MAX_TABLE_BYTES {
        return Err(ExprError::msg("hash input exceeds one MiB"));
    }
    let canonical = JsonValue::canonicalize_json(value);
    let bytes = serde_json::to_vec(&canonical)
        .map_err(|_| ExprError::msg("canonical hash input serialization failed"))?;
    if bytes.len() > MAX_TABLE_BYTES {
        return Err(ExprError::msg("hash input exceeds one MiB"));
    }
    let output = match id {
        OperatorId::Crc32 => format!("{:08x}", crc32fast::hash(&bytes)),
        OperatorId::Xxhash => format!("{:016x}", xxh64(&bytes, 0)),
        _ => {
            return Err(ExprError::UnknownOperator {
                operator: id.name().into(),
            });
        }
    };
    budget.ensure_output_bytes(output.len())?;
    Ok(Value::String(output))
}

fn append_checked(
    output: &mut String,
    addition: &str,
    budget: &EvaluationBudget,
) -> Result<(), ExprError> {
    let length = output
        .len()
        .checked_add(addition.len())
        .ok_or(ExprError::OutputSizeOverflow)?;
    if length > MAX_TABLE_BYTES {
        return Err(ExprError::msg("table output exceeds one MiB"));
    }
    budget.ensure_output_bytes(length)?;
    output.push_str(addition);
    Ok(())
}

fn decode_form_component(value: &str) -> Result<String, ExprError> {
    let bytes = value.as_bytes();
    let mut index = 0usize;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if index + 2 >= bytes.len()
                || !bytes[index + 1].is_ascii_hexdigit()
                || !bytes[index + 2].is_ascii_hexdigit()
            {
                return Err(ExprError::msg("query string contains an invalid escape"));
            }
            index += 3;
        } else {
            index += 1;
        }
    }
    let value = value.replace('+', " ");
    percent_decode_str(&value)
        .decode_utf8()
        .map(|value| value.into_owned())
        .map_err(|_| ExprError::msg("query string contains invalid UTF-8"))
}

fn append_query_pair(
    serializer: &mut form_urlencoded::Serializer<'_, String>,
    key: &str,
    value: &Value,
    pair_count: &mut usize,
    output_bytes: &mut usize,
    budget: &EvaluationBudget,
) -> Result<(), ExprError> {
    *pair_count = pair_count
        .checked_add(1)
        .ok_or(ExprError::OutputSizeOverflow)?;
    if *pair_count > MAX_ARRAY_ITEMS {
        return Err(ExprError::CollectionTooLarge {
            operator: "$queryBuild".into(),
            items: *pair_count,
            limit: MAX_ARRAY_ITEMS,
        });
    }
    let value = value_text(value)?;
    let separator_bytes = usize::from(*pair_count > 1);
    *output_bytes = output_bytes
        .checked_add(separator_bytes)
        .and_then(|bytes| bytes.checked_add(form_component_length(key)))
        .and_then(|bytes| bytes.checked_add(1))
        .and_then(|bytes| bytes.checked_add(form_component_length(&value)))
        .ok_or(ExprError::OutputSizeOverflow)?;
    if *output_bytes > MAX_TABLE_BYTES {
        return Err(ExprError::msg("$queryBuild output exceeds one MiB"));
    }
    budget.ensure_output_bytes(*output_bytes)?;
    serializer.append_pair(key, &value);
    Ok(())
}

fn form_component_length(value: &str) -> usize {
    value.bytes().fold(0usize, |length, byte| {
        length.saturating_add(
            if byte == b' '
                || byte.is_ascii_alphanumeric()
                || matches!(byte, b'*' | b'-' | b'.' | b'_')
            {
                1
            } else {
                3
            },
        )
    })
}

fn check_format_json_bounds(
    value: &Value,
    operator: OperatorId,
    depth: usize,
) -> Result<(), ExprError> {
    if depth > MAX_DEPTH {
        return Err(ExprError::msg(format!(
            "{} exceeds the maximum JSON depth",
            operator.name()
        )));
    }
    match value {
        Value::Array(items) => {
            if items.len() > MAX_ARRAY_ITEMS {
                return Err(ExprError::CollectionTooLarge {
                    operator: operator.name().into(),
                    items: items.len(),
                    limit: MAX_ARRAY_ITEMS,
                });
            }
            for item in items {
                check_format_json_bounds(item, operator, depth + 1)?;
            }
        }
        Value::Object(fields) => {
            if fields.len() > MAX_ARRAY_ITEMS {
                return Err(ExprError::CollectionTooLarge {
                    operator: operator.name().into(),
                    items: fields.len(),
                    limit: MAX_ARRAY_ITEMS,
                });
            }
            for value in fields.values() {
                check_format_json_bounds(value, operator, depth + 1)?;
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
    Ok(())
}

fn unary_value(raw: &Value) -> Result<&Value, ExprError> {
    match raw {
        Value::Array(values) if values.len() == 1 => Ok(&values[0]),
        _ => Err(ExprError::msg("operator requires one argument")),
    }
}

fn pair(raw: &Value) -> Result<(&Value, &Value), ExprError> {
    match raw.as_array().map(Vec::as_slice) {
        Some([left, right]) => Ok((left, right)),
        _ => Err(ExprError::msg("operator requires two arguments")),
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use serde_json::{Value, json};

    use super::{FormatInput, csv_format, csv_parse, query_build, query_parse, xml_parse};
    use crate::{EvaluationBudget, EvaluationLimits, OperatorId};

    fn budget() -> EvaluationBudget {
        EvaluationBudget::new(EvaluationLimits::default()).expect("budget")
    }

    fn input<'a>(
        id: OperatorId,
        value: &'a Value,
        budget: &'a EvaluationBudget,
    ) -> FormatInput<'a> {
        FormatInput { id, value, budget }
    }

    #[test]
    fn csv_and_query_round_trip_bounded_values() {
        assert_eq!(
            csv_parse(&input(
                OperatorId::CsvParse,
                &json!("name,note\r\nAda,\"hello, world\""),
                &budget(),
            ),)
            .expect("csv"),
            json!([{"name":"Ada","note":"hello, world"}])
        );
        let query = query_build(&input(
            OperatorId::QueryBuild,
            &json!({"q":"a b","tag":["one","two"]}),
            &budget(),
        ))
        .expect("build");
        assert_eq!(
            query_parse(&input(OperatorId::QueryParse, &query, &budget())).expect("parse"),
            json!({"q":"a b","tag":["one","two"]})
        );
        assert!(query_parse(&input(OperatorId::QueryParse, &json!("a=%G1"), &budget())).is_err());
        assert_eq!(
            csv_format(&input(
                OperatorId::CsvFormat,
                &json!({"columns":["name","note"],"rows":[{"name":"Ada","note":"a,b"}]}),
                &budget(),
            ),)
            .expect("format CSV"),
            json!("name,note\r\nAda,\"a,b\"\r\n")
        );
    }

    #[test]
    fn xml_uses_attributes_text_and_repeated_child_arrays() {
        assert_eq!(
            xml_parse(&input(
                OperatorId::XmlParse,
                &json!("<root id=\"1\"><item>a</item><item>b</item></root>"),
                &budget(),
            ))
            .expect("xml"),
            json!({"root":{"@id":"1","item":[{"#text":"a"},{"#text":"b"}]}})
        );
        assert_eq!(
            xml_parse(&input(
                OperatorId::XmlParse,
                &json!("<root>a&amp;b&#65;</root>"),
                &budget(),
            ))
            .expect("XML entities"),
            json!({"root":{"#text":"a&bA"}})
        );
        assert!(
            xml_parse(&input(
                OperatorId::XmlParse,
                &json!("<!DOCTYPE x [<!ENTITY e SYSTEM 'file:///etc/passwd'>]><x/>"),
                &budget(),
            ))
            .is_err()
        );
    }

    proptest! {
        #[test]
        fn csv_format_and_parse_round_trip_unicode_cells(
            cells in prop::collection::vec(prop::collection::vec(any::<char>(), 0..48), 0..24),
        ) {
            let cells = cells
                .into_iter()
                .map(|characters| characters.into_iter().collect::<String>())
                .collect::<Vec<_>>();
            let rows = cells
                .iter()
                .map(|cell| json!({"value": cell}))
                .collect::<Vec<_>>();
            let raw = json!({"columns": ["value"], "rows": rows});
            let formatted = csv_format(&input(OperatorId::CsvFormat, &raw, &budget()))
                .expect("CSV formats");
            let parsed = csv_parse(&input(OperatorId::CsvParse, &formatted, &budget()))
                .expect("formatted CSV parses");
            prop_assert_eq!(parsed, json!(rows));
        }
    }
}
