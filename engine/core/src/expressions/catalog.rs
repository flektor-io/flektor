use std::borrow::Cow;

/// Lookup and introspection API for the deterministic expression operator catalog.
pub struct OperatorCatalog;

#[cfg(feature = "decimal")]
/// Operator catalog version when decimal operators are enabled.
pub const CATALOG_VERSION: u32 = 9;
#[cfg(not(feature = "decimal"))]
/// Operator catalog version without decimal operators.
pub const CATALOG_VERSION: u32 = 9;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Input shape accepted by an expression operator.
#[allow(missing_docs)]
pub enum OperatorShape {
    /// One positional operand.
    Unary,
    /// A fixed-length positional array.
    FixedArray(usize),
    /// A positional array with variable length.
    VariadicArray,
    /// An object with declared required and optional fields.
    Object {
        required: &'static [&'static str],
        optional: &'static [&'static str],
    },
    /// Aggregate input selected from a collection.
    Aggregate,
    /// Formula input whose expression determines operand layout.
    Formula,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Result category reported by the expression operator catalog.
pub enum ResultKind {
    /// Boolean JSON value.
    Boolean,
    /// Numeric JSON value.
    Number,
    /// Text JSON value.
    Text,
    /// Array JSON value.
    Collection,
    /// Object JSON value.
    Object,
    /// Result category depends on the operator input.
    Any,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Declared field name and value category for an object-shaped operator.
#[allow(missing_docs)]
pub struct FieldDescriptor {
    pub name: &'static str,
    pub kind: ResultKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Complexity, allocation, and output-bound notes for an operator.
#[allow(missing_docs)]
pub struct OperatorResourceProfile {
    pub complexity: &'static str,
    pub allocation: &'static str,
    pub output_bound: &'static str,
}

const fn field(name: &'static str, kind: ResultKind) -> FieldDescriptor {
    FieldDescriptor { name, kind }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Stable metadata describing one expression operator's accepted and produced values.
#[allow(missing_docs)]
pub struct OperatorDescriptor {
    pub id: OperatorId,
    pub name: &'static str,
    pub shape: OperatorShape,
    pub result: ResultKind,
    pub argument_kinds: &'static [ResultKind],
    pub fields: &'static [FieldDescriptor],
    pub pure: bool,
    pub introduced_in: u32,
    pub summary: &'static str,
    pub example: &'static str,
}

impl OperatorDescriptor {
    /// Returns fixed arity where the operator shape declares one.
    pub const fn arity(&self) -> Option<usize> {
        match self.shape {
            OperatorShape::Unary => Some(1),
            OperatorShape::FixedArray(len) => Some(len),
            OperatorShape::VariadicArray
            | OperatorShape::Object { .. }
            | OperatorShape::Aggregate
            | OperatorShape::Formula => None,
        }
    }

    /// Returns documented cost and output bounds for this operator.
    pub fn resource_profile(&self) -> OperatorResourceProfile {
        let complexity = match self.name {
            "$regexMatch" | "$regexTest" => "O(pattern × text); pattern ≤ 4 KiB, text ≤ 1 MiB",
            "$sort" | "$sortBy" => "O(n log n)",
            "$in" | "$includes" | "$indexOf" => "O(n)",
            "$addBusinessDays" => "O(h log h + log d log h); holidays ≤ 10,000",
            "$union" | "$intersect" | "$difference" => "expected O(n + m); canonical-value index",
            "$uniqueBy" | "$partition" | "$chunk" | "$zip" | "$range" | "$sumBy" | "$avgBy"
            | "$minBy" | "$maxBy" | "$reduce" | "$median" | "$percentile" | "$variance"
            | "$stddev" | "$mode" | "$mapValues" | "$mapKeys" | "$omit" | "$set" | "$mergeDeep"
            | "$rename" | "$flattenObject" | "$unflatten" | "$diff" | "$switch" | "$xor"
            | "$default" | "$weightedPick" => "O(n) in bounded input size",
            "$groupBy" | "$countBy" | "$keyBy" | "$map" | "$filter" | "$find" | "$some"
            | "$every" | "$flatMap" | "$flatten" | "$concatArrays" | "$take" | "$drop"
            | "$reverse" | "$first" | "$last" | "$nth" | "$keys" | "$values" | "$entries"
            | "$fromEntries" | "$distinct" | "$slice" | "$pick" | "$merge" | "$length"
            | "$count" | "$sum" | "$avg" | "$min" | "$max" => "O(n)",
            "$concat" | "$join" | "$upper" | "$lower" | "$replace" | "$contains" | "$substring"
            | "$substringBytes" | "$left" | "$leftBytes" | "$right" | "$rightBytes" | "$trim"
            | "$trimStart" | "$trimEnd" | "$split" | "$startsWith" | "$endsWith" | "$urlEncode"
            | "$urlEncodePath" | "$urlDecode" | "$urlDecodePath" | "$hexEncode" | "$hexDecode"
            | "$base64Encode" | "$base64Decode" | "$jsonParse" | "$jsonStringify" | "$sha256"
            | "$sha512" | "$sha3_256" | "$blake3" | "$hmac" | "$hashBucket" | "$padStart"
            | "$padEnd" | "$repeat" | "$lengthBytes" | "$lengthGraphemes" | "$normalize"
            | "$mask" | "$capitalize" | "$truncate" | "$slugify" | "$regexMatchAll"
            | "$regexReplace" | "$regexSplit" | "$formatNumber" | "$parseNumber" | "$percent"
            | "$ratio" | "$pow" | "$sqrt" | "$gcd" | "$lcm" | "$bitAnd" | "$bitOr" | "$bitXor"
            | "$bitNot" | "$shiftLeft" | "$shiftRight" | "$queryParse" | "$queryBuild"
            | "$uriParse" | "$uuidV5" | "$crc32" | "$xxhash" | "$constantTimeEq" | "$csvParse"
            | "$csvFormat" | "$xmlParse" => "O(n)",
            _ => "O(1)",
        };
        let allocation = match self.name {
            "$regexMatch" | "$regexTest" => {
                "bounded compiled-pattern cache; match result is bounded"
            }
            "$sort" | "$sortBy" => "scratch vector and bounded result array; no per-key allocation",
            "$groupBy" | "$countBy" | "$keyBy" => "bounded key index and result map",
            "$union" | "$intersect" | "$difference" | "$uniqueBy" => {
                "canonical-value index and bounded result array"
            }
            "$median" | "$percentile" | "$variance" | "$stddev" | "$mode" => {
                "bounded numeric scratch vector and one result value"
            }
            "$template" => "bounded compiled placeholder plan and output buffer",
            "$csvParse" | "$csvFormat" | "$xmlParse" | "$queryParse" | "$queryBuild"
            | "$uriParse" => "bounded parser or formatter buffer and result value",
            "$mapValues" | "$mapKeys" | "$partition" | "$reduce" => {
                "bounded result container and per-item evaluation state"
            }
            "$in" => "literal plan: bounded hash index; dynamic input: scan",
            "$weightedPick" => "canonical byte buffer, bounded choice scan, and selected value",
            "$sha256" | "$sha512" | "$sha3_256" | "$blake3" | "$hmac" | "$hashBucket" => {
                "canonical byte buffer and bounded digest result"
            }
            "$dateCompare" | "$timeBetween" | "$timeCompare" | "$dayOfWeek" | "$daysInMonth"
            | "$isLeapYear" | "$isoWeek" | "$dateDiff" | "$timeDiff" | "$timeToEpoch" => {
                "no result buffer"
            }
            "$timeParse" | "$timeFormat" | "$timeAdd" | "$timeTruncate" | "$toZone"
            | "$dateAddMonths" | "$dateAddYears" | "$startOfMonth" | "$endOfMonth"
            | "$epochToTime" => "one bounded result value",
            "$addBusinessDays" => "bounded holiday vector and one result value",
            "$isNull" | "$isEmpty" | "$isNumber" | "$isString" | "$isBool" | "$isArray"
            | "$isObject" | "$between" | "$startsWith" | "$endsWith" | "$contains" | "$some"
            | "$every" | "$has" => "no result buffer",
            "$add" | "$sub" | "$mul" | "$div" | "$mod" | "$neg" | "$abs" | "$sign" | "$round"
            | "$floor" | "$ceil" | "$trunc" | "$min2" | "$max2" | "$clamp" => {
                "one scalar result; integer arithmetic uses the stack-only path"
            }
            _ => "bounded result allocation",
        };
        let output_bound = match self.result {
            ResultKind::Boolean | ResultKind::Number => "one JSON scalar",
            ResultKind::Text => "active output-byte budget",
            ResultKind::Collection | ResultKind::Object => {
                "10,000 items or entries and active output-byte budget"
            }
            ResultKind::Any => "one source value and active output-byte budget",
        };
        OperatorResourceProfile {
            complexity,
            allocation,
            output_bound,
        }
    }
}

macro_rules! operator_catalog {
    ($( $(#[$attribute:meta])* $id:ident {
        name: $name:literal,
        shape: $shape:expr,
        result: $result:expr,
        arguments: $arguments:expr,
        fields: $fields:expr,
        pure: $pure:expr,
        introduced_in: $introduced_in:expr,
        summary: $summary:literal,
        example: $example:literal $(,)?
    }),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        #[doc = "Identifies an operator in the expression evaluation catalog."]
        pub enum OperatorId {
            $( $(#[$attribute])* #[doc = $summary] $id, )+
        }

        impl OperatorId {
            /// Returns the canonical operator name represented by this identifier.
            pub const fn name(self) -> &'static str {
                match self {
                    $( $(#[$attribute])* Self::$id => $name, )+
                }
            }
        }

        /// All operators available in the current catalog configuration.
        pub const OPERATORS: &[OperatorDescriptor] = &[
            $( $(#[$attribute])* OperatorDescriptor {
                id: OperatorId::$id,
                name: $name,
                shape: $shape,
                result: $result,
                argument_kinds: $arguments,
                fields: $fields,
                pure: $pure,
                introduced_in: $introduced_in,
                summary: $summary,
                example: $example,
            }, )+
        ];
    };
}

operator_catalog! {
    Abs {
        name: "$abs", shape: OperatorShape::Unary, result: ResultKind::Number,
        arguments: &[ResultKind::Number], fields: &[], pure: true, introduced_in: 3,
        summary: "Returns the absolute value of a number with checked overflow.",
        example: r#"{"$abs":[-3]}"#,
    },

    Add {
        name: "$add", shape: OperatorShape::FixedArray(2), result: ResultKind::Number,
        arguments: &[ResultKind::Number, ResultKind::Number], fields: &[], pure: true, introduced_in: 3,
        summary: "Adds two exact decimal numbers with checked overflow.",
        example: r#"{"$add":[1,2]}"#,
    },

    AddBusinessDays {
        name: "$addBusinessDays", shape: OperatorShape::Object { required: &["value", "days"], optional: &["holidays"] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Any), field("days", ResultKind::Number), field("holidays", ResultKind::Collection)], pure: true, introduced_in: 5,
        summary: "Adds business days, excluding weekends and an optional bounded holiday list.",
        example: r#"{"$addBusinessDays":{"value":"2025-01-03","days":1}}"#,
    },

    All {
        name: "$all", shape: OperatorShape::VariadicArray, result: ResultKind::Boolean,
        arguments: &[], fields: &[], pure: true, introduced_in: 2,
        summary: "Returns true when every value is truthy.",
        example: r#"{"$all":[true,1]}"#,
    },

    Any {
        name: "$any", shape: OperatorShape::VariadicArray, result: ResultKind::Boolean,
        arguments: &[], fields: &[], pure: true, introduced_in: 2,
        summary: "Returns true when at least one value is truthy.",
        example: r#"{"$any":[false,1]}"#,
    },

    Avg {
        name: "$avg", shape: OperatorShape::Aggregate, result: ResultKind::Number,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("where", ResultKind::Any), field("select", ResultKind::Any)], pure: true, introduced_in: 2,
        summary: "Returns the arithmetic mean of selected numeric values.",
        example: r#"{"$avg":{"from":[2,4]}}"#,
    },

    AvgBy {
        name: "$avgBy", shape: OperatorShape::Object { required: &["from", "select"], optional: &["where"] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("select", ResultKind::Any), field("where", ResultKind::Any)], pure: true, introduced_in: 6,
        summary: "Returns the exact average of a projected numeric selection.",
        example: r#"{"$avgBy":{"from":[2,4],"select":"@item"}}"#,
    },
    Base64Decode {
        name: "$base64Decode", shape: OperatorShape::Object { required: &["value"], optional: &["variant", "padding"] }, result: ResultKind::Collection,
        arguments: &[], fields: &[field("value", ResultKind::Text), field("variant", ResultKind::Text), field("padding", ResultKind::Boolean)], pure: true, introduced_in: 3,
        summary: "Decodes standard or URL-safe base64 into a bounded byte array.",
        example: r#"{"$base64Decode":{"value":"SGk="}}"#,
    },

    Base64Encode {
        name: "$base64Encode", shape: OperatorShape::Object { required: &["value"], optional: &["variant", "padding"] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Any), field("variant", ResultKind::Text), field("padding", ResultKind::Boolean)], pure: true, introduced_in: 3,
        summary: "Encodes UTF-8 text or a byte array as standard or URL-safe base64.",
        example: r#"{"$base64Encode":{"value":"Hi"}}"#,
    },

    Between {
        name: "$between", shape: OperatorShape::FixedArray(3), result: ResultKind::Boolean,
        arguments: &[ResultKind::Any, ResultKind::Any, ResultKind::Any], fields: &[], pure: true, introduced_in: 3,
        summary: "Checks whether a value is between two typed-order bounds, inclusive.",
        example: r#"{"$between":[2,1,3]}"#,
    },

    BitAnd {
        name: "$bitAnd", shape: OperatorShape::FixedArray(2), result: ResultKind::Number,
        arguments: &[ResultKind::Number, ResultKind::Number], fields: &[], pure: true, introduced_in: 6,
        summary: "Applies signed 64-bit AND to two integers.",
        example: r#"{"$bitAnd":[6,3]}"#,
    },
    BitNot {
        name: "$bitNot", shape: OperatorShape::Unary, result: ResultKind::Number,
        arguments: &[ResultKind::Number], fields: &[], pure: true, introduced_in: 6,
        summary: "Applies signed 64-bit NOT to an integer.",
        example: r#"{"$bitNot":[1]}"#,
    },
    BitOr {
        name: "$bitOr", shape: OperatorShape::FixedArray(2), result: ResultKind::Number,
        arguments: &[ResultKind::Number, ResultKind::Number], fields: &[], pure: true, introduced_in: 6,
        summary: "Applies signed 64-bit OR to two integers.",
        example: r#"{"$bitOr":[4,1]}"#,
    },
    BitXor {
        name: "$bitXor", shape: OperatorShape::FixedArray(2), result: ResultKind::Number,
        arguments: &[ResultKind::Number, ResultKind::Number], fields: &[], pure: true, introduced_in: 6,
        summary: "Applies signed 64-bit XOR to two integers.",
        example: r#"{"$bitXor":[7,3]}"#,
    },
    Blake3 {
        name: "$blake3", shape: OperatorShape::Unary, result: ResultKind::Text,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 3,
        summary: "Returns the BLAKE3 digest of canonical JSON bytes.",
        example: r#"{"$blake3":[{"a":1}]}"#,
    },

    Call {
        name: "$call", shape: OperatorShape::Object { required: &["fn", "args"], optional: &[] }, result: ResultKind::Any,
        arguments: &[], fields: &[field("fn", ResultKind::Text), field("args", ResultKind::Collection)], pure: true, introduced_in: 7,
        summary: "Calls a declared, versioned application function with evaluated positional arguments.",
        example: r#"{"$call":{"fn":"app.double","args":[2]}}"#,
    },

    Capitalize {
        name: "$capitalize", shape: OperatorShape::Unary, result: ResultKind::Text,
        arguments: &[ResultKind::Text], fields: &[], pure: true, introduced_in: 6,
        summary: "Uppercases the first Unicode scalar and lowercases the rest.",
        example: r#"{"$capitalize":["flektor"]}"#,
    },
    Ceil {
        name: "$ceil", shape: OperatorShape::Object { required: &["value"], optional: &["scale"] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("value", ResultKind::Number), field("scale", ResultKind::Number)], pure: true, introduced_in: 3,
        summary: "Rounds a number toward positive infinity at a decimal scale.",
        example: r#"{"$ceil":{"value":1.25,"scale":1}}"#,
    },

    Chunk {
        name: "$chunk", shape: OperatorShape::Object { required: &["from", "size"], optional: &[] }, result: ResultKind::Collection,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("size", ResultKind::Number)], pure: true, introduced_in: 6,
        summary: "Splits an array into bounded chunks with a final partial chunk when needed.",
        example: r#"{"$chunk":{"from":[1,2,3],"size":2}}"#,
    },
    Clamp {
        name: "$clamp", shape: OperatorShape::FixedArray(3), result: ResultKind::Number,
        arguments: &[ResultKind::Number, ResultKind::Number, ResultKind::Number], fields: &[], pure: true, introduced_in: 3,
        summary: "Clamps a number to inclusive lower and upper bounds.",
        example: r#"{"$clamp":[5,0,4]}"#,
    },

    Coalesce {
        name: "$coalesce", shape: OperatorShape::VariadicArray, result: ResultKind::Any,
        arguments: &[], fields: &[], pure: true, introduced_in: 2,
        summary: "Returns the first value that is neither null nor an empty string.",
        example: r#"{"$coalesce":[null,"ready"]}"#,
    },

    Concat {
        name: "$concat", shape: OperatorShape::VariadicArray, result: ResultKind::Text,
        arguments: &[], fields: &[], pure: true, introduced_in: 2,
        summary: "Concatenates the display form of its arguments.",
        example: r#"{"$concat":["order-",7]}"#,
    },

    ConcatArrays {
        name: "$concatArrays", shape: OperatorShape::VariadicArray, result: ResultKind::Collection,
        arguments: &[], fields: &[], pure: true, introduced_in: 3,
        summary: "Concatenates bounded arrays in argument order.",
        example: r#"{"$concatArrays":[[1],[2,3]]}"#,
    },

    ConstantTimeEq {
        name: "$constantTimeEq", shape: OperatorShape::FixedArray(2), result: ResultKind::Boolean,
        arguments: &[ResultKind::Text, ResultKind::Text], fields: &[], pure: true, introduced_in: 6,
        summary: "Compares two strings in constant time after checking their lengths.",
        example: r#"{"$constantTimeEq":["token","token"]}"#,
    },
    Contains {
        name: "$contains", shape: OperatorShape::FixedArray(2), result: ResultKind::Boolean,
        arguments: &[ResultKind::Any, ResultKind::Any], fields: &[], pure: true, introduced_in: 2,
        summary: "Checks whether the first display value contains the second.",
        example: r#"{"$contains":["flektor","lek"]}"#,
    },

    Count {
        name: "$count", shape: OperatorShape::Aggregate, result: ResultKind::Number,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("where", ResultKind::Any), field("select", ResultKind::Any)], pure: true, introduced_in: 2,
        summary: "Counts source items that satisfy the optional predicate.",
        example: r#"{"$count":{"from":[1,2,3]}}"#,
    },

    CountBy {
        name: "$countBy", shape: OperatorShape::Object { required: &["from", "by"], optional: &[] }, result: ResultKind::Object,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("by", ResultKind::Any)], pure: true, introduced_in: 3,
        summary: "Counts items by a canonically encoded grouping key.",
        example: r#"{"$countBy":{"from":[1,1,2],"by":"@item"}}"#,
    },

    Crc32 {
        name: "$crc32", shape: OperatorShape::Unary, result: ResultKind::Text,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 6,
        summary: "Returns lowercase CRC-32/ISO-HDLC hex for canonical JSON bytes.",
        example: r#"{"$crc32":["value"]}"#,
    },
    CsvFormat {
        name: "$csvFormat", shape: OperatorShape::Object { required: &["columns", "rows"], optional: &[] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("columns", ResultKind::Collection), field("rows", ResultKind::Collection)], pure: true, introduced_in: 6,
        summary: "Formats a bounded inline table as RFC 4180 CSV with CRLF line endings.",
        example: r#"{"$csvFormat":{"columns":["name"],"rows":[{"name":"Ada"}]}}"#,
    },
    CsvParse {
        name: "$csvParse", shape: OperatorShape::Unary, result: ResultKind::Collection,
        arguments: &[ResultKind::Text], fields: &[], pure: true, introduced_in: 6,
        summary: "Parses a bounded CSV table whose first row contains unique column names.",
        example: r#"{"$csvParse":["name\r\nAda"]}"#,
    },
    DateAddDays {
        name: "$dateAddDays", shape: OperatorShape::Object { required: &["value", "days"], optional: &[] }, result: ResultKind::Object,
        arguments: &[], fields: &[field("value", ResultKind::Any), field("days", ResultKind::Number)], pure: true, introduced_in: 2,
        summary: "Adds calendar days to a tagged date or YYYY-MM-DD string and returns a tagged date.",
        example: r#"{"$dateAddDays":{"value":{"__flektor_date":"2025-01-01"},"days":1}}"#,
    },

    DateAddMonths {
        name: "$dateAddMonths", shape: OperatorShape::Object { required: &["value", "months"], optional: &[] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Any), field("months", ResultKind::Number)], pure: true, introduced_in: 5,
        summary: "Adds calendar months and clamps to the final day of the target month.",
        example: r#"{"$dateAddMonths":{"value":"2025-01-31","months":1}}"#,
    },

    DateAddYears {
        name: "$dateAddYears", shape: OperatorShape::Object { required: &["value", "years"], optional: &[] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Any), field("years", ResultKind::Number)], pure: true, introduced_in: 5,
        summary: "Adds calendar years and clamps leap days to the final day of February.",
        example: r#"{"$dateAddYears":{"value":"2024-02-29","years":1}}"#,
    },

    DateCompare {
        name: "$dateCompare", shape: OperatorShape::Object { required: &["left", "right"], optional: &[] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("left", ResultKind::Any), field("right", ResultKind::Any)], pure: true, introduced_in: 2,
        summary: "Compares tagged dates or YYYY-MM-DD strings and returns -1, 0, or 1.",
        example: r#"{"$dateCompare":{"left":{"__flektor_date":"2025-01-01"},"right":{"__flektor_date":"2025-01-02"}}}"#,
    },

    DateDiff {
        name: "$dateDiff", shape: OperatorShape::Object { required: &["from", "to"], optional: &["unit"] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("from", ResultKind::Any), field("to", ResultKind::Any), field("unit", ResultKind::Text)], pure: true, introduced_in: 5,
        summary: "Returns the signed difference between calendar dates in days, months, or years.",
        example: r#"{"$dateDiff":{"from":"2025-01-01","to":"2025-01-03"}}"#,
    },

    DateFormat {
        name: "$dateFormat", shape: OperatorShape::Object { required: &["value", "format"], optional: &[] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Any), field("format", ResultKind::Text)], pure: true, introduced_in: 2,
        summary: "Formats a tagged date or YYYY-MM-DD string using a supported date pattern.",
        example: r#"{"$dateFormat":{"value":{"__flektor_date":"2025-01-02"},"format":"DD/MM/YYYY"}}"#,
    },

    DateParse {
        name: "$dateParse", shape: OperatorShape::Object { required: &["value", "format"], optional: &[] }, result: ResultKind::Object,
        arguments: &[], fields: &[field("value", ResultKind::Text), field("format", ResultKind::Text)], pure: true, introduced_in: 2,
        summary: "Parses a string into a tagged date.",
        example: r#"{"$dateParse":{"value":"2025-01-02","format":"YYYY-MM-DD"}}"#,
    },

    DayOfWeek {
        name: "$dayOfWeek", shape: OperatorShape::Object { required: &["value"], optional: &[] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("value", ResultKind::Any)], pure: true, introduced_in: 5,
        summary: "Returns the ISO weekday number from 1 (Monday) through 7 (Sunday).",
        example: r#"{"$dayOfWeek":{"value":"2025-01-06"}}"#,
    },

    DaysInMonth {
        name: "$daysInMonth", shape: OperatorShape::Object { required: &["value"], optional: &[] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("value", ResultKind::Any)], pure: true, introduced_in: 5,
        summary: "Returns the number of days in the calendar month.",
        example: r#"{"$daysInMonth":{"value":"2024-02-01"}}"#,
    },

    #[cfg(feature = "decimal")]
    Decimal {
        name: "$decimal", shape: OperatorShape::Formula, result: ResultKind::Any,
        arguments: &[], fields: &[field("formula", ResultKind::Text), field("vars", ResultKind::Object)], pure: true, introduced_in: 3,
        summary: "Evaluates a deterministic decimal formula.",
        example: r#"{"$decimal":{"formula":"1 + 2"}}"#,
    },



    Default {
        name: "$default", shape: OperatorShape::FixedArray(2), result: ResultKind::Any,
        arguments: &[ResultKind::Any, ResultKind::Any], fields: &[], pure: true, introduced_in: 6,
        summary: "Returns the fallback only when the first value is null.",
        example: r#"{"$default":[null,"fallback"]}"#,
    },
    Diff {
        name: "$diff", shape: OperatorShape::FixedArray(2), result: ResultKind::Collection,
        arguments: &[ResultKind::Any, ResultKind::Any], fields: &[], pure: true, introduced_in: 6,
        summary: "Returns a bounded JSON Patch-shaped diff between two values.",
        example: r#"{"$diff":[{"a":1},{"a":2}]}"#,
    },
    Difference {
        name: "$difference", shape: OperatorShape::FixedArray(2), result: ResultKind::Collection,
        arguments: &[ResultKind::Collection, ResultKind::Collection], fields: &[], pure: true, introduced_in: 6,
        summary: "Keeps first-side values that do not occur canonically on the second side.",
        example: r#"{"$difference":[[1,2],[2]]}"#,
    },
    Distinct {
        name: "$distinct", shape: OperatorShape::Object { required: &["from"], optional: &[] }, result: ResultKind::Collection,
        arguments: &[], fields: &[field("from", ResultKind::Collection)], pure: true, introduced_in: 2,
        summary: "Keeps the first occurrence of each canonically equal item.",
        example: r#"{"$distinct":{"from":[1,1,2]}}"#,
    },

    Div {
        name: "$div", shape: OperatorShape::Object { required: &["left", "right"], optional: &["precision", "mode"] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("left", ResultKind::Number), field("right", ResultKind::Number), field("precision", ResultKind::Number), field("mode", ResultKind::Text)], pure: true, introduced_in: 3,
        summary: "Divides exact decimal numbers using bounded precision and explicit rounding.",
        example: r#"{"$div":{"left":1,"right":3,"precision":6,"mode":"HALF_EVEN"}}"#,
    },

    Drop {
        name: "$drop", shape: OperatorShape::Object { required: &["from", "count"], optional: &[] }, result: ResultKind::Collection,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("count", ResultKind::Number)], pure: true, introduced_in: 3,
        summary: "Returns the source array after dropping a bounded number of leading items.",
        example: r#"{"$drop":{"from":[1,2,3],"count":1}}"#,
    },


    EndOfMonth {
        name: "$endOfMonth", shape: OperatorShape::Object { required: &["value"], optional: &[] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Any)], pure: true, introduced_in: 5,
        summary: "Returns the final calendar day of the input month as YYYY-MM-DD.",
        example: r#"{"$endOfMonth":{"value":"2024-02-01"}}"#,
    },

    EndsWith {
        name: "$endsWith", shape: OperatorShape::FixedArray(2), result: ResultKind::Boolean,
        arguments: &[ResultKind::Text, ResultKind::Text], fields: &[], pure: true, introduced_in: 3,
        summary: "Checks whether a string ends with a suffix.",
        example: r#"{"$endsWith":["flektor","tor"]}"#,
    },


    Entries {
        name: "$entries", shape: OperatorShape::Unary, result: ResultKind::Collection,
        arguments: &[ResultKind::Object], fields: &[], pure: true, introduced_in: 3,
        summary: "Returns object entries as key-value pairs in canonical key order.",
        example: r#"{"$entries":[{"a":1}]}"#,
    },

    EpochToTime {
        name: "$epochToTime", shape: OperatorShape::Object { required: &["value"], optional: &["unit"] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Number), field("unit", ResultKind::Text)], pure: true, introduced_in: 5,
        summary: "Converts checked Unix seconds or milliseconds to a UTC RFC 3339 instant.",
        example: r#"{"$epochToTime":{"value":0}}"#,
    },

    Eq {
        name: "$eq", shape: OperatorShape::FixedArray(2), result: ResultKind::Boolean,
        arguments: &[ResultKind::Any, ResultKind::Any], fields: &[], pure: true, introduced_in: 2,
        summary: "Compares two values using canonical JSON equality.",
        example: r#"{"$eq":[1,1]}"#,
    },

    Every {
        name: "$every", shape: OperatorShape::Object { required: &["from", "where"], optional: &[] }, result: ResultKind::Boolean,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("where", ResultKind::Any)], pure: true, introduced_in: 3,
        summary: "Returns true when every item matches, stopping at the first failure.",
        example: r#"{"$every":{"from":[1,2],"where":{"$gt":["@item",0]}}}"#,
    },

    Filter {
        name: "$filter", shape: OperatorShape::Object { required: &["from", "where"], optional: &[] }, result: ResultKind::Collection,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("where", ResultKind::Any)], pure: true, introduced_in: 2,
        summary: "Keeps source items whose predicate is truthy.",
        example: r#"{"$filter":{"from":[1,2],"where":{"$gt":["@item",1]}}}"#,
    },

    Find {
        name: "$find", shape: OperatorShape::Object { required: &["from", "where"], optional: &[] }, result: ResultKind::Any,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("where", ResultKind::Any)], pure: true, introduced_in: 2,
        summary: "Returns the first source item whose predicate is truthy.",
        example: r#"{"$find":{"from":[1,2],"where":{"$gt":["@item",1]}}}"#,
    },

    First {
        name: "$first", shape: OperatorShape::Unary, result: ResultKind::Any,
        arguments: &[ResultKind::Collection], fields: &[], pure: true, introduced_in: 3,
        summary: "Returns the first array item, or null for an empty array.",
        example: r#"{"$first":[[1,2]]}"#,
    },

    FlatMap {
        name: "$flatMap", shape: OperatorShape::Object { required: &["from", "to"], optional: &[] }, result: ResultKind::Collection,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("to", ResultKind::Any)], pure: true, introduced_in: 3,
        summary: "Maps each source item and concatenates bounded result arrays.",
        example: r#"{"$flatMap":{"from":[1,2],"to":["@item"]}}"#,
    },

    Flatten {
        name: "$flatten", shape: OperatorShape::Object { required: &["from"], optional: &["depth"] }, result: ResultKind::Collection,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("depth", ResultKind::Number)], pure: true, introduced_in: 3,
        summary: "Flattens nested arrays to a bounded depth.",
        example: r#"{"$flatten":{"from":[[1],[2]]}}"#,
    },

    FlattenObject {
        name: "$flattenObject", shape: OperatorShape::Unary, result: ResultKind::Object,
        arguments: &[ResultKind::Object], fields: &[], pure: true, introduced_in: 6,
        summary: "Flattens nested objects into escaped JSON Pointer paths.",
        example: r#"{"$flattenObject":[{"a":{"b":1}}]}"#,
    },
    Floor {
        name: "$floor", shape: OperatorShape::Object { required: &["value"], optional: &["scale"] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("value", ResultKind::Number), field("scale", ResultKind::Number)], pure: true, introduced_in: 3,
        summary: "Rounds a number toward negative infinity at a decimal scale.",
        example: r#"{"$floor":{"value":1.25,"scale":1}}"#,
    },

    FormatNumber {
        name: "$formatNumber", shape: OperatorShape::Object { required: &["value"], optional: &["decimals", "decimalSeparator", "groupSeparator", "grouping", "rounding"] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Number), field("decimals", ResultKind::Number), field("decimalSeparator", ResultKind::Text), field("groupSeparator", ResultKind::Text), field("grouping", ResultKind::Boolean), field("rounding", ResultKind::Text)], pure: true, introduced_in: 6,
        summary: "Formats an exact number with explicit separators and no locale lookup.",
        example: r#"{"$formatNumber":{"value":1234.5,"decimals":2}}"#,
    },
    FromEntries {
        name: "$fromEntries", shape: OperatorShape::Unary, result: ResultKind::Object,
        arguments: &[ResultKind::Collection], fields: &[], pure: true, introduced_in: 3,
        summary: "Builds an object from bounded two-item key-value arrays.",
        example: r#"{"$fromEntries":[[["a",1]]]}"#,
    },

    Gcd {
        name: "$gcd", shape: OperatorShape::FixedArray(2), result: ResultKind::Number,
        arguments: &[ResultKind::Number, ResultKind::Number], fields: &[], pure: true, introduced_in: 6,
        summary: "Returns the greatest common divisor of two signed 64-bit integers.",
        example: r#"{"$gcd":[12,18]}"#,
    },
    Get {
        name: "$get", shape: OperatorShape::Object { required: &["from", "path"], optional: &["default"] }, result: ResultKind::Any,
        arguments: &[], fields: &[field("from", ResultKind::Any), field("path", ResultKind::Text), field("default", ResultKind::Any)], pure: true, introduced_in: 3,
        summary: "Reads a bounded path, returning a default value when it is missing.",
        example: r#"{"$get":{"from":{"a":1},"path":"a"}}"#,
    },

    GroupBy {
        name: "$groupBy", shape: OperatorShape::Object { required: &["from", "by"], optional: &[] }, result: ResultKind::Object,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("by", ResultKind::Any)], pure: true, introduced_in: 3,
        summary: "Groups items by canonical keys while preserving source order.",
        example: r#"{"$groupBy":{"from":[1,1,2],"by":"@item"}}"#,
    },

    Gt {
        name: "$gt", shape: OperatorShape::FixedArray(2), result: ResultKind::Boolean,
        arguments: &[ResultKind::Number, ResultKind::Number], fields: &[], pure: true, introduced_in: 2,
        summary: "Checks whether the first number is greater than the second.",
        example: r#"{"$gt":[3,2]}"#,
    },

    Gte {
        name: "$gte", shape: OperatorShape::FixedArray(2), result: ResultKind::Boolean,
        arguments: &[ResultKind::Number, ResultKind::Number], fields: &[], pure: true, introduced_in: 2,
        summary: "Checks whether the first number is greater than or equal to the second.",
        example: r#"{"$gte":[2,2]}"#,
    },

    Has {
        name: "$has", shape: OperatorShape::Object { required: &["from", "path"], optional: &[] }, result: ResultKind::Boolean,
        arguments: &[], fields: &[field("from", ResultKind::Any), field("path", ResultKind::Text)], pure: true, introduced_in: 3,
        summary: "Checks whether a bounded path exists in a value.",
        example: r#"{"$has":{"from":{"a":1},"path":"a"}}"#,
    },

    HashBucket {
        name: "$hashBucket", shape: OperatorShape::Object { required: &["value", "salt", "buckets"], optional: &[] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("value", ResultKind::Any), field("salt", ResultKind::Text), field("buckets", ResultKind::Number)], pure: true, introduced_in: 3,
        summary: "Assigns canonical input to a stable hash bucket using unbiased reduction.",
        example: r#"{"$hashBucket":{"value":"tenant-1","salt":"release","buckets":10}}"#,
    },

    HexDecode {
        name: "$hexDecode", shape: OperatorShape::Unary, result: ResultKind::Collection,
        arguments: &[ResultKind::Text], fields: &[], pure: true, introduced_in: 3,
        summary: "Decodes hexadecimal text into a bounded byte array.",
        example: r#"{"$hexDecode":["4869"]}"#,
    },

    HexEncode {
        name: "$hexEncode", shape: OperatorShape::Unary, result: ResultKind::Text,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 3,
        summary: "Encodes UTF-8 text or a byte array as lowercase hexadecimal.",
        example: r#"{"$hexEncode":["Hi"]}"#,
    },

    Hmac {
        name: "$hmac", shape: OperatorShape::Object { required: &["algorithm", "key", "value"], optional: &[] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("algorithm", ResultKind::Text), field("key", ResultKind::Text), field("value", ResultKind::Any)], pure: true, introduced_in: 3,
        summary: "Signs canonical JSON bytes with a secret key using HMAC-SHA-256 or HMAC-SHA-512; the output is not redacted.",
        example: r#"{"$hmac":{"algorithm":"sha256","key":"@secret.signing","value":{"id":1}}}"#,
    },

    If {
        name: "$if", shape: OperatorShape::FixedArray(3), result: ResultKind::Any,
        arguments: &[ResultKind::Any, ResultKind::Any, ResultKind::Any], fields: &[], pure: true, introduced_in: 2,
        summary: "Evaluates and returns the selected conditional branch.",
        example: r#"{"$if":[true,"yes","no"]}"#,
    },

    In {
        name: "$in", shape: OperatorShape::FixedArray(2), result: ResultKind::Boolean,
        arguments: &[ResultKind::Any, ResultKind::Collection], fields: &[], pure: true, introduced_in: 3,
        summary: "Checks canonical membership in an array.",
        example: r#"{"$in":[2,[1,2,3]]}"#,
    },

    Includes {
        name: "$includes", shape: OperatorShape::FixedArray(2), result: ResultKind::Boolean,
        arguments: &[ResultKind::Collection, ResultKind::Any], fields: &[], pure: true, introduced_in: 3,
        summary: "Checks whether an array contains a canonically equal value.",
        example: r#"{"$includes":[[1,2],2]}"#,
    },

    IndexOf {
        name: "$indexOf", shape: OperatorShape::FixedArray(2), result: ResultKind::Number,
        arguments: &[ResultKind::Any, ResultKind::Any], fields: &[], pure: true, introduced_in: 3,
        summary: "Returns the first Unicode character or canonical array index, or -1.",
        example: r#"{"$indexOf":["flektor","k"]}"#,
    },

    Intersect {
        name: "$intersect", shape: OperatorShape::FixedArray(2), result: ResultKind::Collection,
        arguments: &[ResultKind::Collection, ResultKind::Collection], fields: &[], pure: true, introduced_in: 6,
        summary: "Keeps first-side values that occur canonically on the second side.",
        example: r#"{"$intersect":[[1,2],[2,3]]}"#,
    },
    IsArray {
        name: "$isArray", shape: OperatorShape::Unary, result: ResultKind::Boolean,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 3,
        summary: "Checks whether a value is a JSON array.",
        example: r#"{"$isArray":[[]]}"#,
    },

    IsBool {
        name: "$isBool", shape: OperatorShape::Unary, result: ResultKind::Boolean,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 3,
        summary: "Checks whether a value is a JSON boolean.",
        example: r#"{"$isBool":[true]}"#,
    },

    IsEmpty {
        name: "$isEmpty", shape: OperatorShape::Unary, result: ResultKind::Boolean,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 3,
        summary: "Checks whether a string, array, or object has no entries.",
        example: r#"{"$isEmpty":[[]]}"#,
    },

    IsLeapYear {
        name: "$isLeapYear", shape: OperatorShape::Object { required: &["value"], optional: &[] }, result: ResultKind::Boolean,
        arguments: &[], fields: &[field("value", ResultKind::Any)], pure: true, introduced_in: 5,
        summary: "Returns whether the input calendar year is a leap year.",
        example: r#"{"$isLeapYear":{"value":"2024-01-01"}}"#,
    },


    IsNull {
        name: "$isNull", shape: OperatorShape::Unary, result: ResultKind::Boolean,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 3,
        summary: "Checks whether a value is JSON null.",
        example: r#"{"$isNull":[null]}"#,
    },

    IsNumber {
        name: "$isNumber", shape: OperatorShape::Unary, result: ResultKind::Boolean,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 3,
        summary: "Checks whether a value is a JSON number.",
        example: r#"{"$isNumber":[7]}"#,
    },

    IsObject {
        name: "$isObject", shape: OperatorShape::Unary, result: ResultKind::Boolean,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 3,
        summary: "Checks whether a value is a JSON object.",
        example: r#"{"$isObject":[{}]}"#,
    },

    IsoWeek {
        name: "$isoWeek", shape: OperatorShape::Object { required: &["value"], optional: &[] }, result: ResultKind::Object,
        arguments: &[], fields: &[field("value", ResultKind::Any)], pure: true, introduced_in: 5,
        summary: "Returns the ISO week-year and week number for a calendar date.",
        example: r#"{"$isoWeek":{"value":"2025-01-01"}}"#,
    },

    IsString {
        name: "$isString", shape: OperatorShape::Unary, result: ResultKind::Boolean,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 3,
        summary: "Checks whether a value is a JSON string.",
        example: r#"{"$isString":["text"]}"#,
    },

    Join {
        name: "$join", shape: OperatorShape::Object { required: &["items", "separator"], optional: &["skipEmpty"] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("items", ResultKind::Collection), field("separator", ResultKind::Text), field("skipEmpty", ResultKind::Boolean)], pure: true, introduced_in: 2,
        summary: "Joins string items with a separator and optional empty-item filtering.",
        example: r#"{"$join":{"items":["a","b"],"separator":"-"}}"#,
    },

    JsonParse {
        name: "$jsonParse", shape: OperatorShape::Unary, result: ResultKind::Any,
        arguments: &[ResultKind::Text], fields: &[], pure: true, introduced_in: 3,
        summary: "Parses bounded JSON text into a JSON value.",
        example: r#"{"$jsonParse":["{\"ok\":true}"]}"#,
    },

    JsonStringify {
        name: "$jsonStringify", shape: OperatorShape::Unary, result: ResultKind::Text,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 3,
        summary: "Serializes a value as bounded canonical JSON text.",
        example: r#"{"$jsonStringify":[{"a":1}]}"#,
    },

    KeyBy {
        name: "$keyBy", shape: OperatorShape::Object { required: &["from", "by"], optional: &[] }, result: ResultKind::Object,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("by", ResultKind::Any)], pure: true, introduced_in: 3,
        summary: "Indexes items by canonical keys, keeping the last value for duplicate keys.",
        example: r#"{"$keyBy":{"from":[1,2],"by":"@item"}}"#,
    },

    Keys {
        name: "$keys", shape: OperatorShape::Unary, result: ResultKind::Collection,
        arguments: &[ResultKind::Object], fields: &[], pure: true, introduced_in: 3,
        summary: "Returns object keys in canonical order.",
        example: r#"{"$keys":[{"a":1}]}"#,
    },

    Last {
        name: "$last", shape: OperatorShape::Unary, result: ResultKind::Any,
        arguments: &[ResultKind::Collection], fields: &[], pure: true, introduced_in: 3,
        summary: "Returns the last array item, or null for an empty array.",
        example: r#"{"$last":[[1,2]]}"#,
    },

    Lcm {
        name: "$lcm", shape: OperatorShape::FixedArray(2), result: ResultKind::Number,
        arguments: &[ResultKind::Number, ResultKind::Number], fields: &[], pure: true, introduced_in: 6,
        summary: "Returns the least common multiple of two signed 64-bit integers.",
        example: r#"{"$lcm":[4,6]}"#,
    },
    Left {
        name: "$left", shape: OperatorShape::FixedArray(2), result: ResultKind::Text,
        arguments: &[ResultKind::Text, ResultKind::Number], fields: &[], pure: true, introduced_in: 3,
        summary: "Returns the first count Unicode scalar values from a string.",
        example: r#"{"$left":["Flektor",3]}"#,
    },

    LeftBytes {
        name: "$leftBytes", shape: OperatorShape::FixedArray(2), result: ResultKind::Text,
        arguments: &[ResultKind::Text, ResultKind::Number], fields: &[], pure: true, introduced_in: 3,
        summary: "Returns a UTF-8 string prefix by byte count at a character boundary.",
        example: r#"{"$leftBytes":["Flektor",3]}"#,
    },

    Length {
        name: "$length", shape: OperatorShape::Aggregate, result: ResultKind::Number,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("where", ResultKind::Any), field("select", ResultKind::Any)], pure: true, introduced_in: 2,
        summary: "Returns the number of source items that satisfy the optional predicate.",
        example: r#"{"$length":{"from":["a","b"]}}"#,
    },

    LengthBytes {
        name: "$lengthBytes", shape: OperatorShape::Unary, result: ResultKind::Number,
        arguments: &[ResultKind::Text], fields: &[], pure: true, introduced_in: 6,
        summary: "Returns the UTF-8 byte length of a string.",
        example: r#"{"$lengthBytes":["é"]}"#,
    },
    LengthGraphemes {
        name: "$lengthGraphemes", shape: OperatorShape::Unary, result: ResultKind::Number,
        arguments: &[ResultKind::Text], fields: &[], pure: true, introduced_in: 6,
        summary: "Returns the Unicode grapheme-cluster count of a string.",
        example: r#"{"$lengthGraphemes":["flektor"]}"#,
    },
    Lower {
        name: "$lower", shape: OperatorShape::Unary, result: ResultKind::Text,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 2,
        summary: "Converts a value's display form to lowercase.",
        example: r#"{"$lower":["FLEKTOR"]}"#,
    },

    Lt {
        name: "$lt", shape: OperatorShape::FixedArray(2), result: ResultKind::Boolean,
        arguments: &[ResultKind::Number, ResultKind::Number], fields: &[], pure: true, introduced_in: 2,
        summary: "Checks whether the first number is less than the second.",
        example: r#"{"$lt":[1,2]}"#,
    },

    Lte {
        name: "$lte", shape: OperatorShape::FixedArray(2), result: ResultKind::Boolean,
        arguments: &[ResultKind::Number, ResultKind::Number], fields: &[], pure: true, introduced_in: 2,
        summary: "Checks whether the first number is less than or equal to the second.",
        example: r#"{"$lte":[2,2]}"#,
    },

    Map {
        name: "$map", shape: OperatorShape::Object { required: &["from", "to"], optional: &[] }, result: ResultKind::Collection,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("to", ResultKind::Any)], pure: true, introduced_in: 2,
        summary: "Transforms each source item using the expression in the item scope.",
        example: r#"{"$map":{"from":[1,2],"to":{"$concat":["@item","!"]}}}"#,
    },

    MapKeys {
        name: "$mapKeys", shape: OperatorShape::Object { required: &["from", "to"], optional: &[] }, result: ResultKind::Object,
        arguments: &[], fields: &[field("from", ResultKind::Object), field("to", ResultKind::Any)], pure: true, introduced_in: 6,
        summary: "Maps canonical object keys through a bounded expression.",
        example: r#"{"$mapKeys":{"from":{"a":1},"to":"@item"}}"#,
    },
    MapValues {
        name: "$mapValues", shape: OperatorShape::Object { required: &["from", "to"], optional: &[] }, result: ResultKind::Object,
        arguments: &[], fields: &[field("from", ResultKind::Object), field("to", ResultKind::Any)], pure: true, introduced_in: 6,
        summary: "Maps object values through a bounded expression.",
        example: r#"{"$mapValues":{"from":{"a":1},"to":"@item"}}"#,
    },
    Mask {
        name: "$mask", shape: OperatorShape::Object { required: &["value", "visible"], optional: &["character"] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Text), field("visible", ResultKind::Number), field("character", ResultKind::Text)], pure: true, introduced_in: 6,
        summary: "Masks all but the requested trailing Unicode scalars.",
        example: r#"{"$mask":{"value":"12345678","visible":4}}"#,
    },
    Math {
        name: "$math", shape: OperatorShape::Formula, result: ResultKind::Number,
        arguments: &[], fields: &[field("formula", ResultKind::Text), field("vars", ResultKind::Object)], pure: true, introduced_in: 2,
        summary: "Evaluates a deterministic arithmetic formula.",
        example: r#"{"$math":{"formula":"x + 1","vars":{"x":2}}}"#,
    },

    Max {
        name: "$max", shape: OperatorShape::Aggregate, result: ResultKind::Number,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("where", ResultKind::Any), field("select", ResultKind::Any)], pure: true, introduced_in: 2,
        summary: "Returns the greatest selected numeric value.",
        example: r#"{"$max":{"from":[2,4]}}"#,
    },

    Max2 {
        name: "$max2", shape: OperatorShape::FixedArray(2), result: ResultKind::Number,
        arguments: &[ResultKind::Number, ResultKind::Number], fields: &[], pure: true, introduced_in: 3,
        summary: "Returns the greater of two exact decimal numbers.",
        example: r#"{"$max2":[2,3]}"#,
    },

    MaxBy {
        name: "$maxBy", shape: OperatorShape::Object { required: &["from", "select"], optional: &["where"] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("select", ResultKind::Any), field("where", ResultKind::Any)], pure: true, introduced_in: 6,
        summary: "Returns the maximum of a projected numeric selection.",
        example: r#"{"$maxBy":{"from":[2,4],"select":"@item"}}"#,
    },
    Median {
        name: "$median", shape: OperatorShape::Object { required: &["from"], optional: &[] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("from", ResultKind::Collection)], pure: true, introduced_in: 6,
        summary: "Returns the median of numeric values using exact decimal ordering.",
        example: r#"{"$median":{"from":[1,3,2]}}"#,
    },
    Merge {
        name: "$merge", shape: OperatorShape::VariadicArray, result: ResultKind::Object,
        arguments: &[], fields: &[], pure: true, introduced_in: 2,
        summary: "Merges object arguments from left to right.",
        example: r#"{"$merge":[{"a":1},{"b":2}]}"#,
    },

    MergeDeep {
        name: "$mergeDeep", shape: OperatorShape::VariadicArray, result: ResultKind::Object,
        arguments: &[], fields: &[], pure: true, introduced_in: 6,
        summary: "Recursively merges bounded objects, replacing arrays and scalar values.",
        example: r#"{"$mergeDeep":[{"a":{"b":1}},{"a":{"c":2}}]}"#,
    },
    Min {
        name: "$min", shape: OperatorShape::Aggregate, result: ResultKind::Number,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("where", ResultKind::Any), field("select", ResultKind::Any)], pure: true, introduced_in: 2,
        summary: "Returns the least selected numeric value.",
        example: r#"{"$min":{"from":[2,4]}}"#,
    },

    Min2 {
        name: "$min2", shape: OperatorShape::FixedArray(2), result: ResultKind::Number,
        arguments: &[ResultKind::Number, ResultKind::Number], fields: &[], pure: true, introduced_in: 3,
        summary: "Returns the lesser of two exact decimal numbers.",
        example: r#"{"$min2":[2,3]}"#,
    },

    MinBy {
        name: "$minBy", shape: OperatorShape::Object { required: &["from", "select"], optional: &["where"] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("select", ResultKind::Any), field("where", ResultKind::Any)], pure: true, introduced_in: 6,
        summary: "Returns the minimum of a projected numeric selection.",
        example: r#"{"$minBy":{"from":[2,4],"select":"@item"}}"#,
    },
    Mod {
        name: "$mod", shape: OperatorShape::FixedArray(2), result: ResultKind::Number,
        arguments: &[ResultKind::Number, ResultKind::Number], fields: &[], pure: true, introduced_in: 3,
        summary: "Returns the exact decimal remainder with checked overflow.",
        example: r#"{"$mod":[7,3]}"#,
    },

    Mode {
        name: "$mode", shape: OperatorShape::Object { required: &["from"], optional: &[] }, result: ResultKind::Any,
        arguments: &[], fields: &[field("from", ResultKind::Collection)], pure: true, introduced_in: 6,
        summary: "Returns the most frequent value, breaking ties by typed JSON order.",
        example: r#"{"$mode":{"from":[1,1,2]}}"#,
    },
    Mul {
        name: "$mul", shape: OperatorShape::FixedArray(2), result: ResultKind::Number,
        arguments: &[ResultKind::Number, ResultKind::Number], fields: &[], pure: true, introduced_in: 3,
        summary: "Multiplies exact decimal numbers with checked overflow.",
        example: r#"{"$mul":[2,3]}"#,
    },

    Neg {
        name: "$neg", shape: OperatorShape::Unary, result: ResultKind::Number,
        arguments: &[ResultKind::Number], fields: &[], pure: true, introduced_in: 3,
        summary: "Negates an exact decimal number with checked overflow.",
        example: r#"{"$neg":[3]}"#,
    },

    Neq {
        name: "$neq", shape: OperatorShape::FixedArray(2), result: ResultKind::Boolean,
        arguments: &[ResultKind::Any, ResultKind::Any], fields: &[], pure: true, introduced_in: 2,
        summary: "Checks whether two values are not canonically equal.",
        example: r#"{"$neq":[1,2]}"#,
    },

    Normalize {
        name: "$normalize", shape: OperatorShape::Object { required: &["value"], optional: &["form"] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Text), field("form", ResultKind::Text)], pure: true, introduced_in: 6,
        summary: "Normalizes text using NFC or NFKC with pinned Unicode tables.",
        example: r#"{"$normalize":{"value":"é","form":"NFC"}}"#,
    },
    Not {
        name: "$not", shape: OperatorShape::Unary, result: ResultKind::Boolean,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 2,
        summary: "Returns the negation of a value's truthiness.",
        example: r#"{"$not":[false]}"#,
    },

    Now {
        name: "$now", shape: OperatorShape::FixedArray(0), result: ResultKind::Text,
        arguments: &[], fields: &[], pure: false, introduced_in: 2,
        summary: "Returns the durable transition timestamp.",
        example: r#"{"$now":[]}"#,
    },

    Nth {
        name: "$nth", shape: OperatorShape::FixedArray(2), result: ResultKind::Any,
        arguments: &[ResultKind::Collection, ResultKind::Number], fields: &[], pure: true, introduced_in: 3,
        summary: "Returns the item at a zero-based array index, or null when absent.",
        example: r#"{"$nth":[[1,2],1]}"#,
    },

    Omit {
        name: "$omit", shape: OperatorShape::Object { required: &["from", "keys"], optional: &[] }, result: ResultKind::Object,
        arguments: &[], fields: &[field("from", ResultKind::Object), field("keys", ResultKind::Collection)], pure: true, introduced_in: 6,
        summary: "Returns an object without the listed top-level keys.",
        example: r#"{"$omit":{"from":{"a":1,"b":2},"keys":["b"]}}"#,
    },
    PadEnd {
        name: "$padEnd", shape: OperatorShape::Object { required: &["value", "length"], optional: &["with"] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Text), field("length", ResultKind::Number), field("with", ResultKind::Text)], pure: true, introduced_in: 6,
        summary: "Pads text at the end to a Unicode-scalar length.",
        example: r#"{"$padEnd":{"value":"a","length":3,"with":"0"}}"#,
    },
    PadStart {
        name: "$padStart", shape: OperatorShape::Object { required: &["value", "length"], optional: &["with"] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Text), field("length", ResultKind::Number), field("with", ResultKind::Text)], pure: true, introduced_in: 6,
        summary: "Pads text at the start to a Unicode-scalar length.",
        example: r#"{"$padStart":{"value":"a","length":3,"with":"0"}}"#,
    },
    ParseNumber {
        name: "$parseNumber", shape: OperatorShape::Object { required: &["value"], optional: &["decimalSeparator", "groupSeparator"] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("value", ResultKind::Text), field("decimalSeparator", ResultKind::Text), field("groupSeparator", ResultKind::Text)], pure: true, introduced_in: 6,
        summary: "Parses a decimal string using explicit separators without locale lookup.",
        example: r#"{"$parseNumber":{"value":"1234.5"}}"#,
    },
    Partition {
        name: "$partition", shape: OperatorShape::Object { required: &["from", "where"], optional: &[] }, result: ResultKind::Object,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("where", ResultKind::Any)], pure: true, introduced_in: 6,
        summary: "Splits source items into matched and unmatched arrays in source order.",
        example: r#"{"$partition":{"from":[1,2],"where":{"$gt":["@item",1]}}}"#,
    },
    Percent {
        name: "$percent", shape: OperatorShape::Object { required: &["value", "total"], optional: &[] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("value", ResultKind::Number), field("total", ResultKind::Number)], pure: true, introduced_in: 6,
        summary: "Returns value divided by total as a percentage rounded to 18 places.",
        example: r#"{"$percent":{"value":1,"total":4}}"#,
    },
    Percentile {
        name: "$percentile", shape: OperatorShape::Object { required: &["from", "percentile"], optional: &["method"] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("percentile", ResultKind::Number), field("method", ResultKind::Text)], pure: true, introduced_in: 6,
        summary: "Selects a numeric percentile using nearest-rank or linear interpolation.",
        example: r#"{"$percentile":{"from":[1,2,3],"percentile":0.5}}"#,
    },
    Pick {
        name: "$pick", shape: OperatorShape::Object { required: &["from", "keys"], optional: &[] }, result: ResultKind::Object,
        arguments: &[], fields: &[field("from", ResultKind::Object), field("keys", ResultKind::Collection)], pure: true, introduced_in: 2,
        summary: "Selects named fields from an object.",
        example: r#"{"$pick":{"from":{"a":1,"b":2},"keys":["a"]}}"#,
    },

    Pow {
        name: "$pow", shape: OperatorShape::FixedArray(2), result: ResultKind::Number,
        arguments: &[ResultKind::Number, ResultKind::Number], fields: &[], pure: true, introduced_in: 6,
        summary: "Raises an exact decimal number to a bounded integer exponent.",
        example: r#"{"$pow":[2,3]}"#,
    },
    QueryBuild {
        name: "$queryBuild", shape: OperatorShape::Unary, result: ResultKind::Text,
        arguments: &[ResultKind::Object], fields: &[], pure: true, introduced_in: 6,
        summary: "Builds a URL query string with keys in canonical order.",
        example: r#"{"$queryBuild":[{"q":"a b"}]}"#,
    },
    QueryParse {
        name: "$queryParse", shape: OperatorShape::Unary, result: ResultKind::Object,
        arguments: &[ResultKind::Text], fields: &[], pure: true, introduced_in: 6,
        summary: "Parses a query string and groups duplicate keys into arrays.",
        example: r#"{"$queryParse":["q=a%20b"]}"#,
    },
    Range {
        name: "$range", shape: OperatorShape::Object { required: &["start", "end"], optional: &["step"] }, result: ResultKind::Collection,
        arguments: &[], fields: &[field("start", ResultKind::Number), field("end", ResultKind::Number), field("step", ResultKind::Number)], pure: true, introduced_in: 6,
        summary: "Builds a bounded half-open numeric range with a nonzero step.",
        example: r#"{"$range":{"start":1,"end":4}}"#,
    },
    Ratio {
        name: "$ratio", shape: OperatorShape::Object { required: &["value", "total"], optional: &[] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("value", ResultKind::Number), field("total", ResultKind::Number)], pure: true, introduced_in: 6,
        summary: "Returns value divided by total rounded to 18 places.",
        example: r#"{"$ratio":{"value":1,"total":4}}"#,
    },
    Reduce {
        name: "$reduce", shape: OperatorShape::Object { required: &["from", "initial", "with"], optional: &[] }, result: ResultKind::Any,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("initial", ResultKind::Any), field("with", ResultKind::Any)], pure: true, introduced_in: 6,
        summary: "Folds a bounded array with @item and @accumulator references.",
        example: r#"{"$reduce":{"from":[1,2],"initial":0,"with":{"$add":["@accumulator","@item"]}}}"#,
    },
    RegexMatch {
        name: "$regexMatch", shape: OperatorShape::Object { required: &["pattern", "value"], optional: &[] }, result: ResultKind::Object,
        arguments: &[], fields: &[field("pattern", ResultKind::Text), field("value", ResultKind::Text)], pure: true, introduced_in: 3,
        summary: "Returns the first bounded regex match, its index, and numbered and named captures.",
        example: r#"{"$regexMatch":{"pattern":"(fle)(ktor)","value":"flektor"}}"#,
    },

    RegexMatchAll {
        name: "$regexMatchAll", shape: OperatorShape::Object { required: &["value", "pattern"], optional: &["flags"] }, result: ResultKind::Collection,
        arguments: &[], fields: &[field("value", ResultKind::Text), field("pattern", ResultKind::Text), field("flags", ResultKind::Text)], pure: true, introduced_in: 6,
        summary: "Returns bounded full regex matches using the deterministic regex engine.",
        example: r#"{"$regexMatchAll":{"value":"a1b2","pattern":"[0-9]"}}"#,
    },
    RegexReplace {
        name: "$regexReplace", shape: OperatorShape::Object { required: &["value", "pattern", "replacement"], optional: &["flags"] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Text), field("pattern", ResultKind::Text), field("replacement", ResultKind::Text), field("flags", ResultKind::Text)], pure: true, introduced_in: 6,
        summary: "Replaces bounded regex matches with capture-group references.",
        example: r#"{"$regexReplace":{"value":"a1","pattern":"([0-9])","replacement":"x$1"}}"#,
    },
    RegexSplit {
        name: "$regexSplit", shape: OperatorShape::Object { required: &["value", "pattern"], optional: &["flags", "limit"] }, result: ResultKind::Collection,
        arguments: &[], fields: &[field("value", ResultKind::Text), field("pattern", ResultKind::Text), field("flags", ResultKind::Text), field("limit", ResultKind::Number)], pure: true, introduced_in: 6,
        summary: "Splits text by bounded regex matches with a bounded result count.",
        example: r#"{"$regexSplit":{"value":"a,b","pattern":","}}"#,
    },
    RegexTest {
        name: "$regexTest", shape: OperatorShape::Object { required: &["pattern", "value"], optional: &[] }, result: ResultKind::Boolean,
        arguments: &[], fields: &[field("pattern", ResultKind::Text), field("value", ResultKind::Text)], pure: true, introduced_in: 3,
        summary: "Tests bounded text against a linear-time regular expression.",
        example: r#"{"$regexTest":{"pattern":"^hello$","value":"hello"}}"#,
    },

    Rename {
        name: "$rename", shape: OperatorShape::Object { required: &["from", "oldKey", "newKey"], optional: &[] }, result: ResultKind::Object,
        arguments: &[], fields: &[field("from", ResultKind::Object), field("oldKey", ResultKind::Text), field("newKey", ResultKind::Text)], pure: true, introduced_in: 6,
        summary: "Renames a top-level object key without mutating the input.",
        example: r#"{"$rename":{"from":{"a":1},"oldKey":"a","newKey":"b"}}"#,
    },
    Repeat {
        name: "$repeat", shape: OperatorShape::Object { required: &["value", "count"], optional: &[] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Text), field("count", ResultKind::Number)], pure: true, introduced_in: 6,
        summary: "Repeats text a bounded number of times.",
        example: r#"{"$repeat":{"value":"ab","count":2}}"#,
    },
    Replace {
        name: "$replace", shape: OperatorShape::FixedArray(3), result: ResultKind::Text,
        arguments: &[ResultKind::Any, ResultKind::Any, ResultKind::Any], fields: &[], pure: true, introduced_in: 2,
        summary: "Replaces each occurrence of a search string in a display value.",
        example: r#"{"$replace":["a-b","-","_"]}"#,
    },

    Reverse {
        name: "$reverse", shape: OperatorShape::Unary, result: ResultKind::Collection,
        arguments: &[ResultKind::Collection], fields: &[], pure: true, introduced_in: 3,
        summary: "Returns an array with its items in reverse order.",
        example: r#"{"$reverse":[[1,2]]}"#,
    },

    Right {
        name: "$right", shape: OperatorShape::FixedArray(2), result: ResultKind::Text,
        arguments: &[ResultKind::Text, ResultKind::Number], fields: &[], pure: true, introduced_in: 3,
        summary: "Returns the last count Unicode scalar values from a string.",
        example: r#"{"$right":["Flektor",3]}"#,
    },

    RightBytes {
        name: "$rightBytes", shape: OperatorShape::FixedArray(2), result: ResultKind::Text,
        arguments: &[ResultKind::Text, ResultKind::Number], fields: &[], pure: true, introduced_in: 3,
        summary: "Returns a UTF-8 string suffix by byte count at a character boundary.",
        example: r#"{"$rightBytes":["Flektor",3]}"#,
    },

    Round {
        name: "$round", shape: OperatorShape::Object { required: &["value"], optional: &["scale", "mode"] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("value", ResultKind::Number), field("scale", ResultKind::Number), field("mode", ResultKind::Text)], pure: true, introduced_in: 3,
        summary: "Rounds an exact decimal number at the requested scale and mode.",
        example: r#"{"$round":{"value":1.25,"scale":1,"mode":"HALF_EVEN"}}"#,
    },

    Set {
        name: "$set", shape: OperatorShape::Object { required: &["from", "path", "value"], optional: &[] }, result: ResultKind::Object,
        arguments: &[], fields: &[field("from", ResultKind::Object), field("path", ResultKind::Text), field("value", ResultKind::Any)], pure: true, introduced_in: 6,
        summary: "Returns an immutable object with one bounded path replaced or created.",
        example: r#"{"$set":{"from":{"a":1},"path":"b","value":2}}"#,
    },
    Sha256 {
        name: "$sha256", shape: OperatorShape::Unary, result: ResultKind::Text,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 2,
        summary: "Returns the SHA-256 digest of a canonical JSON value.",
        example: r#"{"$sha256":[{"a":1}]}"#,
    },

    Sha3_256 {
        name: "$sha3_256", shape: OperatorShape::Unary, result: ResultKind::Text,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 3,
        summary: "Returns the SHA3-256 digest of canonical JSON bytes.",
        example: r#"{"$sha3_256":[{"a":1}]}"#,
    },

    Sha512 {
        name: "$sha512", shape: OperatorShape::Unary, result: ResultKind::Text,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 3,
        summary: "Returns the SHA-512 digest of canonical JSON bytes.",
        example: r#"{"$sha512":[{"a":1}]}"#,
    },

    ShiftLeft {
        name: "$shiftLeft", shape: OperatorShape::FixedArray(2), result: ResultKind::Number,
        arguments: &[ResultKind::Number, ResultKind::Number], fields: &[], pure: true, introduced_in: 6,
        summary: "Shifts a signed 64-bit integer left by 0 through 63 bits.",
        example: r#"{"$shiftLeft":[2,3]}"#,
    },
    ShiftRight {
        name: "$shiftRight", shape: OperatorShape::FixedArray(2), result: ResultKind::Number,
        arguments: &[ResultKind::Number, ResultKind::Number], fields: &[], pure: true, introduced_in: 6,
        summary: "Arithmetic-shifts a signed 64-bit integer right by 0 through 63 bits.",
        example: r#"{"$shiftRight":[16,2]}"#,
    },
    Sign {
        name: "$sign", shape: OperatorShape::Unary, result: ResultKind::Number,
        arguments: &[ResultKind::Number], fields: &[], pure: true, introduced_in: 3,
        summary: "Returns -1, 0, or 1 according to the sign of a number.",
        example: r#"{"$sign":[-4]}"#,
    },

    Slice {
        name: "$slice", shape: OperatorShape::Object { required: &["from"], optional: &["start", "offset", "count"] }, result: ResultKind::Collection,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("start", ResultKind::Number), field("offset", ResultKind::Number), field("count", ResultKind::Number)], pure: true, introduced_in: 2,
        summary: "Returns a bounded slice of a collection.",
        example: r#"{"$slice":{"from":[1,2,3],"start":1,"count":1}}"#,
    },

    Slugify {
        name: "$slugify", shape: OperatorShape::Unary, result: ResultKind::Text,
        arguments: &[ResultKind::Text], fields: &[], pure: true, introduced_in: 6,
        summary: "Builds an ASCII slug using pinned NFKD normalization tables.",
        example: r#"{"$slugify":["Hello World"]}"#,
    },
    Some {
        name: "$some", shape: OperatorShape::Object { required: &["from", "where"], optional: &[] }, result: ResultKind::Boolean,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("where", ResultKind::Any)], pure: true, introduced_in: 3,
        summary: "Returns true when an item matches, stopping at the first match.",
        example: r#"{"$some":{"from":[1,2],"where":{"$eq":["@item",2]}}}"#,
    },

    Sort {
        name: "$sort", shape: OperatorShape::Object { required: &["from"], optional: &["by", "order"] }, result: ResultKind::Collection,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("by", ResultKind::Any), field("order", ResultKind::Text)], pure: true, introduced_in: 2,
        summary: "Stably sorts a collection by typed JSON order or one or more paths.",
        example: r#"{"$sort":{"from":[3,1,2],"order":"ASC"}}"#,
    },

    SortBy {
        name: "$sortBy", shape: OperatorShape::Object { required: &["from", "by"], optional: &[] }, result: ResultKind::Collection,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("by", ResultKind::Collection)], pure: true, introduced_in: 3,
        summary: "Stable-sorts items by typed multi-key paths, directions, and null placement.",
        example: r#"{"$sortBy":{"from":[{"n":2},{"n":1}],"by":[{"path":"n","order":"asc","nulls":"last"}]}}"#,
    },


    Split {
        name: "$split", shape: OperatorShape::Object { required: &["value", "separator"], optional: &["limit"] }, result: ResultKind::Collection,
        arguments: &[], fields: &[field("value", ResultKind::Text), field("separator", ResultKind::Text), field("limit", ResultKind::Number)], pure: true, introduced_in: 3,
        summary: "Splits text on a literal separator into a bounded array.",
        example: r#"{"$split":{"value":"a,b","separator":","}}"#,
    },

    Sqrt {
        name: "$sqrt", shape: OperatorShape::Unary, result: ResultKind::Number,
        arguments: &[ResultKind::Number], fields: &[], pure: true, introduced_in: 6,
        summary: "Returns a non-negative square root rounded to 18 decimal places.",
        example: r#"{"$sqrt":[4]}"#,
    },
    StartOfMonth {
        name: "$startOfMonth", shape: OperatorShape::Object { required: &["value"], optional: &[] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Any)], pure: true, introduced_in: 5,
        summary: "Returns the first calendar day of the input month as YYYY-MM-DD.",
        example: r#"{"$startOfMonth":{"value":"2024-02-18"}}"#,
    },

    StartsWith {
        name: "$startsWith", shape: OperatorShape::FixedArray(2), result: ResultKind::Boolean,
        arguments: &[ResultKind::Text, ResultKind::Text], fields: &[], pure: true, introduced_in: 3,
        summary: "Checks whether a string starts with a prefix.",
        example: r#"{"$startsWith":["flektor","fle"]}"#,
    },


    Stddev {
        name: "$stddev", shape: OperatorShape::Object { required: &["from"], optional: &[] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("from", ResultKind::Collection)], pure: true, introduced_in: 6,
        summary: "Returns population standard deviation rounded to 18 decimal places.",
        example: r#"{"$stddev":{"from":[1,3]}}"#,
    },
    Sub {
        name: "$sub", shape: OperatorShape::FixedArray(2), result: ResultKind::Number,
        arguments: &[ResultKind::Number, ResultKind::Number], fields: &[], pure: true, introduced_in: 3,
        summary: "Subtracts exact decimal numbers with checked overflow.",
        example: r#"{"$sub":[3,1]}"#,
    },

    Substring {
        name: "$substring", shape: OperatorShape::Object { required: &["value", "start"], optional: &["count"] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Text), field("start", ResultKind::Number), field("count", ResultKind::Number)], pure: true, introduced_in: 3,
        summary: "Returns a bounded substring by Unicode scalar indices.",
        example: r#"{"$substring":{"value":"Flektor","start":1,"count":3}}"#,
    },

    SubstringBytes {
        name: "$substringBytes", shape: OperatorShape::Object { required: &["value", "start"], optional: &["count"] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Text), field("start", ResultKind::Number), field("count", ResultKind::Number)], pure: true, introduced_in: 3,
        summary: "Returns a UTF-8 substring by byte indices at character boundaries.",
        example: r#"{"$substringBytes":{"value":"Flektor","start":1,"count":3}}"#,
    },

    Sum {
        name: "$sum", shape: OperatorShape::Aggregate, result: ResultKind::Number,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("where", ResultKind::Any), field("select", ResultKind::Any)], pure: true, introduced_in: 2,
        summary: "Sums selected numeric values.",
        example: r#"{"$sum":{"from":[2,4]}}"#,
    },

    SumBy {
        name: "$sumBy", shape: OperatorShape::Object { required: &["from", "select"], optional: &["where"] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("select", ResultKind::Any), field("where", ResultKind::Any)], pure: true, introduced_in: 6,
        summary: "Returns the exact sum of a projected numeric selection.",
        example: r#"{"$sumBy":{"from":[2,4],"select":"@item"}}"#,
    },
    Switch {
        name: "$switch", shape: OperatorShape::Object { required: &["value", "cases"], optional: &["default"] }, result: ResultKind::Any,
        arguments: &[], fields: &[field("value", ResultKind::Any), field("cases", ResultKind::Collection), field("default", ResultKind::Any)], pure: true, introduced_in: 6,
        summary: "Selects the first case whose value is canonically equal to the input.",
        example: r#"{"$switch":{"value":2,"cases":[{"when":2,"then":"two"}],"default":"other"}}"#,
    },
    Take {
        name: "$take", shape: OperatorShape::Object { required: &["from", "count"], optional: &[] }, result: ResultKind::Collection,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("count", ResultKind::Number)], pure: true, introduced_in: 3,
        summary: "Returns at most count leading items from an array.",
        example: r#"{"$take":{"from":[1,2,3],"count":2}}"#,
    },

    Template {
        name: "$template", shape: OperatorShape::Object { required: &["template", "values"], optional: &["escape", "defaults"] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("template", ResultKind::Text), field("values", ResultKind::Object), field("escape", ResultKind::Text), field("defaults", ResultKind::Object)], pure: true, introduced_in: 6,
        summary: "Substitutes bounded object paths into a pre-parsed template.",
        example: r#"{"$template":{"template":"Hello {{name}}","values":{"name":"Ada"}}}"#,
    },
    TimeAdd {
        name: "$timeAdd", shape: OperatorShape::Object { required: &["value", "duration"], optional: &["zone"] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Text), field("duration", ResultKind::Text), field("zone", ResultKind::Text)], pure: true, introduced_in: 5,
        summary: "Adds an ISO 8601 duration using calendar units in a named zone and elapsed clock units; week durations stand alone.",
        example: r#"{"$timeAdd":{"value":"2025-01-31T12:00:00Z","duration":"P1M"}}"#,
    },

    TimeBetween {
        name: "$timeBetween", shape: OperatorShape::Object { required: &["value", "start", "end"], optional: &[] }, result: ResultKind::Boolean,
        arguments: &[], fields: &[field("value", ResultKind::Text), field("start", ResultKind::Text), field("end", ResultKind::Text)], pure: true, introduced_in: 5,
        summary: "Tests whether an RFC 3339 instant is within inclusive bounds.",
        example: r#"{"$timeBetween":{"value":"2025-01-02T00:00:00Z","start":"2025-01-01T00:00:00Z","end":"2025-01-03T00:00:00Z"}}"#,
    },

    TimeCompare {
        name: "$timeCompare", shape: OperatorShape::Object { required: &["left", "right"], optional: &[] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("left", ResultKind::Text), field("right", ResultKind::Text)], pure: true, introduced_in: 5,
        summary: "Compares two RFC 3339 instants and returns -1, 0, or 1.",
        example: r#"{"$timeCompare":{"left":"2025-01-01T00:00:00Z","right":"2025-01-02T00:00:00Z"}}"#,
    },

    TimeDiff {
        name: "$timeDiff", shape: OperatorShape::Object { required: &["from", "to"], optional: &["unit"] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("from", ResultKind::Text), field("to", ResultKind::Text), field("unit", ResultKind::Text)], pure: true, introduced_in: 5,
        summary: "Returns a signed elapsed instant difference, truncated toward zero in the selected unit.",
        example: r#"{"$timeDiff":{"from":"2025-01-01T00:00:00Z","to":"2025-01-01T00:00:02Z"}}"#,
    },

    TimeFormat {
        name: "$timeFormat", shape: OperatorShape::Object { required: &["value", "format"], optional: &["zone"] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Text), field("format", ResultKind::Text), field("zone", ResultKind::Text)], pure: true, introduced_in: 5,
        summary: "Formats an RFC 3339 instant with one of the documented date-time patterns.",
        example: r#"{"$timeFormat":{"value":"2025-01-02T03:04:05Z","format":"YYYY-MM-DDTHH:mm:ssZ"}}"#,
    },

    TimeParse {
        name: "$timeParse", shape: OperatorShape::Object { required: &["value"], optional: &["format", "zone"] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Text), field("format", ResultKind::Text), field("zone", ResultKind::Text)], pure: true, introduced_in: 5,
        summary: "Parses RFC 3339 or a documented date-time pattern and returns a UTC RFC 3339 instant.",
        example: r#"{"$timeParse":{"value":"2025-01-02T03:04:05Z"}}"#,
    },

    TimeToEpoch {
        name: "$timeToEpoch", shape: OperatorShape::Object { required: &["value"], optional: &["unit"] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("value", ResultKind::Text), field("unit", ResultKind::Text)], pure: true, introduced_in: 5,
        summary: "Converts an RFC 3339 instant to checked Unix seconds or milliseconds, truncated toward zero.",
        example: r#"{"$timeToEpoch":{"value":"1970-01-01T00:00:01Z"}}"#,
    },

    TimeTruncate {
        name: "$timeTruncate", shape: OperatorShape::Object { required: &["value", "unit"], optional: &["zone"] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Text), field("unit", ResultKind::Text), field("zone", ResultKind::Text)], pure: true, introduced_in: 5,
        summary: "Truncates an RFC 3339 instant to a calendar boundary and returns UTC.",
        example: r#"{"$timeTruncate":{"value":"2025-01-02T03:04:05Z","unit":"day"}}"#,
    },


    ToDecimal {
        name: "$toDecimal", shape: OperatorShape::Unary, result: ResultKind::Number,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 2,
        summary: "Returns a value using the decimal numeric representation.",
        example: r#"{"$toDecimal":[1.25]}"#,
    },

    ToInt {
        name: "$toInt", shape: OperatorShape::Unary, result: ResultKind::Number,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 2,
        summary: "Truncates a numeric value to a signed 64-bit integer.",
        example: r#"{"$toInt":[3.8]}"#,
    },

    ToNumber {
        name: "$toNumber", shape: OperatorShape::Unary, result: ResultKind::Number,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 2,
        summary: "Converts a supported value to a floating-point number.",
        example: r#"{"$toNumber":["3.5"]}"#,
    },

    ToString {
        name: "$toString", shape: OperatorShape::Unary, result: ResultKind::Text,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 2,
        summary: "Converts a value to its display string.",
        example: r#"{"$toString":[3]}"#,
    },

    ToZone {
        name: "$toZone", shape: OperatorShape::Object { required: &["value", "zone"], optional: &[] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Text), field("zone", ResultKind::Text)], pure: true, introduced_in: 5,
        summary: "Formats an RFC 3339 instant with the offset of a pinned IANA time zone.",
        example: r#"{"$toZone":{"value":"2025-01-01T00:00:00Z","zone":"America/New_York"}}"#,
    },

    Trim {
        name: "$trim", shape: OperatorShape::Unary, result: ResultKind::Text,
        arguments: &[ResultKind::Text], fields: &[], pure: true, introduced_in: 3,
        summary: "Removes Unicode whitespace from both ends of a string.",
        example: r#"{"$trim":["  text  "]}"#,
    },

    TrimEnd {
        name: "$trimEnd", shape: OperatorShape::Unary, result: ResultKind::Text,
        arguments: &[ResultKind::Text], fields: &[], pure: true, introduced_in: 3,
        summary: "Removes Unicode whitespace from the end of a string.",
        example: r#"{"$trimEnd":["text  "]}"#,
    },

    TrimStart {
        name: "$trimStart", shape: OperatorShape::Unary, result: ResultKind::Text,
        arguments: &[ResultKind::Text], fields: &[], pure: true, introduced_in: 3,
        summary: "Removes Unicode whitespace from the start of a string.",
        example: r#"{"$trimStart":["  text"]}"#,
    },

    Trunc {
        name: "$trunc", shape: OperatorShape::Object { required: &["value"], optional: &["scale"] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("value", ResultKind::Number), field("scale", ResultKind::Number)], pure: true, introduced_in: 3,
        summary: "Truncates an exact decimal number toward zero at the requested scale.",
        example: r#"{"$trunc":{"value":1.29,"scale":1}}"#,
    },


    Truncate {
        name: "$truncate", shape: OperatorShape::Object { required: &["value", "length"], optional: &["suffix"] }, result: ResultKind::Text,
        arguments: &[], fields: &[field("value", ResultKind::Text), field("length", ResultKind::Number), field("suffix", ResultKind::Text)], pure: true, introduced_in: 6,
        summary: "Truncates text to a Unicode-scalar length and appends a bounded suffix.",
        example: r#"{"$truncate":{"value":"flektor","length":4}}"#,
    },
    TypeOf {
        name: "$typeOf", shape: OperatorShape::Unary, result: ResultKind::Text,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 3,
        summary: "Returns the JSON type name of a value.",
        example: r#"{"$typeOf":[null]}"#,
    },

    Unflatten {
        name: "$unflatten", shape: OperatorShape::Unary, result: ResultKind::Object,
        arguments: &[ResultKind::Object], fields: &[], pure: true, introduced_in: 6,
        summary: "Builds nested objects from escaped JSON Pointer paths.",
        example: r#"{"$unflatten":[{"/a/b":1}]}"#,
    },
    Union {
        name: "$union", shape: OperatorShape::FixedArray(2), result: ResultKind::Collection,
        arguments: &[ResultKind::Collection, ResultKind::Collection], fields: &[], pure: true, introduced_in: 6,
        summary: "Combines arrays while keeping first canonically unique occurrences.",
        example: r#"{"$union":[[1,2],[2,3]]}"#,
    },
    UniqueBy {
        name: "$uniqueBy", shape: OperatorShape::Object { required: &["from", "by"], optional: &[] }, result: ResultKind::Collection,
        arguments: &[], fields: &[field("from", ResultKind::Collection), field("by", ResultKind::Any)], pure: true, introduced_in: 6,
        summary: "Keeps the first item for each canonically unique projected key.",
        example: r#"{"$uniqueBy":{"from":[1,1,2],"by":"@item"}}"#,
    },
    Upper {
        name: "$upper", shape: OperatorShape::Unary, result: ResultKind::Text,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 2,
        summary: "Converts a value's display form to uppercase.",
        example: r#"{"$upper":["flektor"]}"#,
    },

    UriParse {
        name: "$uriParse", shape: OperatorShape::Unary, result: ResultKind::Object,
        arguments: &[ResultKind::Text], fields: &[], pure: true, introduced_in: 6,
        summary: "Parses an absolute URI into normalized fields without credentials.",
        example: r#"{"$uriParse":["https://example.com/a"]}"#,
    },
    UrlDecode {
        name: "$urlDecode", shape: OperatorShape::Unary, result: ResultKind::Text,
        arguments: &[ResultKind::Text], fields: &[], pure: true, introduced_in: 3,
        summary: "Decodes RFC 3986 percent-encoded component text.",
        example: r#"{"$urlDecode":["hello%20world"]}"#,
    },

    UrlDecodePath {
        name: "$urlDecodePath", shape: OperatorShape::Unary, result: ResultKind::Text,
        arguments: &[ResultKind::Text], fields: &[], pure: true, introduced_in: 3,
        summary: "Decodes RFC 3986 path text while preserving slash separators.",
        example: r#"{"$urlDecodePath":["a%20b/c"]}"#,
    },

    UrlEncode {
        name: "$urlEncode", shape: OperatorShape::Unary, result: ResultKind::Text,
        arguments: &[ResultKind::Text], fields: &[], pure: true, introduced_in: 3,
        summary: "Encodes text as an RFC 3986 URI component.",
        example: r#"{"$urlEncode":["hello world"]}"#,
    },

    UrlEncodePath {
        name: "$urlEncodePath", shape: OperatorShape::Unary, result: ResultKind::Text,
        arguments: &[ResultKind::Text], fields: &[], pure: true, introduced_in: 3,
        summary: "Encodes path text as RFC 3986 while preserving slash separators.",
        example: r#"{"$urlEncodePath":["a b/c"]}"#,
    },

    Uuid {
        name: "$uuid", shape: OperatorShape::FixedArray(0), result: ResultKind::Text,
        arguments: &[], fields: &[], pure: true, introduced_in: 3,
        summary: "Returns a stable UUID derived from execution, node, and activation identity.",
        example: r#"{"$uuid":[]}"#,
    },

    UuidV5 {
        name: "$uuidV5", shape: OperatorShape::FixedArray(2), result: ResultKind::Text,
        arguments: &[ResultKind::Text, ResultKind::Text], fields: &[], pure: true, introduced_in: 6,
        summary: "Returns the UUID version 5 for a namespace UUID and name.",
        example: r#"{"$uuidV5":["6ba7b810-9dad-11d1-80b4-00c04fd430c8","flektor"]}"#,
    },
    Values {
        name: "$values", shape: OperatorShape::Unary, result: ResultKind::Collection,
        arguments: &[ResultKind::Object], fields: &[], pure: true, introduced_in: 3,
        summary: "Returns object values in canonical key order.",
        example: r#"{"$values":[{"a":1}]}"#,
    },
    Variance {
        name: "$variance", shape: OperatorShape::Object { required: &["from"], optional: &[] }, result: ResultKind::Number,
        arguments: &[], fields: &[field("from", ResultKind::Collection)], pure: true, introduced_in: 6,
        summary: "Returns population variance rounded to 18 decimal places.",
        example: r#"{"$variance":{"from":[1,3]}}"#,
    },
    WeightedPick {
        name: "$weightedPick", shape: OperatorShape::Object { required: &["value", "salt", "choices"], optional: &[] }, result: ResultKind::Any,
        arguments: &[], fields: &[field("value", ResultKind::Any), field("salt", ResultKind::Text), field("choices", ResultKind::Collection)], pure: true, introduced_in: 9,
        summary: "Selects a value from bounded integer weights using a stable canonical key.",
        example: r#"{"$weightedPick":{"value":"tenant-1","salt":"policy-7","choices":[["12",80],["13",20]]}}"#,
    },
    XmlParse {
        name: "$xmlParse", shape: OperatorShape::Unary, result: ResultKind::Object,
        arguments: &[ResultKind::Text], fields: &[], pure: true, introduced_in: 6,
        summary: "Parses a bounded XML element tree with DTDs and entity declarations disabled.",
        example: r#"{"$xmlParse":["<item>value</item>"]}"#,
    },
    Xor {
        name: "$xor", shape: OperatorShape::FixedArray(2), result: ResultKind::Boolean,
        arguments: &[ResultKind::Any, ResultKind::Any], fields: &[], pure: true, introduced_in: 6,
        summary: "Returns true when exactly one input is truthy.",
        example: r#"{"$xor":[true,false]}"#,
    },
    Xxhash {
        name: "$xxhash", shape: OperatorShape::Unary, result: ResultKind::Text,
        arguments: &[ResultKind::Any], fields: &[], pure: true, introduced_in: 6,
        summary: "Returns lowercase xxHash64 hex for canonical JSON bytes with seed zero.",
        example: r#"{"$xxhash":["value"]}"#,
    },
    Zip {
        name: "$zip", shape: OperatorShape::FixedArray(2), result: ResultKind::Collection,
        arguments: &[ResultKind::Collection, ResultKind::Collection], fields: &[], pure: true, introduced_in: 6,
        summary: "Pairs two arrays and truncates to the shorter input.",
        example: r#"{"$zip":[[1,2],["a"]]}"#,
    },
}

impl OperatorCatalog {
    /// Looks up an operator by its case-insensitive canonical name.
    pub fn lookup(operator: &str) -> Option<&'static OperatorDescriptor> {
        let candidate = operator.trim();
        OPERATORS
            .iter()
            .find(|descriptor| descriptor.name.eq_ignore_ascii_case(candidate))
    }

    /// Returns whether the supplied key names a catalog operator.
    pub fn is_operator(key: &str) -> bool {
        OperatorCatalog::lookup(key).is_some()
    }

    /// Returns the canonical operator name when the input is recognized.
    pub fn canonical_name(operator: &str) -> Option<Cow<'static, str>> {
        OperatorCatalog::lookup(operator).map(|descriptor| Cow::Borrowed(descriptor.name))
    }

    /// Iterates over canonical operator names in catalog order.
    pub fn names() -> impl Iterator<Item = &'static str> {
        OPERATORS.iter().map(|descriptor| descriptor.name)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CATALOG_VERSION, OPERATORS, OperatorCatalog, OperatorId, OperatorShape, ResultKind,
    };
    use std::collections::{BTreeSet, HashMap};

    use crate::ExprPlan;
    use flektor_contracts::domain::runtime::{SecretMode, SecretScope, SecretString};

    #[test]
    fn every_shape_reports_the_arity_it_declares() {
        let shapes = [
            (OperatorShape::Unary, Some(1)),
            (OperatorShape::FixedArray(3), Some(3)),
            (OperatorShape::VariadicArray, None),
            (
                OperatorShape::Object {
                    required: &["from"],
                    optional: &[],
                },
                None,
            ),
            (OperatorShape::Aggregate, None),
            (OperatorShape::Formula, None),
        ];
        for (shape, expected) in shapes {
            let arity = match shape {
                OperatorShape::Unary => Some(1),
                OperatorShape::FixedArray(length) => Some(length),
                _ => None,
            };
            assert_eq!(arity, expected);
        }
    }

    #[test]
    fn the_canonical_name_of_an_operator_is_its_declared_spelling() {
        assert_eq!(
            OperatorCatalog::canonical_name("$TONUMBER").as_deref(),
            Some("$toNumber")
        );
        assert!(OperatorCatalog::canonical_name("$nope").is_none());
    }

    #[test]
    fn every_descriptor_contains_the_complete_versioned_operator_description() {
        assert!(OPERATORS.iter().all(|item| {
            item.name == item.id.name()
                && !item.summary.is_empty()
                && !item.example.is_empty()
                && item.introduced_in > 0
        }));
        assert!(
            OPERATORS
                .iter()
                .any(|item| item.result == ResultKind::Boolean)
        );
        assert!(
            OPERATORS
                .iter()
                .any(|item| item.result == ResultKind::Collection)
        );
        assert!(
            OPERATORS
                .iter()
                .any(|item| item.result == ResultKind::Object)
        );
        assert!(OPERATORS.iter().any(|item| item.result == ResultKind::Text));
        assert!(OPERATORS.iter().any(|item| item.result == ResultKind::Any));
        #[cfg(feature = "decimal")]
        assert_eq!(CATALOG_VERSION, 9);
        #[cfg(not(feature = "decimal"))]
        assert_eq!(CATALOG_VERSION, 9);
        #[cfg(feature = "decimal")]
        assert!(OperatorCatalog::lookup("$decimal").is_some());
        #[cfg(not(feature = "decimal"))]
        assert!(OperatorCatalog::lookup("$decimal").is_none());
    }

    #[test]
    fn every_catalog_example_compiles_as_a_valid_expression() {
        for descriptor in OPERATORS {
            let example: serde_json::Value =
                serde_json::from_str(descriptor.example).expect("catalog example is valid JSON");
            ExprPlan::compile(&example).unwrap_or_else(|error| {
                panic!("{} example must compile: {error}", descriptor.name)
            });
        }
    }

    #[test]
    fn every_catalog_example_evaluates_through_the_expression_engine() {
        use crate::{Env, Environment, ExprPlan, FunctionAnswer, FunctionCall, FunctionResolver};
        use flektor_contracts::domain::context::ExecutionContext;
        use flektor_contracts::domain::workflow::WorkflowFunction;

        struct CatalogFunctions;
        impl FunctionResolver for CatalogFunctions {
            fn resolve(&self, call: &FunctionCall) -> FunctionAnswer {
                FunctionAnswer::Ready(serde_json::json!({"name":call.name,"args":call.args}))
            }
        }

        let now = chrono::DateTime::parse_from_rfc3339("2026-01-02T03:04:05Z")
            .expect("timestamp")
            .with_timezone(&chrono::Utc);
        let base_environment = Environment {
            function_declarations: vec![WorkflowFunction {
                name: "app.double".into(),
                version: "1".into(),
                args: 1,
                args_schema: None,
                result_schema: None,
            }],
            execution: ExecutionContext {
                now: Some(now),
                ..ExecutionContext::default()
            },
            ..Environment::default()
        };
        let secrets = SecretScope::new(HashMap::from([(
            "signing".to_owned(),
            SecretString::new("catalog-example-key"),
        )]));
        let resolver = CatalogFunctions;
        let environment = Env {
            secrets: SecretMode::Expose(&secrets),
            ..base_environment.as_env()
        }
        .with_function_resolver(&resolver);

        for descriptor in OPERATORS {
            let example: serde_json::Value =
                serde_json::from_str(descriptor.example).expect("catalog example is valid JSON");
            ExprPlan::compile(&example)
                .and_then(|plan| plan.evaluate(&environment))
                .unwrap_or_else(|error| {
                    panic!("{} example must evaluate: {error}", descriptor.name)
                });
        }
    }

    #[test]
    fn the_catalog_covers_every_operator_the_evaluator_dispatches() {
        let implementation = [
            include_str!("operators.rs"),
            include_str!("operators/date_time.rs"),
            include_str!("operators/extended/mod.rs"),
            include_str!("operators/extended/collections.rs"),
            include_str!("operators/extended/formats.rs"),
            include_str!("operators/extended/numeric.rs"),
            include_str!("operators/extended/objects.rs"),
            include_str!("operators/extended/statistics.rs"),
            include_str!("operators/extended/text.rs"),
            include_str!("operators/extended/template.rs"),
            include_str!("operators/tier1.rs"),
            include_str!("aggregate.rs"),
            include_str!("plan/operator_eval.rs"),
            include_str!("plan/durable.rs"),
        ]
        .concat()
        .to_ascii_lowercase();
        let missing = OperatorCatalog::names()
            .filter(|name| {
                let descriptor = OperatorCatalog::lookup(name).expect("catalog name resolves");
                !implementation
                    .contains(&format!("operatorid::{:?}", descriptor.id).to_ascii_lowercase())
            })
            .collect::<Vec<_>>();
        assert!(
            missing.is_empty(),
            "the catalog declares unevaluated operators: {missing:?}"
        );
    }

    #[test]
    fn every_operator_is_unique_and_prefixed() {
        let unique: BTreeSet<String> = OPERATORS
            .iter()
            .map(|descriptor| descriptor.name.to_ascii_lowercase())
            .collect();
        assert_eq!(unique.len(), OPERATORS.len());
        assert!(
            OPERATORS
                .iter()
                .all(|descriptor| descriptor.name.starts_with('$'))
        );
    }

    #[test]
    fn the_catalog_is_ordered_so_diffs_stay_legible() {
        let names: Vec<_> = OPERATORS
            .iter()
            .map(|descriptor| descriptor.name.to_ascii_lowercase())
            .collect();
        let mut sorted = names.clone();
        sorted.sort();
        assert_eq!(names, sorted);
    }

    #[test]
    fn lookup_ignores_case_and_ids_are_stable() {
        assert_eq!(
            OperatorCatalog::lookup("$TONUMBER").map(|item| item.id),
            Some(OperatorId::ToNumber)
        );
        assert_eq!(
            OperatorCatalog::lookup("  $sum  ").map(|item| item.name),
            Some("$sum")
        );
        assert!(OperatorCatalog::lookup("$nope").is_none());
    }

    #[test]
    fn time_is_the_only_impure_operator_in_the_current_catalog() {
        assert_eq!(
            OPERATORS
                .iter()
                .filter(|descriptor| !descriptor.pure)
                .map(|descriptor| descriptor.id)
                .collect::<Vec<_>>(),
            vec![OperatorId::Now]
        );
    }
}
