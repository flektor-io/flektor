use std::collections::HashMap;
use std::io::{Result as IoResult, Write};
use std::mem::take as MemTake;

use serde_json::Value;

use crate::{CallKey, ExprError, FunctionCall};

/// Default maximum expression evaluation steps.
pub const DEFAULT_MAX_EVALUATION_STEPS: usize = 100_000;
/// Default maximum serialized expression output size, in bytes.
pub const DEFAULT_MAX_EVALUATION_OUTPUT_BYTES: usize = 4 * 1024 * 1024;
/// Largest supported evaluation step budget.
pub const MAX_EVALUATION_STEPS: usize = 1_000_000;
/// Largest supported serialized output budget, in bytes.
pub const MAX_EVALUATION_OUTPUT_BYTES: usize = 64 * 1024 * 1024;
/// Default number of distinct function calls allowed per expression evaluation.
pub const DEFAULT_MAX_FUNCTION_CALLS: usize = 64;
/// Default maximum serialized argument bytes for one function call.
pub const DEFAULT_MAX_FUNCTION_ARGUMENT_BYTES: usize = 256 * 1024;
/// Default maximum serialized result bytes for one function call.
pub const DEFAULT_MAX_FUNCTION_RESULT_BYTES: usize = 256 * 1024;
/// Default maximum asynchronous resolution rounds for one expression evaluation.
pub const DEFAULT_MAX_FUNCTION_ROUNDS: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Per-evaluation limits for work and serialized output size.
pub struct EvaluationLimits {
    /// Maximum number of expression evaluation steps.
    pub max_steps: usize,
    /// Maximum number of serialized output bytes.
    pub max_output_bytes: usize,
    /// Maximum number of distinct function calls in one evaluation.
    pub max_function_calls: usize,
    /// Maximum serialized argument size for one function call.
    pub max_function_arg_bytes: usize,
    /// Maximum serialized result size for one function call.
    pub max_function_result_bytes: usize,
    /// Maximum number of asynchronous function resolution rounds.
    pub max_function_rounds: usize,
}

impl EvaluationLimits {
    /// Creates limits that can be checked against the supported ceilings.
    pub const fn new(max_steps: usize, max_output_bytes: usize) -> Self {
        Self {
            max_steps,
            max_output_bytes,
            max_function_calls: DEFAULT_MAX_FUNCTION_CALLS,
            max_function_arg_bytes: DEFAULT_MAX_FUNCTION_ARGUMENT_BYTES,
            max_function_result_bytes: DEFAULT_MAX_FUNCTION_RESULT_BYTES,
            max_function_rounds: DEFAULT_MAX_FUNCTION_ROUNDS,
        }
    }

    /// Sets the function call and round ceilings while retaining the evaluation limits.
    pub const fn with_function_limits(
        mut self,
        max_function_calls: usize,
        max_function_arg_bytes: usize,
        max_function_result_bytes: usize,
        max_function_rounds: usize,
    ) -> Self {
        self.max_function_calls = max_function_calls;
        self.max_function_arg_bytes = max_function_arg_bytes;
        self.max_function_result_bytes = max_function_result_bytes;
        self.max_function_rounds = max_function_rounds;
        self
    }

    /// Rejects budgets that exceed the engine's maximum supported limits.
    pub fn validate(self) -> Result<Self, ExprError> {
        if self.max_steps > MAX_EVALUATION_STEPS {
            return Err(ExprError::BudgetLimitTooHigh {
                budget: "steps",
                maximum: MAX_EVALUATION_STEPS,
            });
        }
        if self.max_output_bytes > MAX_EVALUATION_OUTPUT_BYTES {
            return Err(ExprError::BudgetLimitTooHigh {
                budget: "outputBytes",
                maximum: MAX_EVALUATION_OUTPUT_BYTES,
            });
        }
        for (budget, value, maximum) in [
            ("functionCalls", self.max_function_calls, 4_096),
            (
                "functionArgBytes",
                self.max_function_arg_bytes,
                MAX_EVALUATION_OUTPUT_BYTES,
            ),
            (
                "functionResultBytes",
                self.max_function_result_bytes,
                MAX_EVALUATION_OUTPUT_BYTES,
            ),
            ("functionRounds", self.max_function_rounds, 64),
        ] {
            if value > maximum {
                return Err(ExprError::BudgetLimitTooHigh { budget, maximum });
            }
        }
        Ok(self)
    }
}

impl Default for EvaluationLimits {
    fn default() -> Self {
        Self::new(
            DEFAULT_MAX_EVALUATION_STEPS,
            DEFAULT_MAX_EVALUATION_OUTPUT_BYTES,
        )
    }
}

#[derive(Debug)]
pub(crate) struct EvaluationBudget {
    limits: EvaluationLimits,
    steps: usize,
    output_bytes: usize,
    function_calls: Vec<CallKey>,
    pending_functions: Vec<FunctionCall>,
    function_results: HashMap<CallKey, Value>,
}

impl EvaluationBudget {
    pub(crate) fn new(limits: EvaluationLimits) -> Result<Self, ExprError> {
        Ok(Self {
            limits: limits.validate()?,
            steps: 0,
            output_bytes: 0,
            function_calls: Vec::new(),
            pending_functions: Vec::new(),
            function_results: HashMap::new(),
        })
    }

    pub(crate) fn charge_steps(&mut self, count: usize) -> Result<(), ExprError> {
        self.steps = self
            .steps
            .checked_add(count)
            .ok_or(ExprError::BudgetExceeded { budget: "steps" })?;
        if self.steps > self.limits.max_steps {
            return Err(ExprError::BudgetExceeded { budget: "steps" });
        }
        Ok(())
    }

    pub(crate) fn charge_output(&mut self, value: &Value) -> Result<(), ExprError> {
        let bytes = Self::serialized_size(value)?;
        self.output_bytes =
            self.output_bytes
                .checked_add(bytes)
                .ok_or(ExprError::BudgetExceeded {
                    budget: "outputBytes",
                })?;
        if self.output_bytes > self.limits.max_output_bytes {
            return Err(ExprError::BudgetExceeded {
                budget: "outputBytes",
            });
        }
        Ok(())
    }

    pub(crate) fn charge_function_call(&mut self, call: &FunctionCall) -> Result<bool, ExprError> {
        let arg_bytes = Self::serialized_size(&Value::Array(call.args.clone()))?;
        if arg_bytes > self.limits.max_function_arg_bytes {
            return Err(ExprError::BudgetExceeded {
                budget: "functionArgBytes",
            });
        }
        if self.function_calls.contains(&call.key) {
            return Ok(false);
        }
        if self.function_calls.len() >= self.limits.max_function_calls {
            return Err(ExprError::BudgetExceeded {
                budget: "functionCalls",
            });
        }
        self.function_calls.push(call.key.clone());
        Ok(true)
    }

    pub(crate) fn charge_function_result(&mut self, result: &Value) -> Result<(), ExprError> {
        if Self::serialized_size(result)? > self.limits.max_function_result_bytes {
            return Err(ExprError::BudgetExceeded {
                budget: "functionResultBytes",
            });
        }
        self.charge_output(result)
    }

    pub(crate) fn function_result(&self, key: &CallKey) -> Option<&Value> {
        self.function_results.get(key)
    }

    pub(crate) fn cache_function_result(&mut self, key: CallKey, value: Value) {
        self.function_results.insert(key, value);
    }

    pub(crate) fn function_pending(&self, key: &CallKey) -> bool {
        self.pending_functions
            .iter()
            .any(|pending| pending.key == *key)
    }

    pub(crate) fn record_pending_function(&mut self, call: FunctionCall) {
        if !self
            .pending_functions
            .iter()
            .any(|pending| pending.key == call.key)
        {
            self.pending_functions.push(call);
        }
    }

    pub(crate) fn pending_function_count(&self) -> usize {
        self.pending_functions.len()
    }

    pub(crate) fn take_pending_functions(&mut self) -> Vec<FunctionCall> {
        MemTake(&mut self.pending_functions)
    }

    pub(crate) fn ensure_output_size(&self, value: &Value) -> Result<(), ExprError> {
        let bytes = Self::serialized_size(value)?;
        if bytes > self.limits.max_output_bytes {
            return Err(ExprError::BudgetExceeded {
                budget: "outputBytes",
            });
        }
        Ok(())
    }

    pub(crate) fn serialized_size(value: &Value) -> Result<usize, ExprError> {
        let mut counter = SizeCounter::default();
        serde_json::to_writer(&mut counter, value).map_err(|_| ExprError::OutputSizeOverflow)?;
        if counter.overflowed {
            return Err(ExprError::OutputSizeOverflow);
        }
        Ok(counter.bytes)
    }

    pub(crate) fn ensure_output_array_append(
        &self,
        serialized_bytes: &mut usize,
        is_first: bool,
        value: &Value,
    ) -> Result<(), ExprError> {
        let item_bytes = Self::serialized_size(value)?;
        let next = serialized_bytes
            .checked_add(usize::from(!is_first))
            .and_then(|bytes| bytes.checked_add(item_bytes))
            .ok_or(ExprError::OutputSizeOverflow)?;
        self.ensure_output_bytes(next)?;
        *serialized_bytes = next;
        Ok(())
    }

    pub(crate) fn ensure_output_array_string_append(
        &self,
        serialized_bytes: &mut usize,
        is_first: bool,
        value: &str,
    ) -> Result<(), ExprError> {
        let item_bytes = Self::escaped_string_part_size(value)?
            .checked_add(2)
            .ok_or(ExprError::OutputSizeOverflow)?;
        let next = serialized_bytes
            .checked_add(usize::from(!is_first))
            .and_then(|bytes| bytes.checked_add(item_bytes))
            .ok_or(ExprError::OutputSizeOverflow)?;
        self.ensure_output_bytes(next)?;
        *serialized_bytes = next;
        Ok(())
    }

    pub(crate) fn ensure_output_array_pair_append(
        &self,
        serialized_bytes: &mut usize,
        is_first: bool,
        key: &str,
        value: &Value,
    ) -> Result<(), ExprError> {
        let key_bytes = Self::escaped_string_part_size(key)?
            .checked_add(2)
            .ok_or(ExprError::OutputSizeOverflow)?;
        let pair_bytes = key_bytes
            .checked_add(Self::serialized_size(value)?)
            .and_then(|bytes| bytes.checked_add(3))
            .ok_or(ExprError::OutputSizeOverflow)?;
        let next = serialized_bytes
            .checked_add(usize::from(!is_first))
            .and_then(|bytes| bytes.checked_add(pair_bytes))
            .ok_or(ExprError::OutputSizeOverflow)?;
        self.ensure_output_bytes(next)?;
        *serialized_bytes = next;
        Ok(())
    }

    pub(crate) fn ensure_output_object_append(
        &self,
        serialized_bytes: &mut usize,
        is_first: bool,
        key: &str,
        value: &Value,
    ) -> Result<(), ExprError> {
        let key_bytes = Self::escaped_string_part_size(key)?
            .checked_add(2)
            .ok_or(ExprError::OutputSizeOverflow)?;
        let value_bytes = Self::serialized_size(value)?;
        let next = serialized_bytes
            .checked_add(usize::from(!is_first))
            .and_then(|bytes| bytes.checked_add(key_bytes))
            .and_then(|bytes| bytes.checked_add(1))
            .and_then(|bytes| bytes.checked_add(value_bytes))
            .ok_or(ExprError::OutputSizeOverflow)?;
        self.ensure_output_bytes(next)?;
        *serialized_bytes = next;
        Ok(())
    }

    pub(crate) fn ensure_output_object_string_append(
        &self,
        serialized_bytes: &mut usize,
        is_first: bool,
        key: &str,
        value: &str,
    ) -> Result<(), ExprError> {
        let key_bytes = Self::escaped_string_part_size(key)?
            .checked_add(2)
            .ok_or(ExprError::OutputSizeOverflow)?;
        let value_bytes = Self::escaped_string_part_size(value)?
            .checked_add(2)
            .ok_or(ExprError::OutputSizeOverflow)?;
        let next = serialized_bytes
            .checked_add(usize::from(!is_first))
            .and_then(|bytes| bytes.checked_add(key_bytes))
            .and_then(|bytes| bytes.checked_add(1))
            .and_then(|bytes| bytes.checked_add(value_bytes))
            .ok_or(ExprError::OutputSizeOverflow)?;
        self.ensure_output_bytes(next)?;
        *serialized_bytes = next;
        Ok(())
    }

    pub(crate) fn ensure_output_object_array_item_append(
        &self,
        serialized_bytes: &mut usize,
        is_first_group: bool,
        is_first_item: bool,
        key: &str,
        value: &Value,
    ) -> Result<(), ExprError> {
        let item_bytes = Self::serialized_size(value)?;
        let next = if is_first_item {
            let key_bytes = Self::escaped_string_part_size(key)?
                .checked_add(2)
                .ok_or(ExprError::OutputSizeOverflow)?;
            serialized_bytes
                .checked_add(usize::from(!is_first_group))
                .and_then(|bytes| bytes.checked_add(key_bytes))
                .and_then(|bytes| bytes.checked_add(1 + 1))
                .and_then(|bytes| bytes.checked_add(item_bytes))
                .and_then(|bytes| bytes.checked_add(1))
                .ok_or(ExprError::OutputSizeOverflow)?
        } else {
            serialized_bytes
                .checked_add(1)
                .and_then(|bytes| bytes.checked_add(item_bytes))
                .ok_or(ExprError::OutputSizeOverflow)?
        };
        self.ensure_output_bytes(next)?;
        *serialized_bytes = next;
        Ok(())
    }

    pub(crate) fn ensure_output_object_replace(
        &self,
        serialized_bytes: &mut usize,
        previous: &Value,
        replacement: &Value,
    ) -> Result<(), ExprError> {
        let previous_bytes = Self::serialized_size(previous)?;
        let replacement_bytes = Self::serialized_size(replacement)?;
        let next = serialized_bytes
            .checked_sub(previous_bytes)
            .and_then(|bytes| bytes.checked_add(replacement_bytes))
            .ok_or(ExprError::OutputSizeOverflow)?;
        self.ensure_output_bytes(next)?;
        *serialized_bytes = next;
        Ok(())
    }

    pub(crate) fn ensure_output_bytes(&self, bytes: usize) -> Result<(), ExprError> {
        let total = self
            .output_bytes
            .checked_add(bytes)
            .ok_or(ExprError::BudgetExceeded {
                budget: "outputBytes",
            })?;
        if total > self.limits.max_output_bytes {
            return Err(ExprError::BudgetExceeded {
                budget: "outputBytes",
            });
        }
        Ok(())
    }

    pub(crate) fn ensure_output_array<'value>(
        &self,
        values: impl IntoIterator<Item = &'value Value>,
    ) -> Result<(), ExprError> {
        let mut counter = SizeCounter::default();
        counter
            .write_all(b"[")
            .map_err(|_| ExprError::OutputSizeOverflow)?;
        let mut first = true;
        for value in values {
            if !first {
                counter
                    .write_all(b",")
                    .map_err(|_| ExprError::OutputSizeOverflow)?;
            }
            first = false;
            serde_json::to_writer(&mut counter, value)
                .map_err(|_| ExprError::OutputSizeOverflow)?;
        }
        counter
            .write_all(b"]")
            .map_err(|_| ExprError::OutputSizeOverflow)?;
        if counter.overflowed {
            return Err(ExprError::OutputSizeOverflow);
        }
        self.ensure_output_bytes(counter.bytes)
    }

    pub(crate) fn ensure_output_string_parts<I, S>(&self, parts: I) -> Result<(), ExprError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut bytes = 2usize;
        for part in parts {
            bytes = bytes
                .checked_add(Self::escaped_string_part_size(part.as_ref())?)
                .ok_or(ExprError::OutputSizeOverflow)?;
        }
        self.ensure_output_bytes(bytes)
    }

    pub(crate) fn ensure_output_case_mapping(
        &self,
        value: &str,
        uppercase: bool,
    ) -> Result<(), ExprError> {
        let mut bytes = 2usize;
        for character in value.chars() {
            if uppercase {
                for mapped in character.to_uppercase() {
                    bytes = bytes
                        .checked_add(Self::escaped_character_size(mapped))
                        .ok_or(ExprError::OutputSizeOverflow)?;
                }
            } else {
                for mapped in character.to_lowercase() {
                    bytes = bytes
                        .checked_add(Self::escaped_character_size(mapped))
                        .ok_or(ExprError::OutputSizeOverflow)?;
                }
            }
        }
        self.ensure_output_bytes(bytes)
    }

    pub(crate) fn ensure_output_replace(
        &self,
        source: &str,
        pattern: &str,
        replacement: &str,
    ) -> Result<(), ExprError> {
        let mut bytes = 2usize;
        if pattern.is_empty() {
            for character in source.chars() {
                bytes = bytes
                    .checked_add(Self::escaped_string_part_size(replacement)?)
                    .and_then(|bytes| bytes.checked_add(Self::escaped_character_size(character)))
                    .ok_or(ExprError::OutputSizeOverflow)?;
            }
            bytes = bytes
                .checked_add(Self::escaped_string_part_size(replacement)?)
                .ok_or(ExprError::OutputSizeOverflow)?;
        } else {
            let mut first = true;
            for part in source.split(pattern) {
                if !first {
                    bytes = bytes
                        .checked_add(Self::escaped_string_part_size(replacement)?)
                        .ok_or(ExprError::OutputSizeOverflow)?;
                }
                first = false;
                bytes = bytes
                    .checked_add(Self::escaped_string_part_size(part)?)
                    .ok_or(ExprError::OutputSizeOverflow)?;
            }
        }
        self.ensure_output_bytes(bytes)
    }

    pub(crate) fn ensure_output_join<'part>(
        &self,
        items: impl IntoIterator<Item = &'part str>,
        separator: &str,
    ) -> Result<(), ExprError> {
        let mut bytes = 2usize;
        let mut emitted = false;
        for item in items {
            if emitted {
                bytes = bytes
                    .checked_add(Self::escaped_string_part_size(separator)?)
                    .ok_or(ExprError::OutputSizeOverflow)?;
            }
            bytes = bytes
                .checked_add(Self::escaped_string_part_size(item)?)
                .ok_or(ExprError::OutputSizeOverflow)?;
            emitted = true;
        }
        self.ensure_output_bytes(bytes)
    }

    fn escaped_string_part_size(value: &str) -> Result<usize, ExprError> {
        value.chars().try_fold(0usize, |bytes, character| {
            bytes
                .checked_add(Self::escaped_character_size(character))
                .ok_or(ExprError::OutputSizeOverflow)
        })
    }

    fn escaped_character_size(character: char) -> usize {
        match character {
            '"' | '\\' | '\u{0008}' | '\u{000c}' | '\n' | '\r' | '\t' => 2,
            '\u{0000}'..='\u{001f}' => 6,
            _ => character.len_utf8(),
        }
    }
}

#[derive(Default)]
struct SizeCounter {
    bytes: usize,
    overflowed: bool,
}

impl Write for SizeCounter {
    fn write(&mut self, bytes: &[u8]) -> IoResult<usize> {
        if let Some(total) = self.bytes.checked_add(bytes.len()) {
            self.bytes = total;
        } else {
            self.bytes = usize::MAX;
            self.overflowed = true;
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> IoResult<()> {
        Ok(())
    }
}
