use std::cmp::Ordering;

use serde_json::Value;

use crate::ExprError;

use super::numeric::{Decimal, parse_integer, parse_json_value};
use super::{
    DecimalOptions, DecimalProgram, MAX_DECIMAL_DEPTH, MAX_DECIMAL_FORMULA_LEN, MAX_DECIMAL_NODES,
    MAX_DECIMAL_VARS, RoundingMode, decimal_error,
};

#[derive(Clone, Copy, Debug)]
pub(super) enum Instruction {
    Constant(StackValue),
    Variable(usize),
    Unary(UnaryOperator),
    Binary(BinaryOperator),
    Function(Function, usize),
    JumpIfFalse(usize),
    Jump(usize),
    ShortCircuitAnd(usize),
    ShortCircuitOr(usize),
    RequireBoolean,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum StackValue {
    Empty,
    Decimal(Decimal),
    Boolean(bool),
    Rounding(RoundingMode),
}

#[derive(Clone, Copy, Debug)]
pub(super) enum UnaryOperator {
    Positive,
    Negative,
    Not,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum BinaryOperator {
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
    Power,
    Equal,
    NotEqual,
    Less,
    LessEqual,
    Greater,
    GreaterEqual,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Function {
    Abs,
    Min,
    Max,
    Sum,
    Average,
    Floor,
    Ceiling,
    Truncate,
    Sign,
    Round,
    Clamp,
    Mod,
    Power,
    Sqrt,
    Exp,
    Ln,
    Log10,
    Cbrt,
    NthRoot,
}

#[derive(Clone, Copy, Debug)]
struct ParsedExpression {
    start: usize,
    constant: Option<StackValue>,
}

struct Parser<'a> {
    source: &'a str,
    bytes: &'a [u8],
    position: usize,
    variables: &'a [&'a str],
    options: DecimalOptions,
    instructions: Vec<Instruction>,
    nodes: usize,
}

pub(super) fn compile(
    formula: &str,
    variables: &[&str],
    options: DecimalOptions,
) -> Result<DecimalProgram, ExprError> {
    if formula.len() > MAX_DECIMAL_FORMULA_LEN {
        return Err(decimal_error("formula limit exceeded"));
    }
    if variables.len() > MAX_DECIMAL_VARS {
        return Err(decimal_error("variable limit exceeded"));
    }
    let mut parser = Parser {
        source: formula,
        bytes: formula.as_bytes(),
        position: 0,
        variables,
        options,
        instructions: Vec::new(),
        nodes: 0,
    };
    let _expression = parser.parse_expression(0, 0)?;
    parser.skip_whitespace();
    if parser.position != parser.bytes.len() {
        return Err(decimal_error("syntax error"));
    }
    if parser.instructions.is_empty() {
        return Err(decimal_error("syntax error"));
    }
    let mut used_variables = vec![false; variables.len()];
    for instruction in &parser.instructions {
        if let Instruction::Variable(index) = instruction {
            let used = used_variables
                .get_mut(*index)
                .ok_or_else(|| decimal_error("syntax error"))?;
            *used = true;
        }
    }
    let mut variable_slots = vec![usize::MAX; variables.len()];
    let mut compiled_variables = Vec::with_capacity(variables.len());
    for (index, used) in used_variables.into_iter().enumerate() {
        if used {
            variable_slots[index] = compiled_variables.len();
            compiled_variables.push(variables[index].to_owned());
        }
    }
    for instruction in &mut parser.instructions {
        if let Instruction::Variable(index) = instruction {
            *index = *variable_slots
                .get(*index)
                .filter(|slot| **slot != usize::MAX)
                .ok_or_else(|| decimal_error("syntax error"))?;
        }
    }
    validate_stack(&parser.instructions)?;
    Ok(DecimalProgram {
        instructions: parser.instructions,
        variables: compiled_variables,
        options,
    })
}

pub(super) fn evaluate(
    program: &DecimalProgram,
    values: &[Value],
) -> Result<StackValue, ExprError> {
    if values.len() != program.variables.len() {
        return Err(decimal_error("type error"));
    }
    let mut stack = [StackValue::Empty; MAX_DECIMAL_DEPTH];
    let mut len = 0usize;
    let mut instruction_index = 0usize;
    while let Some(instruction) = program.instructions.get(instruction_index).copied() {
        instruction_index += 1;
        match instruction {
            Instruction::Constant(value) => push(&mut stack, &mut len, value)?,
            Instruction::Variable(index) => {
                let value = values
                    .get(index)
                    .ok_or_else(|| decimal_error("type error"))?;
                let value =
                    parse_json_value(value, program.options.precision, program.options.rounding)?;
                push(&mut stack, &mut len, StackValue::Decimal(value))?;
            }
            Instruction::Unary(operator) => {
                let value = pop(&stack, &mut len)?;
                let result = evaluate_unary(operator, value)?;
                push(&mut stack, &mut len, result)?;
            }
            Instruction::Binary(operator) => {
                let right = pop(&stack, &mut len)?;
                let left = pop(&stack, &mut len)?;
                let result = evaluate_binary(operator, left, right, program.options)?;
                push(&mut stack, &mut len, result)?;
            }
            Instruction::Function(function, count) => {
                if len < count {
                    return Err(decimal_error("evaluation failed"));
                }
                let first = len - count;
                let result = evaluate_function(function, &stack[first..len], program.options)?;
                len = first;
                push(&mut stack, &mut len, result)?;
            }
            Instruction::JumpIfFalse(target) => {
                let condition = expect_boolean(pop(&stack, &mut len)?)?;
                if !condition {
                    instruction_index = target;
                }
            }
            Instruction::Jump(target) => instruction_index = target,
            Instruction::ShortCircuitAnd(target) => {
                let condition = expect_boolean(pop(&stack, &mut len)?)?;
                if !condition {
                    push(&mut stack, &mut len, StackValue::Boolean(false))?;
                    instruction_index = target;
                }
            }
            Instruction::ShortCircuitOr(target) => {
                let condition = expect_boolean(pop(&stack, &mut len)?)?;
                if condition {
                    push(&mut stack, &mut len, StackValue::Boolean(true))?;
                    instruction_index = target;
                }
            }
            Instruction::RequireBoolean => {
                let value = pop(&stack, &mut len)?;
                push(
                    &mut stack,
                    &mut len,
                    StackValue::Boolean(expect_boolean(value)?),
                )?;
            }
        }
    }
    if len != 1 {
        return Err(decimal_error("evaluation failed"));
    }
    Ok(stack[0])
}

impl Parser<'_> {
    fn parse_expression(
        &mut self,
        minimum_precedence: u8,
        depth: usize,
    ) -> Result<ParsedExpression, ExprError> {
        if depth > MAX_DECIMAL_DEPTH {
            return Err(decimal_error("depth limit exceeded"));
        }
        let mut left = self.parse_prefix(depth + 1)?;
        loop {
            self.skip_whitespace();
            if self.peek() == Some(b'?') && minimum_precedence <= 1 {
                left = self.parse_conditional(left, depth + 1)?;
                continue;
            }
            if let Some((operator, precedence, length)) = self.binary_operator()
                && precedence >= minimum_precedence
            {
                self.position += length;
                self.add_node()?;
                if matches!(operator, ParsedBinary::And | ParsedBinary::Or) {
                    left = self.parse_logical(left, operator, precedence, depth + 1)?;
                } else {
                    let right = self.parse_expression(
                        precedence + u8::from(!matches!(operator, ParsedBinary::Power)),
                        depth + 1,
                    )?;
                    left = self.combine_binary(left, right, BinaryOperator::try_from(operator)?)?;
                }
                continue;
            }
            break;
        }
        Ok(left)
    }

    fn parse_prefix(&mut self, depth: usize) -> Result<ParsedExpression, ExprError> {
        if depth > MAX_DECIMAL_DEPTH {
            return Err(decimal_error("depth limit exceeded"));
        }
        self.skip_whitespace();
        let start = self.instructions.len();
        match self.peek() {
            Some(b'+') | Some(b'-') | Some(b'!') => {
                let operator = match self.peek() {
                    Some(b'+') => UnaryOperator::Positive,
                    Some(b'-') => UnaryOperator::Negative,
                    _ => UnaryOperator::Not,
                };
                self.position += 1;
                self.add_node()?;
                let value = self.parse_expression(8, depth + 1)?;
                if let Some(constant) = value.constant
                    && let Ok(result) = evaluate_unary(operator, constant)
                {
                    self.instructions.truncate(start);
                    self.emit(Instruction::Constant(result))?;
                    return Ok(ParsedExpression {
                        start,
                        constant: Some(result),
                    });
                }
                self.emit(Instruction::Unary(operator))?;
                Ok(ParsedExpression {
                    start,
                    constant: None,
                })
            }
            Some(b'(') => {
                self.position += 1;
                let expression = self.parse_expression(0, depth + 1)?;
                self.skip_whitespace();
                if self.peek() != Some(b')') {
                    return Err(decimal_error("syntax error"));
                }
                self.position += 1;
                Ok(expression)
            }
            Some(b'0'..=b'9') | Some(b'.') => self.parse_number(start),
            Some(byte) if is_identifier_start(byte) => self.parse_identifier(start, depth + 1),
            _ => Err(decimal_error("syntax error")),
        }
    }

    fn parse_number(&mut self, start: usize) -> Result<ParsedExpression, ExprError> {
        let token_start = self.position;
        let mut saw_digit = false;
        while self.peek().is_some_and(|byte| byte.is_ascii_digit()) {
            saw_digit = true;
            self.position += 1;
        }
        if self.peek() == Some(b'.') {
            self.position += 1;
            while self.peek().is_some_and(|byte| byte.is_ascii_digit()) {
                saw_digit = true;
                self.position += 1;
            }
        }
        if !saw_digit {
            return Err(decimal_error("syntax error"));
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.position += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.position += 1;
            }
            let exponent_start = self.position;
            while self.peek().is_some_and(|byte| byte.is_ascii_digit()) {
                self.position += 1;
            }
            if exponent_start == self.position {
                return Err(decimal_error("syntax error"));
            }
        }
        let text = &self.source[token_start..self.position];
        let value = Decimal::parse(text, self.options.precision, self.options.rounding)?;
        self.add_node()?;
        self.emit(Instruction::Constant(StackValue::Decimal(value)))?;
        Ok(ParsedExpression {
            start,
            constant: Some(StackValue::Decimal(value)),
        })
    }

    fn parse_identifier(
        &mut self,
        start: usize,
        depth: usize,
    ) -> Result<ParsedExpression, ExprError> {
        let token_start = self.position;
        self.position += 1;
        while self.peek().is_some_and(is_identifier_continue) {
            self.position += 1;
        }
        let name = &self.source[token_start..self.position];
        if name.eq_ignore_ascii_case("true") || name.eq_ignore_ascii_case("false") {
            let value = StackValue::Boolean(name.eq_ignore_ascii_case("true"));
            self.add_node()?;
            self.emit(Instruction::Constant(value))?;
            return Ok(ParsedExpression {
                start,
                constant: Some(value),
            });
        }
        if let Ok(mode) = RoundingMode::parse(name) {
            self.add_node()?;
            let value = StackValue::Rounding(mode);
            self.emit(Instruction::Constant(value))?;
            return Ok(ParsedExpression {
                start,
                constant: Some(value),
            });
        }
        self.skip_whitespace();
        if self.peek() == Some(b'(') {
            let name = name.to_owned();
            return self.parse_call(start, &name, depth + 1);
        }
        let slot = self
            .variables
            .iter()
            .position(|variable| *variable == name)
            .ok_or_else(|| decimal_error("syntax error"))?;
        self.add_node()?;
        self.emit(Instruction::Variable(slot))?;
        Ok(ParsedExpression {
            start,
            constant: None,
        })
    }

    fn parse_call(
        &mut self,
        start: usize,
        name: &str,
        depth: usize,
    ) -> Result<ParsedExpression, ExprError> {
        let function = parse_function(name).ok_or_else(|| decimal_error("syntax error"))?;
        self.position += 1;
        let mut arguments = 0usize;
        let mut all_constant = true;
        let mut constants = [StackValue::Empty; MAX_DECIMAL_DEPTH];
        self.skip_whitespace();
        if self.peek() == Some(b')') {
            self.position += 1;
            return Err(decimal_error("syntax error"));
        }
        loop {
            let argument = self.parse_expression(0, depth + 1)?;
            if let Some(value) = argument.constant {
                if let Some(slot) = constants.get_mut(arguments) {
                    *slot = value;
                } else {
                    return Err(decimal_error("node limit exceeded"));
                }
            } else {
                all_constant = false;
            }
            arguments += 1;
            self.skip_whitespace();
            match self.peek() {
                Some(b',') => self.position += 1,
                Some(b')') => {
                    self.position += 1;
                    break;
                }
                _ => return Err(decimal_error("syntax error")),
            }
        }
        validate_arity(function, arguments)?;
        self.add_node()?;
        if all_constant
            && let Ok(value) = evaluate_function(function, &constants[..arguments], self.options)
        {
            self.instructions.truncate(start);
            self.emit(Instruction::Constant(value))?;
            return Ok(ParsedExpression {
                start,
                constant: Some(value),
            });
        }
        self.emit(Instruction::Function(function, arguments))?;
        Ok(ParsedExpression {
            start,
            constant: None,
        })
    }

    fn parse_conditional(
        &mut self,
        condition: ParsedExpression,
        depth: usize,
    ) -> Result<ParsedExpression, ExprError> {
        let start = condition.start;
        self.position += 1;
        self.add_node()?;
        if let Some(StackValue::Boolean(selected_then)) = condition.constant {
            let when_true = self.parse_expression(0, depth + 1)?;
            self.skip_whitespace();
            if self.peek() != Some(b':') {
                return Err(decimal_error("syntax error"));
            }
            self.position += 1;
            let false_code_start = self.instructions.len();
            let when_false = self.parse_expression(1, depth + 1)?;
            let selected = if selected_then { when_true } else { when_false };
            let selected_end = if selected_then {
                false_code_start
            } else {
                self.instructions.len()
            };
            self.retain_expression(start, selected.start, selected_end, selected.constant)?;
            return Ok(ParsedExpression {
                start,
                constant: selected.constant,
            });
        }

        let jump_if_false = self.instructions.len();
        self.emit(Instruction::JumpIfFalse(usize::MAX))?;
        let when_true = self.parse_expression(0, depth + 1)?;
        self.skip_whitespace();
        if self.peek() != Some(b':') {
            return Err(decimal_error("syntax error"));
        }
        self.position += 1;
        let jump = self.instructions.len();
        self.emit(Instruction::Jump(usize::MAX))?;
        let false_start = self.instructions.len();
        let when_false = self.parse_expression(1, depth + 1)?;
        let end = self.instructions.len();
        self.instructions[jump_if_false] = Instruction::JumpIfFalse(false_start);
        self.instructions[jump] = Instruction::Jump(end);
        let _ = (when_true, when_false);
        Ok(ParsedExpression {
            start,
            constant: None,
        })
    }

    fn retain_expression(
        &mut self,
        start: usize,
        selected_start: usize,
        selected_end: usize,
        constant: Option<StackValue>,
    ) -> Result<(), ExprError> {
        if let Some(value) = constant {
            self.instructions.truncate(start);
            self.emit(Instruction::Constant(value))
        } else {
            let selected = self.instructions[selected_start..selected_end].to_vec();
            self.instructions.truncate(start);
            for instruction in selected {
                self.emit(rebase_instruction(instruction, selected_start, start))?;
            }
            Ok(())
        }
    }

    fn parse_logical(
        &mut self,
        left: ParsedExpression,
        operator: ParsedBinary,
        precedence: u8,
        depth: usize,
    ) -> Result<ParsedExpression, ExprError> {
        let start = left.start;
        if let Some(StackValue::Boolean(value)) = left.constant
            && (matches!(operator, ParsedBinary::And) && !value
                || matches!(operator, ParsedBinary::Or) && value)
        {
            let _right = self.parse_expression(precedence + 1, depth + 1)?;
            self.instructions.truncate(start);
            let constant = StackValue::Boolean(value);
            self.emit(Instruction::Constant(constant))?;
            return Ok(ParsedExpression {
                start,
                constant: Some(constant),
            });
        }
        if let Some(StackValue::Boolean(value)) = left.constant {
            let is_and = matches!(operator, ParsedBinary::And);
            let is_or = matches!(operator, ParsedBinary::Or);
            if (is_and && value) || (is_or && !value) {
                let right = self.parse_expression(precedence + 1, depth + 1)?;
                if let Some(StackValue::Boolean(result)) = right.constant {
                    self.instructions.truncate(start);
                    self.emit(Instruction::Constant(StackValue::Boolean(result)))?;
                    return Ok(ParsedExpression {
                        start,
                        constant: Some(StackValue::Boolean(result)),
                    });
                }
                let selected = self.instructions[right.start..].to_vec();
                self.instructions.truncate(start);
                for instruction in selected {
                    self.emit(rebase_instruction(instruction, right.start, start))?;
                }
                self.emit(Instruction::RequireBoolean)?;
                return Ok(ParsedExpression {
                    start,
                    constant: None,
                });
            }
        }
        let jump = self.instructions.len();
        self.emit(match operator {
            ParsedBinary::And => Instruction::ShortCircuitAnd(usize::MAX),
            ParsedBinary::Or => Instruction::ShortCircuitOr(usize::MAX),
            _ => return Err(decimal_error("evaluation failed")),
        })?;
        let right = self.parse_expression(precedence + 1, depth + 1)?;
        self.emit(Instruction::RequireBoolean)?;
        let end = self.instructions.len();
        self.instructions[jump] = match operator {
            ParsedBinary::And => Instruction::ShortCircuitAnd(end),
            ParsedBinary::Or => Instruction::ShortCircuitOr(end),
            _ => return Err(decimal_error("evaluation failed")),
        };
        let _ = right;
        Ok(ParsedExpression {
            start,
            constant: None,
        })
    }

    fn combine_binary(
        &mut self,
        left: ParsedExpression,
        right: ParsedExpression,
        operator: BinaryOperator,
    ) -> Result<ParsedExpression, ExprError> {
        let start = left.start;
        if let (Some(left_value), Some(right_value)) = (left.constant, right.constant)
            && let Ok(value) = evaluate_binary(operator, left_value, right_value, self.options)
        {
            self.instructions.truncate(start);
            self.emit(Instruction::Constant(value))?;
            return Ok(ParsedExpression {
                start,
                constant: Some(value),
            });
        }
        self.emit(Instruction::Binary(operator))?;
        Ok(ParsedExpression {
            start,
            constant: None,
        })
    }

    fn binary_operator(&self) -> Option<(ParsedBinary, u8, usize)> {
        let rest = self.bytes.get(self.position..)?;
        let candidates: &[(&[u8], ParsedBinary, u8)] = &[
            (b"||", ParsedBinary::Or, 1),
            (b"&&", ParsedBinary::And, 2),
            (b"==", ParsedBinary::Equal, 3),
            (b"!=", ParsedBinary::NotEqual, 3),
            (b"<=", ParsedBinary::LessEqual, 4),
            (b">=", ParsedBinary::GreaterEqual, 4),
            (b"<", ParsedBinary::Less, 4),
            (b">", ParsedBinary::Greater, 4),
            (b"+", ParsedBinary::Add, 5),
            (b"-", ParsedBinary::Subtract, 5),
            (b"*", ParsedBinary::Multiply, 6),
            (b"/", ParsedBinary::Divide, 6),
            (b"%", ParsedBinary::Remainder, 6),
            (b"^", ParsedBinary::Power, 7),
        ];
        candidates.iter().find_map(|(token, operator, precedence)| {
            rest.starts_with(token)
                .then_some((*operator, *precedence, token.len()))
        })
    }

    fn emit(&mut self, instruction: Instruction) -> Result<(), ExprError> {
        if self.instructions.len() >= MAX_DECIMAL_NODES * 3 {
            return Err(decimal_error("node limit exceeded"));
        }
        self.instructions.push(instruction);
        Ok(())
    }

    fn add_node(&mut self) -> Result<(), ExprError> {
        self.nodes += 1;
        if self.nodes > MAX_DECIMAL_NODES {
            return Err(decimal_error("node limit exceeded"));
        }
        Ok(())
    }

    fn skip_whitespace(&mut self) {
        while self.peek().is_some_and(|byte| byte.is_ascii_whitespace()) {
            self.position += 1;
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.position).copied()
    }
}

#[derive(Clone, Copy)]
enum ParsedBinary {
    And,
    Or,
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
    Power,
    Equal,
    NotEqual,
    Less,
    LessEqual,
    Greater,
    GreaterEqual,
}

impl TryFrom<ParsedBinary> for BinaryOperator {
    type Error = ExprError;

    fn try_from(value: ParsedBinary) -> Result<Self, Self::Error> {
        Ok(match value {
            ParsedBinary::Add => Self::Add,
            ParsedBinary::Subtract => Self::Subtract,
            ParsedBinary::Multiply => Self::Multiply,
            ParsedBinary::Divide => Self::Divide,
            ParsedBinary::Remainder => Self::Remainder,
            ParsedBinary::Power => Self::Power,
            ParsedBinary::Equal => Self::Equal,
            ParsedBinary::NotEqual => Self::NotEqual,
            ParsedBinary::Less => Self::Less,
            ParsedBinary::LessEqual => Self::LessEqual,
            ParsedBinary::Greater => Self::Greater,
            ParsedBinary::GreaterEqual => Self::GreaterEqual,
            ParsedBinary::And | ParsedBinary::Or => return Err(decimal_error("syntax error")),
        })
    }
}

fn parse_function(name: &str) -> Option<Function> {
    [
        ("abs", Function::Abs),
        ("min", Function::Min),
        ("max", Function::Max),
        ("sum", Function::Sum),
        ("avg", Function::Average),
        ("floor", Function::Floor),
        ("ceil", Function::Ceiling),
        ("trunc", Function::Truncate),
        ("sign", Function::Sign),
        ("round", Function::Round),
        ("clamp", Function::Clamp),
        ("mod", Function::Mod),
        ("pow", Function::Power),
        ("sqrt", Function::Sqrt),
        ("exp", Function::Exp),
        ("ln", Function::Ln),
        ("log10", Function::Log10),
        ("cbrt", Function::Cbrt),
        ("nthroot", Function::NthRoot),
    ]
    .into_iter()
    .find_map(|(candidate, function)| name.eq_ignore_ascii_case(candidate).then_some(function))
}

fn validate_arity(function: Function, count: usize) -> Result<(), ExprError> {
    let valid = match function {
        Function::Abs
        | Function::Floor
        | Function::Ceiling
        | Function::Truncate
        | Function::Sign
        | Function::Sqrt
        | Function::Exp
        | Function::Ln
        | Function::Log10
        | Function::Cbrt => count == 1,
        Function::Min | Function::Max | Function::Sum | Function::Average => count > 0,
        Function::Round => (1..=3).contains(&count),
        Function::Mod | Function::Power | Function::NthRoot => count == 2,
        Function::Clamp => count == 3,
    };
    if valid {
        Ok(())
    } else {
        Err(decimal_error("syntax error"))
    }
}

fn evaluate_unary(operator: UnaryOperator, value: StackValue) -> Result<StackValue, ExprError> {
    match operator {
        UnaryOperator::Positive => match value {
            StackValue::Decimal(value) => Ok(StackValue::Decimal(value)),
            _ => Err(decimal_error("type error")),
        },
        UnaryOperator::Negative => match value {
            StackValue::Decimal(value) => Ok(StackValue::Decimal(value.checked_neg()?)),
            _ => Err(decimal_error("type error")),
        },
        UnaryOperator::Not => match value {
            StackValue::Boolean(value) => Ok(StackValue::Boolean(!value)),
            _ => Err(decimal_error("type error")),
        },
    }
}

fn evaluate_binary(
    operator: BinaryOperator,
    left: StackValue,
    right: StackValue,
    options: DecimalOptions,
) -> Result<StackValue, ExprError> {
    let (StackValue::Decimal(left), StackValue::Decimal(right)) = (left, right) else {
        return Err(decimal_error("type error"));
    };
    let result = match operator {
        BinaryOperator::Add => {
            StackValue::Decimal(left.checked_add(right, options.precision, options.rounding)?)
        }
        BinaryOperator::Subtract => {
            StackValue::Decimal(left.checked_sub(right, options.precision, options.rounding)?)
        }
        BinaryOperator::Multiply => {
            StackValue::Decimal(left.checked_mul(right, options.precision, options.rounding)?)
        }
        BinaryOperator::Divide => {
            StackValue::Decimal(left.checked_div(right, options.precision, options.rounding)?)
        }
        BinaryOperator::Remainder => {
            StackValue::Decimal(left.checked_rem(right, options.precision, options.rounding)?)
        }
        BinaryOperator::Power => StackValue::Decimal(left.checked_pow(
            parse_integer(right)?,
            options.precision,
            options.rounding,
        )?),
        BinaryOperator::Equal => StackValue::Boolean(left.compare(right)? == Ordering::Equal),
        BinaryOperator::NotEqual => StackValue::Boolean(left.compare(right)? != Ordering::Equal),
        BinaryOperator::Less => StackValue::Boolean(left.compare(right)? == Ordering::Less),
        BinaryOperator::LessEqual => StackValue::Boolean(left.compare(right)? != Ordering::Greater),
        BinaryOperator::Greater => StackValue::Boolean(left.compare(right)? == Ordering::Greater),
        BinaryOperator::GreaterEqual => StackValue::Boolean(left.compare(right)? != Ordering::Less),
    };
    Ok(result)
}

fn evaluate_function(
    function: Function,
    arguments: &[StackValue],
    options: DecimalOptions,
) -> Result<StackValue, ExprError> {
    validate_arity(function, arguments.len())?;
    let mut decimals = [Decimal::ZERO; MAX_DECIMAL_DEPTH];
    for (index, argument) in arguments.iter().copied().enumerate() {
        let is_rounding_mode = matches!(function, Function::Round)
            && index == 2
            && matches!(argument, StackValue::Rounding(_));
        if !is_rounding_mode {
            let StackValue::Decimal(value) = argument else {
                return Err(decimal_error("type error"));
            };
            decimals[index] = value;
        }
    }
    let first = decimals[0];
    let result = match function {
        Function::Abs => StackValue::Decimal(first.abs()?),
        Function::Min | Function::Max => {
            let mut selected = first;
            for value in &decimals[1..arguments.len()] {
                let ordering = value.compare(selected)?;
                if (matches!(function, Function::Min) && ordering == Ordering::Less)
                    || (matches!(function, Function::Max) && ordering == Ordering::Greater)
                {
                    selected = *value;
                }
            }
            StackValue::Decimal(selected)
        }
        Function::Sum | Function::Average => {
            let mut total = Decimal::ZERO;
            for value in &decimals[..arguments.len()] {
                total = total.checked_add(*value, options.precision, options.rounding)?;
            }
            if matches!(function, Function::Average) {
                total = total.checked_div(
                    Decimal::from_i128(arguments.len() as i128),
                    options.precision,
                    options.rounding,
                )?;
            }
            StackValue::Decimal(total)
        }
        Function::Floor => StackValue::Decimal(first.round_to_scale(0, RoundingMode::Floor)?),
        Function::Ceiling => StackValue::Decimal(first.round_to_scale(0, RoundingMode::Ceiling)?),
        Function::Truncate => {
            StackValue::Decimal(first.round_to_scale(0, RoundingMode::TowardZero)?)
        }
        Function::Sign => {
            StackValue::Decimal(Decimal::from_i128(match first.compare(Decimal::ZERO)? {
                Ordering::Less => -1,
                Ordering::Equal => 0,
                Ordering::Greater => 1,
            }))
        }
        Function::Round => {
            let scale = if arguments.len() >= 2 {
                parse_integer(decimals[1])?
            } else {
                0
            };
            let mode = if arguments.len() == 3 {
                match arguments[2] {
                    StackValue::Rounding(mode) => mode,
                    _ => return Err(decimal_error("type error")),
                }
            } else {
                options.rounding
            };
            StackValue::Decimal(first.round_to_scale(scale, mode)?)
        }
        Function::Clamp => {
            let lower = decimals[1];
            let upper = decimals[2];
            if lower.compare(upper)? == Ordering::Greater {
                return Err(decimal_error("domain error"));
            }
            if first.compare(lower)? == Ordering::Less {
                StackValue::Decimal(lower)
            } else if first.compare(upper)? == Ordering::Greater {
                StackValue::Decimal(upper)
            } else {
                StackValue::Decimal(first)
            }
        }
        Function::Mod => StackValue::Decimal(first.checked_rem(
            decimals[1],
            options.precision,
            options.rounding,
        )?),
        Function::Power => StackValue::Decimal(first.checked_pow(
            parse_integer(decimals[1])?,
            options.precision,
            options.rounding,
        )?),
        Function::Sqrt => StackValue::Decimal(first.sqrt(options.precision, options.rounding)?),
        Function::Exp => StackValue::Decimal(first.exp(options.precision, options.rounding)?),
        Function::Ln => StackValue::Decimal(first.ln(options.precision, options.rounding)?),
        Function::Log10 => StackValue::Decimal(first.log10(options.precision, options.rounding)?),
        Function::Cbrt => {
            StackValue::Decimal(first.nth_root(3, options.precision, options.rounding)?)
        }
        Function::NthRoot => StackValue::Decimal(
            first.nth_root(
                u32::try_from(parse_integer(decimals[1])?)
                    .map_err(|_| decimal_error("exponent limit exceeded"))?,
                options.precision,
                options.rounding,
            )?,
        ),
    };
    Ok(result)
}

fn expect_boolean(value: StackValue) -> Result<bool, ExprError> {
    match value {
        StackValue::Boolean(value) => Ok(value),
        _ => Err(decimal_error("type error")),
    }
}

fn push(
    stack: &mut [StackValue; MAX_DECIMAL_DEPTH],
    len: &mut usize,
    value: StackValue,
) -> Result<(), ExprError> {
    let slot = stack
        .get_mut(*len)
        .ok_or_else(|| decimal_error("depth limit exceeded"))?;
    *slot = value;
    *len += 1;
    Ok(())
}

fn pop(stack: &[StackValue; MAX_DECIMAL_DEPTH], len: &mut usize) -> Result<StackValue, ExprError> {
    *len = len
        .checked_sub(1)
        .ok_or_else(|| decimal_error("evaluation failed"))?;
    stack
        .get(*len)
        .copied()
        .filter(|value| *value != StackValue::Empty)
        .ok_or_else(|| decimal_error("evaluation failed"))
}

fn validate_stack(instructions: &[Instruction]) -> Result<(), ExprError> {
    let mut depths = vec![None; instructions.len() + 1];
    let mut pending = vec![(0usize, 0usize)];
    let mut maximum = 0usize;
    while let Some((index, depth)) = pending.pop() {
        if index == instructions.len() {
            if depth != 1 {
                return Err(decimal_error("syntax error"));
            }
            continue;
        }
        if let Some(previous) = depths[index] {
            if previous != depth {
                return Err(decimal_error("syntax error"));
            }
            continue;
        }
        depths[index] = Some(depth);
        let instruction = instructions[index];
        match instruction {
            Instruction::Constant(_) | Instruction::Variable(_) => {
                pending.push((index + 1, depth + 1));
                maximum = maximum.max(depth + 1);
            }
            Instruction::Unary(_) | Instruction::RequireBoolean => {
                if depth < 1 {
                    return Err(decimal_error("syntax error"));
                }
                pending.push((index + 1, depth));
            }
            Instruction::Binary(_) => {
                if depth < 2 {
                    return Err(decimal_error("syntax error"));
                }
                pending.push((index + 1, depth - 1));
            }
            Instruction::Function(_, count) => {
                if depth < count {
                    return Err(decimal_error("syntax error"));
                }
                pending.push((index + 1, depth - count + 1));
            }
            Instruction::JumpIfFalse(target) => {
                if depth < 1 || target > instructions.len() {
                    return Err(decimal_error("syntax error"));
                }
                pending.push((index + 1, depth - 1));
                pending.push((target, depth - 1));
            }
            Instruction::Jump(target) => {
                if target > instructions.len() {
                    return Err(decimal_error("syntax error"));
                }
                pending.push((target, depth));
            }
            Instruction::ShortCircuitAnd(target) | Instruction::ShortCircuitOr(target) => {
                if depth < 1 || target > instructions.len() {
                    return Err(decimal_error("syntax error"));
                }
                pending.push((index + 1, depth - 1));
                pending.push((target, depth));
            }
        }
    }
    if maximum > MAX_DECIMAL_DEPTH {
        return Err(decimal_error("depth limit exceeded"));
    }
    Ok(())
}

fn rebase_instruction(instruction: Instruction, old_start: usize, new_start: usize) -> Instruction {
    let rebase = |target: usize| target.saturating_sub(old_start) + new_start;
    match instruction {
        Instruction::JumpIfFalse(target) => Instruction::JumpIfFalse(rebase(target)),
        Instruction::Jump(target) => Instruction::Jump(rebase(target)),
        Instruction::ShortCircuitAnd(target) => Instruction::ShortCircuitAnd(rebase(target)),
        Instruction::ShortCircuitOr(target) => Instruction::ShortCircuitOr(rebase(target)),
        other => other,
    }
}

fn is_identifier_start(byte: u8) -> bool {
    byte.is_ascii_alphabetic() || byte == b'_' || byte == b'$'
}

fn is_identifier_continue(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'$'
}
