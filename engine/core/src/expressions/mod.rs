//! Deterministic expression parsing, planning, dependency discovery, and evaluation.
//!
//! The full profile compiles expressions into `ExprPlan` values before repeated
//! evaluation. Compilation validates references and operators, records
//! dependencies, enforces resource limits, and binds the plan to the engine
//! semantics version.

mod lite;

#[cfg(feature = "full")]
mod aggregate;
#[cfg(feature = "full")]
mod budget;
#[cfg(feature = "full")]
mod catalog;
#[cfg(feature = "decimal")]
pub(crate) mod decimal;
#[cfg(feature = "full")]
mod diagnostic;
#[cfg(feature = "full")]
mod env;
#[cfg(feature = "full")]
mod error;
#[cfg(feature = "full")]
mod function;
#[cfg(feature = "full")]
mod math;
#[cfg(feature = "full")]
mod numeric;
#[cfg(feature = "full")]
pub(crate) mod operators;
#[cfg(feature = "full")]
mod path;
#[cfg(feature = "full")]
mod plan;
#[cfg(feature = "full")]
mod profile;
#[cfg(feature = "full")]
mod reference;
#[cfg(feature = "full")]
mod resolve;
#[cfg(feature = "full")]
mod standalone;
#[cfg(feature = "full")]
mod value;

pub use lite::{LiteExpression, LiteExpressionError, LiteValue};

#[cfg(feature = "full")]
pub use aggregate::AggregateEvaluator;
#[cfg(feature = "full")]
pub(crate) use aggregate::NumericReducer;
#[cfg(feature = "full")]
pub(crate) use budget::EvaluationBudget;
#[cfg(feature = "full")]
pub use budget::{
    DEFAULT_MAX_EVALUATION_OUTPUT_BYTES, DEFAULT_MAX_EVALUATION_STEPS,
    DEFAULT_MAX_FUNCTION_ARGUMENT_BYTES, DEFAULT_MAX_FUNCTION_CALLS,
    DEFAULT_MAX_FUNCTION_RESULT_BYTES, DEFAULT_MAX_FUNCTION_ROUNDS, EvaluationLimits,
    MAX_EVALUATION_OUTPUT_BYTES, MAX_EVALUATION_STEPS,
};
#[cfg(feature = "full")]
pub use catalog::{
    CATALOG_VERSION, FieldDescriptor, OPERATORS, OperatorCatalog, OperatorDescriptor, OperatorId,
    OperatorResourceProfile, OperatorShape, ResultKind,
};
#[cfg(feature = "full")]
pub use diagnostic::{DiagnosticCode, ExpressionDiagnostic};
#[cfg(feature = "full")]
pub(crate) use env::SharedObject;
#[cfg(feature = "full")]
pub use env::{Env, Environment, StatusLookup};
#[cfg(feature = "full")]
pub use error::ExprError;
#[cfg(feature = "full")]
pub use function::{
    CallKey, FunctionAnswer, FunctionCall, FunctionFailure, FunctionRegistry, FunctionResolver,
    UnregisteredFunctionResolver,
};
#[cfg(feature = "full")]
pub(crate) use math::MathProgram;
#[cfg(feature = "full")]
pub use math::{
    ALLOWED_FUNCTIONS, MAX_FORMULA_LEN, MAX_VARS, MathError, MathEvaluator, MathExpression,
};
#[cfg(feature = "full")]
pub use numeric::Numeric;
#[cfg(feature = "full")]
pub(crate) use numeric::NumericRoundingMode;
#[cfg(feature = "full")]
pub(crate) use operators::OperatorPlanState;
#[cfg(feature = "full")]
pub use operators::{OperatorEvaluator, TIME_ZONE_DATABASE_VERSION};
#[cfg(feature = "full")]
pub use path::{PathError, PathSegments, Segment};
#[cfg(feature = "full")]
pub use plan::{Expr, ExprPlan, ExprPlanCache, ExpressionDependency, ExpressionDependencyKind};
#[cfg(feature = "full")]
pub use profile::{ContextProfile, EVENT_EXPR, GENERAL, TRIGGER};
#[cfg(feature = "full")]
pub use reference::{
    AtReference, JsonPath, JsonPathError, REFERENCE_PREFIXES, ReferenceError, ReferenceKind,
    ReferenceSet,
};
#[cfg(feature = "full")]
pub use resolve::ExpressionResolver;
#[cfg(feature = "full")]
pub use standalone::{
    StandaloneEnvironment, StandaloneExpression, StandaloneExpressionError, StandaloneLimits,
    compile as compile_standalone, compile_with_limits as compile_standalone_with_limits,
    evaluate as evaluate_standalone, resolve as resolve_standalone,
    resolve_with_limits as resolve_standalone_with_limits,
};
#[cfg(feature = "full")]
pub use value::{JsonValue, Path, PathSegment, PredicateExpr, ValueExpr, ValueExprError};
