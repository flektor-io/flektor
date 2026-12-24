//! Binds the key columns that scoped tables share, in their declared column order.

use flektor_contracts::domain::context::{ExecutionRef, ProductScope};
use sqlx::postgres::PgArguments;
use sqlx::{Postgres, QueryBuilder};
use sqlx_core::query::Query;
use sqlx_core::query_as::QueryAs;
use sqlx_core::query_scalar::QueryScalar;

/// Binds consecutive key parameters, so a query cannot swap two columns of the same type.
pub(crate) trait BindKeys<'q>: Sized {
    fn bind_text(self, value: &'q str) -> Self;

    /// Binds `organization_id`, `project_id`, and `environment`.
    fn bind_scope(self, scope: &'q ProductScope) -> Self {
        self.bind_text(&scope.organization_id)
            .bind_text(&scope.project_id)
            .bind_text(&scope.environment)
    }

    /// Binds `execution_id` and `run_id`.
    fn bind_execution(self, execution: &'q ExecutionRef) -> Self {
        self.bind_text(execution.execution_id.as_str())
            .bind_text(execution.run_id.as_str())
    }
}

impl<'q> BindKeys<'q> for Query<'q, Postgres, PgArguments> {
    fn bind_text(self, value: &'q str) -> Self {
        self.bind(value)
    }
}

impl<'q, O> BindKeys<'q> for QueryAs<'q, Postgres, O, PgArguments> {
    fn bind_text(self, value: &'q str) -> Self {
        self.bind(value)
    }
}

impl<'q, O> BindKeys<'q> for QueryScalar<'q, Postgres, O, PgArguments> {
    fn bind_text(self, value: &'q str) -> Self {
        self.bind(value)
    }
}

/// Appends the scope values to a statement that ends with `organization_id = `.
pub(crate) fn push_scope(query: &mut QueryBuilder<Postgres>, scope: &ProductScope) {
    query
        .push_bind(&scope.organization_id)
        .push(" AND project_id = ")
        .push_bind(&scope.project_id)
        .push(" AND environment = ")
        .push_bind(&scope.environment);
}
