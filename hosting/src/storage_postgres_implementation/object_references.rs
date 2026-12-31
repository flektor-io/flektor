//! Which kinds of object storage references a database holds.

use sqlx::Row;

use crate::storage_postgres_implementation::{PostgresStorage, PostgresStorageError};

/// The object storage components whose references a database holds.
///
/// PostgreSQL keeps the reference and the object store keeps the bytes, so a Host without the
/// store of a kind cannot read what these rows name.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct StoredObjectReferences {
    pub blobs: bool,
    pub artifacts: bool,
    pub catalogs: bool,
}

impl PostgresStorage {
    /// Reads which components have data. A database without the `artifacts` tables has none.
    pub async fn stored_object_references(
        &self,
    ) -> Result<StoredObjectReferences, PostgresStorageError> {
        let installed: bool =
            sqlx::query("SELECT to_regclass('flektor_blob_refs') IS NOT NULL AS installed")
                .fetch_one(self.pool())
                .await
                .and_then(|row| row.try_get("installed"))
                .map_err(PostgresStorageError::from_sqlx)?;
        if !installed {
            return Ok(StoredObjectReferences::default());
        }
        let row = sqlx::query(
            "SELECT EXISTS (SELECT 1 FROM flektor_blob_refs) AS blobs,
                    EXISTS (SELECT 1 FROM flektor_s3_artifacts) AS artifacts,
                    EXISTS (SELECT 1 FROM flektor_object_catalog_entries) AS catalogs",
        )
        .fetch_one(self.pool())
        .await
        .map_err(PostgresStorageError::from_sqlx)?;
        let read = |column: &str| {
            row.try_get::<bool, _>(column)
                .map_err(PostgresStorageError::from_sqlx)
        };
        Ok(StoredObjectReferences {
            blobs: read("blobs")?,
            artifacts: read("artifacts")?,
            catalogs: read("catalogs")?,
        })
    }
}
