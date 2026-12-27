# RFC STORAGE-03 · Start the first release from a clean PostgreSQL baseline

**Implemented · P1 · Host PostgreSQL storage owners**

## Context and problem

The [migrations](../../hosting/src/migrations/) record how the schema was developed. Of the 52 files, 23
change or remove something that an earlier file created. A reader must replay them to learn the shape of
a table, and a new user runs changes and backfills on empty tables.

Nothing is in production. The first release can start with files that only create the final schema.

## Starting point and prerequisites

**First task** — Compare the catalogs of two databases built from the current chain.

- Use the final tables of [STORAGE-01](RFC-STORAGE-01-table-consolidation.md).
- Use the module boundaries of [STORAGE-02](RFC-STORAGE-02-schema-modules.md).

Write the baseline after both decisions are settled, or it will have to be written again.

## Proposed work

1. Create one file per module, for example `hosting/src/migrations/core/0001_baseline.sql`. There are 18
   modules, so there are 18 files. Each file creates its tables with their final columns, constraints,
   and indexes.
2. A baseline file contains only `CREATE TABLE` and `CREATE INDEX`, plus comments. It has no `ALTER`,
   `UPDATE`, `DROP`, or `DO`, and no `IF NOT EXISTS`, which would hide a conflict. A test enforces this.
3. A file may reference tables of its own module and of the modules that it requires.
4. The migrator still creates `flektor_schema_migrations`, because it needs the table before the first
   file.
5. Delete the 52 files, the temporary migration of STORAGE-01, and the single version constant.
6. Update the code, tests, and documents that name a migration number. These include the
   [PostgreSQL guide](../../hosting/postgres.md), the [runbooks](../operations/runbooks.md),
   [RFC PERF-12](RFC-PERF-12-batch-pagination.md), and the change classes in
   `scripts/config/change-classes.json`.

### Proof of equivalence

Before deleting the old chain, build one database with it and another with all the new files. Compare
the PostgreSQL catalogs: tables, columns, types, nullability, defaults, constraints, indexes with their
predicates, functions, and sequences. Ignore column order and generated constraint names, unless code
refers to a name.

Only these differences are allowed:

- `flektor_schema_migrations` has the module in its key.
- Backup points store versions per module.
- `flektor_internal_job_outbox_ready_idx` is removed. The later
  `flektor_internal_job_outbox_delivery_ready_idx` has the same columns and also excludes quarantined
  jobs, as the lease query does. Confirm with query plans that nothing else uses the old index. If
  something does, keep it.

Record the comparison in this RFC. The comparison tool is temporary and does not stay in the repository.

### Existing development databases

There is no conversion. Recreate the Docker databases. If the migrator finds a
`flektor_schema_migrations` table without the module column, it stops with a typed error that says the
schema predates the first release. It never drops or changes that schema.

### Rule after the first release

The create-only rule applies until the first public release. From then on, published files are
immutable. Each schema change is a new numbered file in its module and may use `ALTER`. The checksum
already detects an edited file. Add a release check that compares published files with the release tag.

## Acceptance criteria

- The catalog comparison shows only the allowed differences.
- Each module installs on an empty database with only its dependencies.
- An error inside a file leaves no table of that module and no migration record.
- Running the migration twice applies nothing the second time. Two concurrent runs apply each file once.
- A database from the old chain produces the typed error and does not change.
- The PostgreSQL service tests pass on databases created from the new files.

## Scope and rollback

This RFC does not redesign columns or indexes, except the duplicate index above. Before the release, go
back by reverting the commit and recreating the database. After the release, the baseline cannot be
replaced.

## Verification and handoff

Run `bash ./scripts/check.sh fast flektor-host`, the PostgreSQL and S3 service tests with a positive test
count, the full `bash ./scripts/check.sh`, and the `docs` suite. Follow the
[repository instructions](../../AGENTS.md). Record the revision, the comparison, commands, results, and
open risks here. [Series index](RFC-product-roadmap.md) · Source review `4e4b80f`.

## Implementation record

**Comparison.** One database had the old chain of 54 files, and another had the 18 new files. A
temporary script compared their catalogs. The new files do not create `flektor_schema_migrations`,
because the migrator does. The script found only that and the allowed differences:

| Object | Old chain | New files | Difference |
| --- | ---: | ---: | --- |
| Tables | 75 | 74 | The migration table |
| Columns | 808 | 805 | Three of the migration table, and one of the backup table changed |
| Constraints | 312 | 311 | The key of the migration table |
| Indexes | 180 | 178 | The duplicate job index, and the key of the migration table |
| Sequences | 4 | 4 | None |

After the comparison, [STORAGE-02](RFC-STORAGE-02-schema-modules.md) merged the revisions of the state
keys into the table of the values. A complete installation has 74 tables, with the migration table.

The keys of `flektor_event_ingress_events` later gained the publishing organization, and
`flektor_event_ingress_wakes` records it. A database with the earlier `events` file must be recreated.

**Seed row.** The comparison did not cover rows, and the old chain had one: the first engine epoch.
Without it, no Host could register. `cluster/0001_baseline.sql` inserts it, and the test that enforces
the create-only rule allows only that statement.

**Removed index.** Only the lease query filters unpublished jobs in its `WHERE` clause. Its plan on
50,000 jobs uses `flektor_internal_job_outbox_delivery_ready_idx`.

| Field | Record |
| --- | --- |
| Tests | 145 PostgreSQL tests passed on databases created from the new files, and 10 measurements are ignored by default |
| Rollback | Revert the commit and recreate the database |
| Open risks | CI has not run on this change. The release check that compares published files with the release tag must be added with the first release |
