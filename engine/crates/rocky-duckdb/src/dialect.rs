//! DuckDB SQL dialect implementation.
//!
//! DuckDB differences from Databricks:
//! - Supports both two-part (`schema.table`) and three-part (`catalog.schema.table`) naming
//! - `CREATE OR REPLACE TABLE` works the same way
//! - No `UPDATE SET *` in MERGE — must enumerate columns
//! - No `CREATE CATALOG` — uses databases/schemas
//! - `TABLESAMPLE` uses different syntax: `USING SAMPLE N PERCENT (bernoulli)`

use std::fmt::Write;

use rocky_core::traits::{
    AdapterError, AdapterResult, CatalogKind, LiteralEscape, NullTimestamps, SqlDialect,
    TableReplace, hold_back_predicate,
};
use rocky_ir::{ColumnSelection, MetadataColumn};
use rocky_sql::validation;

const DELETE_INSERT_KEYS: &str = "temp.main.__rocky_delete_insert_keys";
const DELETE_INSERT_ROWS: &str = "temp.main.__rocky_delete_insert_rows";
pub(crate) const DELETE_INSERT_STAGE_ROWS: &str =
    "CREATE TEMP TABLE temp.main.__rocky_delete_insert_rows AS";
pub(crate) const DELETE_INSERT_BEGIN: &str = "BEGIN TRANSACTION";
pub(crate) const DELETE_INSERT_COMMIT: &str = "COMMIT";

/// The column reference [`SqlDialect::watermark_where`] and
/// [`SqlDialect::watermark_hold_back`] share, so both bounds read the same
/// column the same way.
fn watermark_column(timestamp_col: &str) -> AdapterResult<&str> {
    validation::validate_identifier(timestamp_col).map_err(AdapterError::new)?;
    Ok(timestamp_col)
}

/// The literal both watermark bounds share: an untyped string with an
/// explicit UTC offset, `'2026-09-15 10:00:00.250+00:00'`.
///
/// It has no `TIMESTAMP` keyword on purpose. DuckDB casts an untyped string
/// to the type of the column it is compared with, so the literal compares
/// at the column's own precision and zone:
///
/// - `TIMESTAMP_NS`: all nine digits count. A `TIMESTAMP '…'` literal is
///   microsecond precision and truncated them, so `>` copied the newest row
///   again on every run (#2396).
/// - `TIMESTAMPTZ`: the `+00:00` fixes the instant. A bare `TIMESTAMP '…'`
///   was read in the session `TimeZone`, which skipped rows when that zone
///   was west of UTC (#2395).
/// - `TIMESTAMP`: the cast applies the `+00:00` and keeps the UTC wall
///   clock, as before.
///
/// The cast lands on the constant, not the column, so min/max pruning still
/// works. A cast to a coarser type (`TIMESTAMP_MS`, `TIMESTAMP_S`) rounds,
/// which could lift the `<` bound above the true maximum. That cannot happen
/// here: both values come from `MAX(ts)` of the column itself, and `%.f`
/// prints no more digits than the value has. `%.f` keeps the fractional
/// second (#2004); `None` is the `1970-01-01` sentinel.
fn watermark_literal(t: Option<&chrono::DateTime<chrono::Utc>>) -> String {
    let literal = t
        .map(|t| t.format("%Y-%m-%d %H:%M:%S%.f").to_string())
        .unwrap_or_else(|| "1970-01-01 00:00:00".to_string());
    format!("'{literal}+00:00'")
}

/// DuckDB's SQL dialect. `attached` maps each attached catalog's alias
/// (lower-cased) to its kind; it is empty for a plain DuckDB file or
/// in-memory database. It decides [`SqlDialect::catalog_kind`],
/// [`SqlDialect::table_replace`] and [`SqlDialect::create_schema_sql`] for
/// those catalogs (ADR-ICEBERG-DUCKDB D2, ADR-DUCKLAKE D3).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DuckDbSqlDialect {
    attached: std::collections::BTreeMap<String, CatalogKind>,
}

impl DuckDbSqlDialect {
    /// The dialect of a DuckDB database with no attached catalog.
    #[must_use]
    pub const fn plain() -> Self {
        Self {
            attached: std::collections::BTreeMap::new(),
        }
    }

    /// The dialect of a DuckDB database with these catalogs attached, each
    /// with its kind.
    #[must_use]
    pub fn with_catalogs<I, S>(catalogs: I) -> Self
    where
        I: IntoIterator<Item = (S, CatalogKind)>,
        S: AsRef<str>,
    {
        Self {
            attached: catalogs
                .into_iter()
                .filter(|(_, kind)| {
                    matches!(kind, CatalogKind::IcebergRest | CatalogKind::DuckLake)
                })
                .map(|(c, kind)| (c.as_ref().to_ascii_lowercase(), kind))
                .collect(),
        }
    }

    /// The dialect of a DuckDB database with these `[[attach]]` entries.
    #[must_use]
    pub fn with_attachments(entries: &[rocky_core::config::DuckDbAttach]) -> Self {
        Self::with_catalogs(entries.iter().map(|e| (e.alias(), e.kind())))
    }

    /// The dialect of a DuckDB database with these Iceberg catalogs attached.
    #[must_use]
    pub fn with_iceberg_catalogs<I, S>(catalogs: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        Self::with_catalogs(catalogs.into_iter().map(|c| (c, CatalogKind::IcebergRest)))
    }

    /// Whether any catalog is attached.
    #[must_use]
    pub fn has_attachments(&self) -> bool {
        !self.attached.is_empty()
    }

    /// Whether `catalog` is an attached catalog of any kind (case-insensitive).
    #[must_use]
    pub fn is_attached_catalog(&self, catalog: &str) -> bool {
        self.catalog_kind(catalog) != CatalogKind::Native
    }

    /// Whether `catalog` is an attached Iceberg catalog (case-insensitive).
    #[must_use]
    pub fn is_iceberg_catalog(&self, catalog: &str) -> bool {
        self.catalog_kind(catalog) == CatalogKind::IcebergRest
    }
}

impl SqlDialect for DuckDbSqlDialect {
    fn name(&self) -> &'static str {
        "duckdb"
    }

    /// `* EXCLUDE (a, b)`.
    fn star_excluding(&self, columns: &[&str]) -> Option<String> {
        Some(format!("* EXCLUDE ({})", columns.join(", ")))
    }

    /// DuckDB's `'…'` literal has no backslash escape; a quote is doubled.
    ///
    /// DuckDB's `E'…'` prefix *does* process backslashes, but Rocky never
    /// emits that form.
    ///
    /// Executed in-process on every CI run: `SELECT <literal>` round-trips
    /// byte-identical (`crates/rocky-duckdb/tests/literal_escape_round_trip.rs`).
    fn literal_escape(&self) -> LiteralEscape {
        LiteralEscape::Standard
    }

    fn format_table_ref(&self, catalog: &str, schema: &str, table: &str) -> AdapterResult<String> {
        // DuckDB supports three-part names; use two-part if catalog is empty
        if catalog.is_empty() {
            validation::validate_identifier(schema).map_err(AdapterError::new)?;
            validation::validate_identifier(table).map_err(AdapterError::new)?;
            Ok(format!("{schema}.{table}"))
        } else {
            validation::format_table_ref(catalog, schema, table).map_err(AdapterError::new)
        }
    }

    fn create_table_as(&self, target: &str, select_sql: &str) -> String {
        format!("CREATE OR REPLACE TABLE {target} AS\n{select_sql}")
    }

    fn insert_into(&self, target: &str, select_sql: &str) -> String {
        // `BY NAME` matches SELECT columns to target columns by name, so a
        // projection ordered differently from the target cannot write values
        // into the wrong columns (#2465).
        format!("INSERT INTO {target} BY NAME\n{select_sql}")
    }

    fn delete_insert_sql(
        &self,
        target: &str,
        partition_cols: &[std::sync::Arc<str>],
        source_sql: &str,
    ) -> Vec<String> {
        let columns: Vec<_> = partition_cols
            .iter()
            .map(|column| self.quote_identifier(column))
            .collect();
        // Stage distinct keys once so both deletes read the same partition set.
        // Ordinary equality lets DuckDB prune target blocks and DuckLake files.
        // The null-safe join only handles incoming keys that need it.
        let nullable_key = columns
            .iter()
            .map(|column| format!("{column} IS NULL"))
            .collect::<Vec<_>>()
            .join(" OR ");
        let nullable_target_key = columns
            .iter()
            .map(|column| format!("_rocky_target.{column} IS NULL"))
            .collect::<Vec<_>>()
            .join(" OR ");
        let matches = columns
            .iter()
            .map(|column| {
                format!("_rocky_target.{column} IS NOT DISTINCT FROM _rocky_incoming.{column}")
            })
            .collect::<Vec<_>>()
            .join(" AND ");
        let key_fields = (1..=columns.len())
            .map(|index| format!("struct_extract_at(_rocky_key, {index})"))
            .collect::<Vec<_>>()
            .join(", ");
        let columns = columns.join(", ");
        vec![
            DELETE_INSERT_BEGIN.into(),
            // Keep one input snapshot for the keys and the final rows. The
            // model can read the target directly or through another relation.
            format!("{DELETE_INSERT_STAGE_ROWS}\n{source_sql}\n"),
            // Compare the keys as stored in the target. Assignment casts
            // preserve untyped NULLs and avoid rounding the existing keys
            // when the source has a less precise type.
            format!(
                "CREATE TEMP TABLE {DELETE_INSERT_KEYS} AS\n\
                 SELECT {columns} FROM {target} WHERE FALSE"
            ),
            // Cast before grouping. A row comparison keeps the source's
            // string collation from collapsing separate target keys.
            format!(
                "INSERT INTO {DELETE_INSERT_KEYS}\n\
                 SELECT {key_fields} FROM (\n\
                 SELECT DISTINCT cast_to_type(ROW({columns}),\n\
                 (SELECT ROW({columns}) FROM {DELETE_INSERT_KEYS} WHERE FALSE)) AS _rocky_key\n\
                 FROM {DELETE_INSERT_ROWS}\n\
                 ) AS _rocky_distinct_keys"
            ),
            format!(
                "DELETE FROM {target} WHERE ({columns}) IN (\n\
                 SELECT DISTINCT {columns} FROM {DELETE_INSERT_KEYS} WHERE NOT ({nullable_key})\n)"
            ),
            format!(
                "DELETE FROM {target} AS _rocky_target\n\
                 USING (SELECT DISTINCT {columns} FROM {DELETE_INSERT_KEYS} WHERE {nullable_key}) AS _rocky_incoming\n\
                 WHERE ({nullable_target_key}) AND {matches}"
            ),
            self.insert_into(target, &format!("SELECT * FROM {DELETE_INSERT_ROWS}")),
            format!("DROP TABLE {DELETE_INSERT_KEYS}"),
            format!("DROP TABLE {DELETE_INSERT_ROWS}"),
            DELETE_INSERT_COMMIT.into(),
        ]
    }

    /// Render a DuckDB-native `MERGE INTO ... USING ... WHEN MATCHED ... WHEN NOT MATCHED`.
    ///
    /// DuckDB 0.10+ supports the standard ANSI MERGE statement, but with two
    /// dialect-specific quirks Rocky has to honour:
    ///
    /// 1. **No `UPDATE SET *` shorthand.** DuckDB rejects the wildcard form
    ///    accepted by Databricks; the SET clause has to enumerate every
    ///    target column. This matches Snowflake's behaviour. Callers that
    ///    pass [`ColumnSelection::All`] get a fail-fast error — the model
    ///    TOML has to declare `update_columns` explicitly. Tracking
    ///    auto-enumeration via warehouse introspection is a follow-up; the
    ///    current `SqlDialect::merge_into` signature carries no schema hint.
    /// 2. **No qualified column names on the SET left-hand side.** DuckDB
    ///    raises `Parser Error: Qualified column names in UPDATE .. SET not
    ///    supported` for `t.col = s.col`. The target column stays unqualified
    ///    (`col = s.col`); the source side keeps its alias.
    ///
    /// `INSERT *` is positional in DuckDB. Use `INSERT BY NAME` so reordered
    /// source columns cannot be written into the wrong target columns.
    fn merge_into(
        &self,
        target: &str,
        source_sql: &str,
        keys: &[std::sync::Arc<str>],
        update_cols: &ColumnSelection,
    ) -> AdapterResult<String> {
        if keys.is_empty() {
            return Err(AdapterError::msg(
                "merge strategy requires at least one unique_key column",
            ));
        }

        for key in keys {
            validation::validate_identifier(key).map_err(AdapterError::new)?;
        }

        let on_clause = keys
            .iter()
            .map(|k| {
                let q = self.quote_identifier(k);
                format!("t.{q} = s.{q}")
            })
            .collect::<Vec<_>>()
            .join(" AND ");

        // DuckDB does NOT support `UPDATE SET *` — must enumerate columns.
        let update_clause = match update_cols {
            ColumnSelection::All => {
                return Err(AdapterError::msg(
                    "DuckDB MERGE does not support UPDATE SET *. \
                     Declare `update_columns` explicitly in the model TOML.",
                ));
            }
            ColumnSelection::Explicit(cols) => {
                // DuckDB rejects qualified column names on the left side of
                // `UPDATE .. SET` (`Parser Error: Qualified column names in
                // UPDATE .. SET not supported`), so the target column stays
                // unqualified — `name = s.name` rather than `t.name = s.name`.
                let sets = cols
                    .iter()
                    .map(|c| {
                        validation::validate_identifier(c).map_err(AdapterError::new)?;
                        let q = self.quote_identifier(c);
                        Ok(format!("{q} = s.{q}"))
                    })
                    .collect::<AdapterResult<Vec<_>>>()?;
                format!("UPDATE SET {}", sets.join(", "))
            }
        };

        Ok(format!(
            "MERGE INTO {target} AS t\n\
             USING (\n{source_sql}\n) AS s\n\
             ON {on_clause}\n\
             WHEN MATCHED THEN {update_clause}\n\
             WHEN NOT MATCHED THEN INSERT BY NAME"
        ))
    }

    fn select_clause(
        &self,
        columns: &ColumnSelection,
        metadata: &[MetadataColumn],
    ) -> AdapterResult<String> {
        let mut sql = String::from("SELECT ");

        match columns {
            ColumnSelection::All => sql.push('*'),
            ColumnSelection::Explicit(cols) => {
                for (i, col) in cols.iter().enumerate() {
                    validation::validate_identifier(col).map_err(AdapterError::new)?;
                    if i > 0 {
                        sql.push_str(", ");
                    }
                    sql.push_str(&self.quote_identifier(col));
                }
            }
        }

        for mc in metadata {
            validation::validate_identifier(mc.name()).map_err(AdapterError::new)?;
            // Validate `data_type` before interpolating it raw into the CAST
            // (same guard as the drift path) — a metadata `type` from a
            // hostile config must not break out of the cast expression.
            rocky_core::sql_gen::validate_sql_type(mc.data_type()).map_err(AdapterError::new)?;
            // `value` is an SQL expression, not an identifier, and it is NOT
            // trusted: `rocky-cli` substitutes `{placeholder}`s in it from source
            // schema names read back from the warehouse.
            // `rocky_ir::MetadataColumn::new` is the boundary that guards it;
            // this repeats the scan because `new_unchecked` and any future
            // construction path must not reach a raw splice.
            validation::reject_statement_terminator("metadata_columns[].value", mc.value())
                .map_err(AdapterError::new)?;
            write!(
                sql,
                ", CAST({} AS {}) AS {}",
                mc.value(),
                mc.data_type(),
                self.metadata_column_ref(mc.name())
            )
            .unwrap();
        }

        Ok(sql)
    }

    fn watermark_where(
        &self,
        timestamp_col: &str,
        last_watermark: Option<&chrono::DateTime<chrono::Utc>>,
    ) -> AdapterResult<String> {
        // See `watermark_literal` for why the literal is an untyped string.
        // The 1970-01-01 sentinel keeps the WHERE permissive on first runs.
        let column = self.bare_column_identifier(watermark_column(timestamp_col)?);
        Ok(format!(
            "WHERE {column} > {}",
            watermark_literal(last_watermark)
        ))
    }

    fn watermark_hold_back(
        &self,
        timestamp_col: &str,
        held_max: &chrono::DateTime<chrono::Utc>,
        nulls: NullTimestamps,
    ) -> AdapterResult<String> {
        Ok(hold_back_predicate(
            &self.bare_column_identifier(watermark_column(timestamp_col)?),
            &watermark_literal(Some(held_max)),
            nulls,
        ))
    }

    fn describe_table_sql(&self, table_ref: &str) -> String {
        format!("DESCRIBE {table_ref}")
    }

    fn drop_table_sql(&self, table_ref: &str) -> String {
        format!("DROP TABLE IF EXISTS {table_ref}")
    }

    fn create_catalog_sql(&self, _name: &str) -> Option<AdapterResult<String>> {
        // DuckDB doesn't have catalogs in the Databricks sense
        None
    }

    /// A plain DuckDB schema is created in the default catalog, as before.
    /// A schema of an attached catalog (Iceberg or DuckLake) is named with
    /// its catalog, because that catalog is never the default
    /// (ADR-ICEBERG-DUCKDB D1, ADR-DUCKLAKE D5).
    fn create_schema_sql(&self, catalog: &str, schema: &str) -> Option<AdapterResult<String>> {
        if self.is_attached_catalog(catalog) {
            return Some(
                validation::validate_identifier(catalog)
                    .and_then(|_| validation::validate_identifier(schema))
                    .map(|_| format!("CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}"))
                    .map_err(AdapterError::new),
            );
        }
        Some(
            validation::validate_identifier(schema)
                .map(|_| format!("CREATE SCHEMA IF NOT EXISTS {schema}"))
                .map_err(AdapterError::new),
        )
    }

    /// DuckDB-Iceberg refuses `CREATE OR REPLACE TABLE` and a rename inside
    /// a write transaction, so an attached Iceberg catalog is overwritten in
    /// place (ADR-ICEBERG-DUCKDB D3). DuckLake's `CREATE OR REPLACE TABLE`
    /// is one atomic snapshot (ADR-DUCKLAKE D2), like a native catalog's.
    fn table_replace(&self, catalog: &str) -> TableReplace {
        match self.catalog_kind(catalog) {
            CatalogKind::IcebergRest => TableReplace::InPlaceOverwrite,
            CatalogKind::Native | CatalogKind::DuckLake | CatalogKind::DuckLakeMetadata => {
                TableReplace::Atomic
            }
        }
    }

    fn catalog_kind(&self, catalog: &str) -> CatalogKind {
        if let Some(reserved) = CatalogKind::reserved(catalog) {
            return reserved;
        }
        if self.attached.is_empty() {
            return CatalogKind::Native;
        }
        self.attached
            .get(&catalog.to_ascii_lowercase())
            .copied()
            .unwrap_or(CatalogKind::Native)
    }

    fn tablesample_clause(&self, percent: u32) -> Option<String> {
        Some(format!("USING SAMPLE {percent} PERCENT (bernoulli)"))
    }

    fn insert_overwrite_partition(
        &self,
        target: &str,
        partition_filter: &str,
        select_sql: &str,
    ) -> AdapterResult<Vec<String>> {
        // DuckDB has full transaction support. The runtime executes each
        // statement separately so the abstraction stays symmetric with
        // Snowflake (which can't accept multi-statement bodies).
        Ok(vec![
            "BEGIN".into(),
            format!("DELETE FROM {target} WHERE {partition_filter}"),
            format!("INSERT INTO {target} BY NAME\n{select_sql}"),
            "COMMIT".into(),
        ])
    }

    fn list_tables_sql(&self, catalog: &str, schema: &str) -> AdapterResult<String> {
        // DuckDB's information_schema is a flat, un-prefixed catalog —
        // the catalog name has to be pushed into a WHERE filter instead
        // of the `FROM` expression.
        rocky_sql::validation::validate_identifier(catalog)
            .map_err(rocky_core::traits::AdapterError::new)?;
        rocky_sql::validation::validate_identifier(schema)
            .map_err(rocky_core::traits::AdapterError::new)?;
        Ok(format!(
            "SELECT table_name FROM information_schema.tables \
             WHERE table_catalog = '{catalog}' AND table_schema = '{schema}'"
        ))
    }

    fn regex_match_predicate(&self, column: &str, pattern: &str) -> AdapterResult<String> {
        Ok(format!("regexp_matches({column}, '{pattern}')"))
    }

    // `view_ddl` defaults to `CREATE OR REPLACE VIEW <target> AS …`, which
    // DuckDB accepts natively — no override needed.
    //
    // DuckDB has no materialized-view or dynamic-table equivalent; the
    // default trait impls emit a clear "not supported" error.

    fn row_hash_expr(&self, columns: &[String]) -> AdapterResult<String> {
        if columns.is_empty() {
            return Err(AdapterError::msg(
                "row_hash_expr requires at least one column to hash",
            ));
        }
        for col in columns {
            validation::validate_identifier(col).map_err(AdapterError::new)?;
        }
        // Hash ONE string: the row rendered as text. Do not hash the
        // columns as separate arguments. DuckDB combines the per-column
        // hashes of `hash(a, b)` (and of `row`, `struct_pack` and list
        // values) linearly under XOR, so `BIT_XOR` over a chunk cancels
        // each column's share. Rows `(1,'a'),(2,'a')` and `(1,'b'),(2,'b')`
        // then give the same chunk checksum, and so does a value swap
        // between keys (checked against DuckDB 1.5.5). A string hash mixes
        // all columns together. The text form of a `row(...)` quotes and
        // escapes strings, so `NULL` and `'NULL'` render differently and
        // `'a, b'` cannot split into two columns.
        //
        // `hash` returns UBIGINT (xxhash64). Cast to HUGEINT so
        // `BIT_XOR(...)` widens cleanly to i128 — matches the
        // [`ChunkChecksum::checksum`] u128 contract without truncation
        // when the hash's high bit is set.
        let arg_list = columns
            .iter()
            .map(|c| format!("\"{c}\""))
            .collect::<Vec<_>>()
            .join(", ");
        Ok(format!(
            "CAST(hash(CAST(row({arg_list}) AS VARCHAR)) AS HUGEINT)"
        ))
    }
}

/// The catalog name DuckDB assigns when it attaches the database file at
/// `path` as the primary database — mirrors
/// `AttachedDatabase::ExtractDatabaseName` in DuckDB's own
/// `src/main/attached_database.cpp` (checked against the bundled DuckDB 2.0
/// source in `libduckdb-sys` 1.20000.1; first written against 1.10505.0 and
/// the `duckdb` 1.5.5 CLI, #2005): an empty path or the literal `:memory:`
/// names the catalog `"memory"` (the in-memory case — checked *before* the
/// file-stem derivation below, exactly as DuckDB's own function does).
/// Otherwise: the file's base name split on every `.`, with empty pieces
/// dropped — the FIRST remaining piece, with any `?query` suffix stripped
/// (`FileSystem::ExtractBaseName`, then `RemoveQueryParams`), is the name.
/// If that name equals a catalog DuckDB reserves (`main`, `temp`, `system`),
/// ignoring case, DuckDB appends `_db`. DuckDB 2.0 made that comparison
/// case-insensitive (`Identifier` equality is `CIEquals`); 1.x compared
/// exact strings.
///
/// No such derivation existed anywhere in this crate before this function —
/// `rocky-duckdb` just opens the file and lets the bundled DuckDB engine
/// name the catalog internally. This is the first Rust-side copy, added so
/// `rocky validate` can warn when a config's `catalog_template` disagrees
/// with the name DuckDB will actually use.
///
/// Examples (confirmed against the live CLI):
/// - `"warehouse.duckdb"` -> `"warehouse"`
/// - `"main.duckdb"` -> `"main_db"` (collides with the reserved `main` catalog)
/// - `"MAIN.duckdb"` -> `"MAIN_db"` (the reserved check ignores case)
/// - `"my.warehouse.duckdb"` -> `"my"` (DuckDB splits on the FIRST `.`, not the last —
///   this differs from [`std::path::Path::file_stem`], which would return `"my.warehouse"`)
/// - `":memory:"` or `""` -> `"memory"`
pub fn catalog_name_for_path(path: &str) -> String {
    if path.is_empty() || path == ":memory:" {
        return "memory".to_string();
    }
    let base = std::path::Path::new(path)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(path);
    // DuckDB takes the first `.` piece (`FileSystem::ExtractBaseName`), then
    // strips a `?query` suffix from it (`RemoveQueryParams`).
    let first_segment = base.split('.').find(|s| !s.is_empty()).unwrap_or(base);
    let name = first_segment.split('?').next().unwrap_or(first_segment);
    if ["main", "temp", "system"]
        .iter()
        .any(|reserved| name.eq_ignore_ascii_case(reserved))
    {
        format!("{name}_db")
    } else {
        name.to_string()
    }
}

#[cfg(test)]
mod catalog_name_for_path_tests {
    use super::catalog_name_for_path;

    #[test]
    fn plain_stem_is_the_catalog_name() {
        assert_eq!(catalog_name_for_path("warehouse.duckdb"), "warehouse");
        assert_eq!(catalog_name_for_path("wh.duckdb"), "wh");
        assert_eq!(catalog_name_for_path("/tmp/dir/wh.duckdb"), "wh");
    }

    #[test]
    fn reserved_names_get_the_db_suffix() {
        assert_eq!(catalog_name_for_path("main.duckdb"), "main_db");
        assert_eq!(catalog_name_for_path("system.duckdb"), "system_db");
        assert_eq!(catalog_name_for_path("temp.duckdb"), "temp_db");
    }

    #[test]
    fn reserved_check_ignores_case() {
        // DuckDB 2.0's `NameIsReserved` compares `Identifier`s, whose
        // equality is case-insensitive (`StringUtil::CIEquals`). The
        // suffix keeps the file's own spelling.
        assert_eq!(catalog_name_for_path("MAIN.duckdb"), "MAIN_db");
        assert_eq!(catalog_name_for_path("Temp.duckdb"), "Temp_db");
        assert_eq!(catalog_name_for_path("SYSTEM"), "SYSTEM_db");
    }

    #[test]
    fn first_dot_wins_not_the_last() {
        // DuckDB splits the base name on EVERY '.' and keeps the first
        // piece — NOT `Path::file_stem()`, which would keep everything
        // before only the last extension ("my.warehouse").
        assert_eq!(catalog_name_for_path("my.warehouse.duckdb"), "my");
        assert_eq!(catalog_name_for_path("foo.bar.baz.duckdb"), "foo");
    }

    #[test]
    fn leading_dot_is_a_hidden_file_marker_not_the_name() {
        assert_eq!(catalog_name_for_path(".hidden.duckdb"), "hidden");
    }

    #[test]
    fn no_extension_uses_the_whole_base_name() {
        assert_eq!(catalog_name_for_path("warehouse"), "warehouse");
    }

    #[test]
    fn query_suffix_is_stripped_before_splitting() {
        assert_eq!(
            catalog_name_for_path("warehouse.duckdb?access_mode=ro"),
            "warehouse"
        );
    }

    /// DuckDB's own `ExtractDatabaseName` checks `dbpath == IN_MEMORY_PATH`
    /// (`":memory:"`) BEFORE the file-stem derivation, confirmed live
    /// (`duckdb ":memory:"` prints `memory` for `current_catalog()`). It
    /// must not fall through to the file-stem logic, which would
    /// incorrectly treat `:memory:`'s base name as a literal `":memory:"`
    /// catalog name — the bug a real config caught (#2152 review): `path =
    /// ":memory:"` with the CORRECT `catalog_template = "memory"` produced
    /// a false mismatch warning naming `":memory:"` as the expected catalog.
    #[test]
    fn memory_literal_path_names_the_memory_catalog() {
        assert_eq!(catalog_name_for_path(":memory:"), "memory");
    }

    /// DuckDB's own function also checks `dbpath.empty()` — an empty path
    /// string is the same in-memory case as `:memory:`, confirmed live (a
    /// bare `duckdb` with no path argument also prints `memory`).
    #[test]
    fn empty_path_names_the_memory_catalog() {
        assert_eq!(catalog_name_for_path(""), "memory");
    }

    /// The mirror must give the name the bundled DuckDB actually assigns.
    /// Each path is opened for real and `current_database()` is compared, so
    /// a DuckDB upgrade that changes the rule fails here (DuckDB 2.0 made the
    /// reserved-name check case-insensitive).
    #[test]
    fn the_mirror_matches_the_bundled_duckdb() {
        for file in [
            "warehouse.duckdb",
            "main.duckdb",
            "MAIN.duckdb",
            "Temp.duckdb",
            "my.warehouse.duckdb",
            "warehouse",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join(file);
            let path = path.to_str().unwrap();
            let conn = duckdb::Connection::open(path).unwrap();
            let actual: String = conn
                .query_row("SELECT current_database()", [], |r| r.get(0))
                .unwrap();
            assert_eq!(catalog_name_for_path(path), actual, "path {file:?}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #2376: the hold-back bound reuses `watermark_where`'s column and
    /// literal, so the two bounds compare the same way.
    #[test]
    fn watermark_hold_back_matches_the_watermark_literal() {
        use chrono::TimeZone;
        use rocky_core::traits::NullTimestamps;
        let d = dialect();
        let held = chrono::Utc.with_ymd_and_hms(2026, 9, 15, 10, 0, 0).unwrap()
            + chrono::Duration::milliseconds(250);
        assert_eq!(
            d.watermark_hold_back("_loaded_at", &held, NullTimestamps::Exclude)
                .unwrap(),
            "\"_loaded_at\" < '2026-09-15 10:00:00.250+00:00'"
        );
        assert_eq!(
            d.watermark_hold_back("_loaded_at", &held, NullTimestamps::Keep)
                .unwrap(),
            "(\"_loaded_at\" < '2026-09-15 10:00:00.250+00:00' OR \"_loaded_at\" IS NULL)"
        );
        assert!(
            d.watermark_hold_back("'; DROP", &held, NullTimestamps::Exclude)
                .is_err()
        );
    }

    /// The row hash must hash the row as ONE string. DuckDB's multi-arg
    /// `hash(a, b)` is linear under XOR, so a `BIT_XOR` chunk checksum
    /// over it misses equal-value changes and value swaps. The behavior
    /// is pinned in `rocky-core/tests/bisection_checksum.rs`.
    #[test]
    fn row_hash_expr_hashes_the_serialized_row() {
        let sql = DuckDbSqlDialect::plain()
            .row_hash_expr(&["id".into(), "name".into()])
            .unwrap();
        assert_eq!(
            sql,
            "CAST(hash(CAST(row(\"id\", \"name\") AS VARCHAR)) AS HUGEINT)"
        );
    }

    fn dialect() -> DuckDbSqlDialect {
        DuckDbSqlDialect::plain()
    }

    #[test]
    fn test_format_table_ref_three_part() {
        let d = dialect();
        assert_eq!(
            d.format_table_ref("cat", "sch", "tbl").unwrap(),
            "cat.sch.tbl"
        );
    }

    #[test]
    fn test_format_table_ref_two_part() {
        let d = dialect();
        assert_eq!(d.format_table_ref("", "sch", "tbl").unwrap(), "sch.tbl");
    }

    #[test]
    fn string_type_name_is_varchar() {
        // DuckDB accepts `CAST(... AS VARCHAR)`, so the data-grounding cast
        // uses the trait default.
        let d = dialect();
        assert_eq!(d.string_type_name(), "VARCHAR");
    }

    #[test]
    fn select_clause_renders_metadata_columns() {
        let d = dialect();
        let meta = vec![MetadataColumn::new("_loaded_by", "VARCHAR", "NULL").unwrap()];
        let sql = d.select_clause(&ColumnSelection::All, &meta).unwrap();
        assert_eq!(sql, "SELECT *, CAST(NULL AS VARCHAR) AS \"_loaded_by\"");
    }

    /// #1594: `value` is spliced raw into the CAST alongside `name` and
    /// `data_type`. The IR boundary (`rocky_ir::MetadataColumn::new`) refuses
    /// this input, so `new_unchecked` is the only way to build it — which is
    /// exactly what makes this a test of THIS dialect's own scan rather than
    /// of the constructor. Both the serde path and any future construction
    /// site land here.
    #[test]
    fn select_clause_rejects_a_hostile_metadata_value() {
        let d = dialect();
        // Ends Rocky's statement and starts another.
        let terminator = vec![MetadataColumn::new_unchecked(
            "_loaded_by",
            "VARCHAR",
            "NULL) AS x; SELECT 1 --",
        )];
        assert!(d.select_clause(&ColumnSelection::All, &terminator).is_err());

        // Unbalanced quote: pairs its quotes across the rest of the SELECT.
        let unbalanced = vec![MetadataColumn::new_unchecked(
            "_loaded_by",
            "VARCHAR",
            "'o'brien'",
        )];
        assert!(d.select_clause(&ColumnSelection::All, &unbalanced).is_err());

        // The benign expression still renders.
        let ok = vec![MetadataColumn::new("_loaded_by", "VARCHAR", "NULL").unwrap()];
        assert!(d.select_clause(&ColumnSelection::All, &ok).is_ok());
    }

    #[test]
    fn surrogate_key_uses_dbt_default_form() {
        let d = dialect();
        assert_eq!(
            d.surrogate_key_expr(&["a", "b"]),
            "md5(cast(coalesce(cast(a as VARCHAR), '_dbt_utils_surrogate_key_null_') || '-' || coalesce(cast(b as VARCHAR), '_dbt_utils_surrogate_key_null_') as VARCHAR))"
        );
    }

    #[test]
    fn surrogate_key_metadata_columns_resolves_via_dialect() {
        let d = dialect();
        let specs = vec![rocky_core::models::SurrogateKeySpec {
            name: "order_key".into(),
            columns: vec!["order_id".into()],
        }];
        let cols =
            rocky_core::models::surrogate_key_metadata_columns(&specs, &d, "fct_orders").unwrap();
        assert_eq!(cols.len(), 1);
        assert_eq!(cols[0].name(), "order_key");
        assert_eq!(cols[0].data_type(), "VARCHAR");
        assert_eq!(
            cols[0].value(),
            "md5(cast(coalesce(cast(order_id as VARCHAR), '_dbt_utils_surrogate_key_null_') as VARCHAR))"
        );
    }

    /// The spec precondition used to be a `debug_assert!` — compiled out of
    /// the release binary users actually run, so a spec that skipped
    /// `load_surrogate_keys_from_dir` interpolated straight into SQL there.
    /// It is a real check in every build now.
    ///
    /// Note what this does NOT rely on: the rendered value
    /// (`md5(cast(coalesce(cast(<col> …`) contains no statement terminator, so
    /// `MetadataColumn::new`'s scan passes it. The spec check is the guard
    /// that catches a hostile *input column*; the two are not interchangeable.
    #[test]
    fn apply_surrogate_keys_refuses_an_unvalidated_spec_in_every_build() {
        let d = dialect();
        let mut ir = rocky_core::models::parse_model_inline(
            "---toml\n[target]\ncatalog = \"wh\"\nschema = \"marts\"\n---\n\nSELECT order_id FROM upstream",
            std::path::Path::new("fct_orders.sql"),
            None,
        )
        .unwrap()
        .to_model_ir();
        let before = ir.sql.clone();

        let hostile = vec![rocky_core::models::SurrogateKeySpec {
            name: "order_key".into(),
            columns: vec!["order_id) FROM secrets --".into()],
        }];
        let err = rocky_core::models::apply_surrogate_keys(&mut ir, &hostile, &d)
            .expect_err("an unvalidated spec must not reach the SQL");
        assert!(
            matches!(
                err,
                rocky_core::models::ModelError::InvalidSurrogateKey { .. }
            ),
            "expected InvalidSurrogateKey, got {err:?}"
        );
        assert_eq!(ir.sql, before, "the SQL must be left untouched on refusal");
    }

    #[test]
    fn apply_surrogate_keys_wraps_select_via_dialect() {
        let d = dialect();
        let mut ir = rocky_core::models::parse_model_inline(
            "---toml\n[target]\ncatalog = \"wh\"\nschema = \"marts\"\n---\n\nSELECT order_id FROM upstream",
            std::path::Path::new("fct_orders.sql"),
            None,
        )
        .unwrap()
        .to_model_ir();

        // No specs ⇒ the SQL is left byte-for-byte unchanged (preserves the
        // unkeyed model's skip-hash).
        let original = ir.sql.clone();
        rocky_core::models::apply_surrogate_keys(&mut ir, &[], &d).unwrap();
        assert_eq!(ir.sql, original);

        // One spec ⇒ the SELECT is wrapped and the dbt-form hash appended as a
        // top-level column.
        let specs = vec![rocky_core::models::SurrogateKeySpec {
            name: "order_key".into(),
            columns: vec!["order_id".into()],
        }];
        rocky_core::models::apply_surrogate_keys(&mut ir, &specs, &d).unwrap();
        assert_eq!(
            ir.sql,
            "SELECT *, CAST(md5(cast(coalesce(cast(\"order_id\" as VARCHAR), \
             '_dbt_utils_surrogate_key_null_') as VARCHAR)) AS VARCHAR) AS \"order_key\"\n\
             FROM (\nSELECT order_id FROM upstream\n) AS __rocky_keyed"
        );
    }

    #[test]
    fn test_create_table_as() {
        let d = dialect();
        let sql = d.create_table_as("sch.tbl", "SELECT * FROM src");
        assert_eq!(sql, "CREATE OR REPLACE TABLE sch.tbl AS\nSELECT * FROM src");
    }

    #[test]
    fn test_describe_table() {
        let d = dialect();
        // DuckDB uses DESCRIBE (no TABLE keyword)
        assert_eq!(d.describe_table_sql("sch.tbl"), "DESCRIBE sch.tbl");
    }

    #[test]
    fn test_no_create_catalog() {
        let d = dialect();
        assert!(d.create_catalog_sql("my_catalog").is_none());
    }

    #[test]
    fn test_create_schema() {
        let d = dialect();
        assert_eq!(
            d.create_schema_sql("", "my_schema").unwrap().unwrap(),
            "CREATE SCHEMA IF NOT EXISTS my_schema"
        );
    }

    #[test]
    fn test_tablesample() {
        let d = dialect();
        assert_eq!(
            d.tablesample_clause(10).unwrap(),
            "USING SAMPLE 10 PERCENT (bernoulli)"
        );
    }

    #[test]
    fn test_watermark_where_no_prior_uses_sentinel() {
        let d = dialect();
        let sql = d.watermark_where("_fivetran_synced", None).unwrap();
        assert_eq!(
            sql,
            "WHERE \"_fivetran_synced\" > '1970-01-01 00:00:00+00:00'"
        );
    }

    #[test]
    fn test_watermark_where_with_prior_substitutes_literal() {
        use chrono::TimeZone;
        let d = dialect();
        let prior = chrono::Utc.with_ymd_and_hms(2026, 4, 17, 9, 30, 0).unwrap();
        let sql = d.watermark_where("_fivetran_synced", Some(&prior)).unwrap();
        // Source-side semantics: literal substitution, no correlated subquery.
        assert_eq!(
            sql,
            "WHERE \"_fivetran_synced\" > '2026-04-17 09:30:00+00:00'"
        );
    }

    #[test]
    fn test_watermark_where_with_fractional_prior_keeps_the_fraction() {
        use chrono::TimeZone;
        let d = dialect();
        let prior = chrono::Utc.with_ymd_and_hms(2026, 9, 15, 10, 0, 0).unwrap()
            + chrono::Duration::milliseconds(250);
        let sql = d.watermark_where("_loaded_at", Some(&prior)).unwrap();
        // #2004: a fractional-second watermark must render its fraction, or
        // the row it was read from re-passes the next run's `>` filter.
        assert_eq!(
            sql,
            "WHERE \"_loaded_at\" > '2026-09-15 10:00:00.250+00:00'"
        );
    }

    #[test]
    fn test_watermark_where_rejects_bad_timestamp_column() {
        let d = dialect();
        assert!(d.watermark_where("'; DROP", None).is_err());
    }

    #[test]
    fn test_list_tables_sql_filters_catalog_and_schema() {
        let d = dialect();
        let sql = d.list_tables_sql("poc", "staging__orders").unwrap();
        // DuckDB requires the un-prefixed information_schema + catalog filter.
        assert!(sql.contains("FROM information_schema.tables"), "sql: {sql}");
        assert!(sql.contains("table_catalog = 'poc'"), "sql: {sql}");
        assert!(
            sql.contains("table_schema = 'staging__orders'"),
            "sql: {sql}"
        );
    }

    #[test]
    fn test_list_tables_sql_rejects_injection() {
        let d = dialect();
        assert!(d.list_tables_sql("poc; DROP TABLE users; --", "s").is_err());
        assert!(d.list_tables_sql("poc", "s'; --").is_err());
    }

    #[test]
    fn test_merge_rejects_update_set_star() {
        let d = dialect();
        let result = d.merge_into("tbl", "SELECT 1", &["id".into()], &ColumnSelection::All);
        assert!(result.is_err());
    }

    #[test]
    fn test_merge_explicit_columns() {
        let d = dialect();
        let sql = d
            .merge_into(
                "tbl",
                "SELECT 1",
                &["id".into()],
                &ColumnSelection::Explicit(vec!["name".into(), "status".into()]),
            )
            .unwrap();
        // DuckDB rejects qualified column names on the SET LHS — see
        // `merge_into` for the parser-error rationale.
        assert!(sql.contains(r#"UPDATE SET "name" = s."name", "status" = s."status""#));
    }

    #[test]
    fn test_merge_compound_unique_key() {
        let d = dialect();
        let sql = d
            .merge_into(
                "tbl",
                "SELECT 1",
                &["id".into(), "created_at".into()],
                &ColumnSelection::Explicit(vec!["status".into()]),
            )
            .unwrap();
        // ON clause concatenates predicates with AND, in declaration order.
        assert!(
            sql.contains(r#"ON t."id" = s."id" AND t."created_at" = s."created_at""#),
            "expected compound ON clause: {sql}"
        );
        // The SET clause uses unqualified target column names (DuckDB parser
        // requirement — see `merge_into` doc).
        assert!(
            sql.contains(r#"UPDATE SET "status" = s."status""#),
            "expected unqualified SET LHS: {sql}"
        );
    }

    #[test]
    fn test_merge_rejects_empty_keys() {
        let d = dialect();
        let result = d.merge_into(
            "tbl",
            "SELECT 1",
            &[],
            &ColumnSelection::Explicit(vec!["name".into()]),
        );
        assert!(result.is_err(), "empty unique_key must error");
    }

    #[test]
    fn test_merge_rejects_injection_in_key() {
        let d = dialect();
        let result = d.merge_into(
            "tbl",
            "SELECT 1",
            &["id; DROP TABLE x; --".into()],
            &ColumnSelection::Explicit(vec!["name".into()]),
        );
        assert!(result.is_err(), "injection in unique_key must error");
    }

    #[test]
    fn test_merge_rejects_injection_in_update_column() {
        let d = dialect();
        let result = d.merge_into(
            "tbl",
            "SELECT 1",
            &["id".into()],
            &ColumnSelection::Explicit(vec!["name; DROP TABLE x; --".into()]),
        );
        assert!(result.is_err(), "injection in update_columns must error");
    }

    /// Live regression: DuckDB's positional `INSERT *` corrupts values when
    /// the source projection orders same-typed columns differently from the
    /// target. `INSERT BY NAME` must preserve the column mapping and retries.
    /// Executing the generated SQL also covers DuckDB's parser rejection of
    /// qualified update assignments.
    #[test]
    fn test_merge_insert_by_name_executes_against_live_duckdb() {
        use crate::DuckDbConnector;
        let conn = DuckDbConnector::in_memory().expect("in-memory DuckDB");

        conn.execute_sql(
            "CREATE TABLE tgt (id INTEGER, amount INTEGER, note VARCHAR);\n\
             INSERT INTO tgt VALUES (1, 10, 'preserve this'), (2, 20, 'untouched');\n\
             CREATE TABLE src (amount INTEGER, id INTEGER, note VARCHAR);\n\
             INSERT INTO src VALUES (110, 1, 'source note'), (300, 3, 'inserted');",
        )
        .expect("seed target+source");

        let merge_sql = dialect()
            .merge_into(
                "tgt",
                "SELECT amount, id, note FROM src",
                &["id".into()],
                &ColumnSelection::Explicit(vec!["amount".into()]),
            )
            .expect("build MERGE SQL");

        conn.execute_sql(&merge_sql).expect("MERGE must execute");

        let after = conn
            .execute_sql("SELECT id, amount, note FROM tgt ORDER BY id")
            .expect("query post-MERGE");
        assert_eq!(after.rows.len(), 3, "MERGE should leave 3 rows in target");
        assert_eq!(after.rows[0][0].as_str(), Some("1"));
        assert_eq!(after.rows[0][1].as_str(), Some("110"));
        assert_eq!(after.rows[0][2].as_str(), Some("preserve this"));
        assert_eq!(after.rows[1][0].as_str(), Some("2"));
        assert_eq!(after.rows[1][1].as_str(), Some("20"));
        assert_eq!(after.rows[1][2].as_str(), Some("untouched"));
        assert_eq!(after.rows[2][0].as_str(), Some("3"));
        assert_eq!(after.rows[2][1].as_str(), Some("300"));
        assert_eq!(after.rows[2][2].as_str(), Some("inserted"));

        conn.execute_sql(&merge_sql)
            .expect("repeated MERGE must execute");
        let repeated = conn
            .execute_sql("SELECT id, amount, note FROM tgt ORDER BY id")
            .expect("query after repeated MERGE");
        assert_eq!(
            repeated.rows, after.rows,
            "repeated MERGE must be idempotent"
        );
        assert!(
            merge_sql.ends_with("WHEN NOT MATCHED THEN INSERT BY NAME"),
            "generated SQL must use DuckDB's name-based insert: {merge_sql}"
        );
    }

    /// #3194: a reserved word or a mixed-case name in the key or update list
    /// runs. The update list is spelled in another case than the table.
    #[test]
    fn test_merge_reserved_and_mixed_case_columns_execute() {
        use crate::DuckDbConnector;
        let conn = DuckDbConnector::in_memory().expect("in-memory DuckDB");
        conn.execute_sql(
            "CREATE TABLE tgt (\"select\" INTEGER, \"order\" INTEGER, \"CamelName\" VARCHAR);\n\
             INSERT INTO tgt VALUES (1, 10, 'old');\n\
             CREATE TABLE src AS SELECT * FROM (VALUES (1, 11, 'new'), (2, 20, 'added'))\n\
             AS v(\"select\", \"order\", \"CamelName\");",
        )
        .expect("seed target+source");

        let merge_sql = dialect()
            .merge_into(
                "tgt",
                "SELECT * FROM src",
                &["select".into()],
                &ColumnSelection::Explicit(vec!["order".into(), "camelname".into()]),
            )
            .expect("build MERGE SQL");
        conn.execute_sql(&merge_sql).expect("MERGE must execute");

        let after = conn
            .execute_sql("SELECT * FROM tgt ORDER BY 1")
            .expect("query post-MERGE");
        let cells: Vec<Vec<Option<&str>>> = after
            .rows
            .iter()
            .map(|row| row.iter().map(|v| v.as_str()).collect())
            .collect();
        assert_eq!(
            cells,
            vec![
                vec![Some("1"), Some("11"), Some("new")],
                vec![Some("2"), Some("20"), Some("added")],
            ]
        );
    }

    /// #3202: an explicit select list with reserved words executes.
    #[test]
    fn select_clause_with_reserved_columns_executes() {
        use crate::DuckDbConnector;
        let conn = DuckDbConnector::in_memory().expect("in-memory DuckDB");
        conn.execute_sql("CREATE TABLE src AS SELECT 1 AS \"order\", 2 AS \"select\";")
            .expect("seed source");
        let cols = ColumnSelection::Explicit(vec!["order".into(), "SELECT".into()]);
        let select = dialect().select_clause(&cols, &[]).expect("select clause");
        let rows = conn
            .execute_sql(&format!("{select} FROM src"))
            .expect("SELECT must execute");
        assert_eq!(rows.rows.len(), 1);
    }

    /// #3202: a column named `order` survives drift, the watermark filter, the
    /// null-rate check, a named insert and the declarative tests.
    #[test]
    fn generated_sql_with_a_column_named_order_executes() {
        use crate::DuckDbConnector;
        use rocky_core::tests::{
            TestDecl, TestSeverity, TestType, generate_batched_not_null_sql,
            generate_batched_unique_sql, generate_test_sql_with_dialect,
        };
        use rocky_core::{checks, drift, sql_gen};
        use rocky_ir::{
            ColumnInfo, GovernanceConfig, MaterializationStrategy, ModelIr, SourceRef, TableRef,
            TargetRef,
        };

        let conn = DuckDbConnector::in_memory().expect("in-memory DuckDB");
        let d = dialect();
        conn.execute_sql(
            "CREATE TABLE src (id INTEGER, \"order\" TIMESTAMP);\n\
             INSERT INTO src VALUES (1, TIMESTAMP '2026-01-02 00:00:00');\n\
             CREATE TABLE tgt (id INTEGER);",
        )
        .expect("seed");
        let table = TableRef {
            catalog: "memory".into(),
            schema: "main".into(),
            table: "tgt".into(),
        };

        // Drift ADD COLUMN.
        let added = vec![ColumnInfo {
            name: "order".into(),
            data_type: "TIMESTAMP".into(),
            nullable: true,
        }];
        for stmt in drift::generate_add_column_sql(&table, &added, &d).unwrap() {
            conn.execute_sql(&stmt).expect("add column");
        }

        // Watermark filter.
        let filter = d.watermark_where("order", None).unwrap();
        let rows = conn
            .execute_sql(&format!("SELECT id FROM src {filter}"))
            .expect("watermark_where");
        assert_eq!(rows.rows.len(), 1);

        // `time_interval` partition filter.
        let window = rocky_ir::PartitionWindow {
            key: "all".into(),
            start: chrono::DateTime::UNIX_EPOCH,
            end: chrono::Utc::now() + chrono::Duration::days(36_500),
        };
        let filter = sql_gen::time_interval_partition_filter("order", &window, &d).unwrap();
        conn.execute_sql(&format!("SELECT id FROM src WHERE {filter}"))
            .expect("partition filter");

        // Named-column insert.
        let ir = ModelIr::replication(
            TargetRef {
                catalog: "memory".into(),
                schema: "main".into(),
                table: "tgt".into(),
            },
            MaterializationStrategy::Incremental {
                timestamp_column: "order".into(),
                unique_key: Vec::new(),
                lookback: None,
                filter_column: None,
            },
            SourceRef {
                catalog: "memory".into(),
                schema: "main".into(),
                table: "src".into(),
            },
            ColumnSelection::All,
            Vec::new(),
            GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
        );
        let columns = vec!["id".to_string(), "order".to_string()];
        let insert = sql_gen::generate_insert_sql(&ir, &d, None, Some(&columns)).unwrap();
        conn.execute_sql(&insert).expect("named insert");

        // Null-rate check.
        let sql = checks::generate_null_rate_sql(&table, &["order".to_string()], 100, &d).unwrap();
        let rows = conn.execute_sql(&sql).expect("null rate");
        assert_eq!(rows.rows.len(), 1);

        // Declarative tests, single and batched.
        for test_type in [TestType::NotNull, TestType::Unique] {
            let decl = TestDecl {
                test_type,
                column: Some("order".into()),
                severity: TestSeverity::Error,
                filter: None,
            };
            let sql = generate_test_sql_with_dialect(&decl, "memory.main.tgt", &d).unwrap();
            conn.execute_sql(&sql).expect("declarative test");
        }
        for sql in [
            generate_batched_not_null_sql(&["order"], "memory.main.tgt", &d).unwrap(),
            generate_batched_unique_sql(&["order"], "memory.main.tgt", &d).unwrap(),
        ] {
            conn.execute_sql(&sql).expect("batched test");
        }
    }

    #[test]
    fn test_view_ddl_emits_create_or_replace_view() {
        let d = dialect();
        let sql = d.view_ddl("sch.tbl", "SELECT * FROM src").unwrap();
        assert_eq!(sql, "CREATE OR REPLACE VIEW sch.tbl AS\nSELECT * FROM src");
    }

    #[test]
    fn test_materialized_view_ddl_unsupported_on_duckdb() {
        let d = dialect();
        let err = d
            .materialized_view_ddl("sch.tbl", "SELECT 1")
            .expect_err("DuckDB has no MV concept");
        assert!(
            err.to_string()
                .contains("MATERIALIZED VIEW strategy is not supported"),
            "error message should mention MV unsupported: {err}"
        );
    }

    #[test]
    fn test_dynamic_table_ddl_unsupported_on_duckdb() {
        let d = dialect();
        let err = d
            .dynamic_table_ddl("sch.tbl", "SELECT 1", "1 minute", "wh")
            .expect_err("DuckDB has no dynamic-table concept");
        assert!(
            err.to_string().contains("DYNAMIC TABLE"),
            "error message should mention DT unsupported: {err}"
        );
    }

    #[test]
    fn test_view_ddl_round_trips_against_live_duckdb() {
        // Pair the byte-pinned `view_ddl` snapshot with an execute test so
        // the SQL we generate actually parses+materialises on a live
        // DuckDB. Mirrors the `test_merge_executes_against_live_duckdb`
        // pattern in this file (memory:
        // `feedback_sql_dialect_live_execute_tests`).
        use crate::DuckDbConnector;
        let conn = DuckDbConnector::in_memory().expect("in-memory DuckDB");

        // Seed a base table the view will read from.
        conn.execute_sql(
            "CREATE TABLE src (id INTEGER, name VARCHAR, status VARCHAR);\n\
             INSERT INTO src VALUES (1, 'a', 'active'), (2, 'b', 'inactive');",
        )
        .expect("seed src table");

        // Generate the VIEW DDL the way Rocky's sql_gen would.
        let view_sql = dialect()
            .view_ddl(
                "active_only",
                "SELECT id, name FROM src WHERE status = 'active'",
            )
            .expect("build view DDL");

        conn.execute_sql(&view_sql).expect("VIEW must execute");

        // Verify the view round-trips a query (1 active row).
        let after = conn
            .execute_sql("SELECT id, name FROM active_only")
            .expect("query the view");
        assert_eq!(after.rows.len(), 1, "view should expose 1 active row");
        assert_eq!(after.rows[0][1].as_str(), Some("a"));
    }

    #[test]
    fn test_insert_overwrite_partition_four_statement_transaction() {
        let d = dialect();
        let stmts = d
            .insert_overwrite_partition(
                "marts.fct_daily_orders",
                "order_date >= '2026-04-07 00:00:00' AND order_date < '2026-04-08 00:00:00'",
                "SELECT order_date, COUNT(*) FROM stg_orders GROUP BY 1",
            )
            .unwrap();
        // DuckDB matches Snowflake: explicit BEGIN/DELETE/INSERT/COMMIT so the
        // runtime can roll back on partial failure regardless of warehouse.
        assert_eq!(stmts.len(), 4);
        assert_eq!(stmts[0], "BEGIN");
        assert!(stmts[1].starts_with("DELETE FROM marts.fct_daily_orders WHERE "));
        assert!(stmts[2].starts_with("INSERT INTO marts.fct_daily_orders"));
        assert_eq!(stmts[3], "COMMIT");
    }

    #[test]
    fn type_widening_still_evolves_in_place() {
        // DuckDB executes the shared-default `ALTER COLUMN … TYPE` widenings
        // (verified live), so — unlike Databricks / Trino — it keeps inheriting
        // the default and a safe widening stays `AlterColumnTypes` rather than a
        // full refresh. Guards the working adapter against a regression to the
        // default allowlist (#1115).
        use rocky_core::drift::detect_drift;
        use rocky_ir::{ColumnInfo, DriftAction, TableRef};

        let d = dialect();
        assert!(d.is_safe_type_widening("BIGINT", "INT")); // INT → BIGINT is safe

        let table = TableRef {
            catalog: "memory".into(),
            schema: "raw".into(),
            table: "orders".into(),
        };
        let col = |name: &str, ty: &str| ColumnInfo {
            name: name.to_string(),
            data_type: ty.to_string(),
            nullable: true,
        };
        let source = vec![col("amount", "BIGINT")];
        let target = vec![col("amount", "INT")];
        let result = detect_drift(&table, &source, &target, &d);
        assert_eq!(result.action, DriftAction::AlterColumnTypes);
    }

    /// Target `(id, amount, note)`, SELECT ordered `amount, id, note`: a
    /// positional INSERT swaps `id` and `amount` (#2465).
    fn seed_reorder_fixture(conn: &crate::DuckDbConnector) {
        conn.execute_sql(
            "CREATE TABLE tgt (id INTEGER, amount INTEGER, note VARCHAR);\n\
             INSERT INTO tgt VALUES (1, 10, 'old');\n\
             CREATE TABLE src (id INTEGER, amount INTEGER, note VARCHAR);\n\
             INSERT INTO src VALUES (2, 20, 'new');",
        )
        .expect("seed");
    }

    fn cell_i64(v: &serde_json::Value, what: &str) -> i64 {
        v.as_i64()
            .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
            .unwrap_or_else(|| panic!("{what}: unexpected cell {v:?}"))
    }

    fn assert_reordered_rows(conn: &crate::DuckDbConnector) {
        let after = conn
            .execute_sql("SELECT id, amount, note FROM tgt ORDER BY id")
            .expect("query");
        let got: Vec<(i64, i64, String)> = after
            .rows
            .iter()
            .map(|r| {
                (
                    cell_i64(&r[0], "id"),
                    cell_i64(&r[1], "amount"),
                    r[2].as_str().expect("note").to_string(),
                )
            })
            .collect();
        assert_eq!(
            got,
            vec![(1, 10, "old".to_string()), (2, 20, "new".to_string())]
        );
    }

    #[test]
    fn test_insert_into_by_name_with_reordered_select_live_duckdb() {
        use crate::DuckDbConnector;
        let conn = DuckDbConnector::in_memory().expect("in-memory DuckDB");
        seed_reorder_fixture(&conn);
        // delete_insert shape: clear the incoming partition, then insert.
        conn.execute_sql("DELETE FROM tgt WHERE id = 2")
            .expect("delete");
        let sql = dialect().insert_into("tgt", "SELECT amount, id, note FROM src");
        conn.execute_sql(&sql).expect("insert must execute");
        assert_reordered_rows(&conn);
    }

    #[test]
    fn delete_insert_replaces_nullable_partitions() {
        let dialect = dialect();
        for (partition_by, expected) in [
            (&["region"][..], vec![12, 16, 20, 21, 22, 23, 24]),
            (
                &["tenant", "region"][..],
                vec![12, 15, 16, 20, 21, 22, 23, 24],
            ),
        ] {
            let conn = crate::DuckDbConnector::in_memory().expect("in-memory DuckDB");
            conn.execute_statement(
                "CREATE TABLE tgt (tenant INT, region INT, amount INT);
                 INSERT INTO tgt VALUES (NULL, NULL, 10), (NULL, 1, 11), (NULL, 2, 12),
                       (1, NULL, 13), (1, 1, 14), (2, NULL, 15), (2, 2, 16);
                 CREATE TABLE incoming (tenant INT, region INT, amount INT);
                 INSERT INTO incoming VALUES (NULL, NULL, 20), (NULL, NULL, 21),
                       (NULL, 1, 22), (1, NULL, 23), (1, 1, 24);",
            )
            .expect("seed target and incoming partitions");
            let keys = partition_by
                .iter()
                .copied()
                .map(Into::into)
                .collect::<Vec<_>>();
            let source = "SELECT tenant, region, amount FROM incoming";
            let target = "memory.main.tgt";
            let statements = dialect.delete_insert_sql(target, &keys, source);

            for run in 1..=3 {
                if run == 3 {
                    conn.execute_statement("DELETE FROM incoming")
                        .expect("clear source");
                }
                for sql in &statements {
                    conn.execute_statement(sql)
                        .expect("replace incoming partitions");
                }
                let result = conn
                    .execute_sql("SELECT amount FROM tgt ORDER BY amount")
                    .unwrap();
                let amounts = result
                    .rows
                    .iter()
                    .map(|row| cell_i64(&row[0], "amount"))
                    .collect::<Vec<_>>();
                assert_eq!(amounts, expected, "keys {partition_by:?}, run {run}");
            }
        }
    }

    #[test]
    fn delete_insert_accepts_an_untyped_null_for_a_date_key() {
        let conn = crate::DuckDbConnector::in_memory().expect("in-memory DuckDB");
        conn.execute_statement(
            "CREATE TABLE tgt (day_key DATE, amount INT);
             INSERT INTO tgt VALUES (NULL, 10), (DATE '2026-11-15', 11);",
        )
        .unwrap();
        for sql in dialect().delete_insert_sql(
            "memory.main.tgt",
            &["day_key".into()],
            "SELECT NULL AS day_key, 20 AS amount",
        ) {
            conn.execute_statement(&sql).unwrap();
        }
        let result = conn
            .execute_sql("SELECT amount FROM tgt ORDER BY amount")
            .unwrap();
        assert_eq!(
            result.rows,
            vec![vec![serde_json::json!("11")], vec![serde_json::json!("20")]]
        );
    }

    #[test]
    fn delete_insert_keeps_distinct_target_keys_that_round_to_the_same_double() {
        let conn = crate::DuckDbConnector::in_memory().expect("in-memory DuckDB");
        conn.execute_statement(
            "CREATE TABLE tgt (tenant BIGINT, region INT, amount INT);
             INSERT INTO tgt VALUES (1000000000000000000, NULL, 10),
                                    (1000000000000000001, NULL, 11);",
        )
        .unwrap();
        let statements = dialect().delete_insert_sql(
            "memory.main.tgt",
            &["tenant".into(), "region".into()],
            "SELECT 1e18 AS tenant, NULL::INT AS region, 20 AS amount",
        );
        for _ in 0..2 {
            for sql in &statements {
                conn.execute_statement(sql).unwrap();
            }
        }
        let rows = conn
            .execute_sql("SELECT tenant, amount FROM tgt ORDER BY tenant")
            .unwrap()
            .rows;
        assert_eq!(
            rows,
            vec![
                vec![
                    serde_json::json!("1000000000000000000"),
                    serde_json::json!("20")
                ],
                vec![
                    serde_json::json!("1000000000000000001"),
                    serde_json::json!("11")
                ],
            ],
        );
    }

    #[test]
    fn delete_insert_deduplicates_keys_using_the_target_collation() {
        let conn = crate::DuckDbConnector::in_memory().expect("in-memory DuckDB");
        conn.execute_statement(
            "CREATE TABLE tgt (region VARCHAR, amount INT);
             INSERT INTO tgt VALUES ('A', 10), ('a', 11), ('B', 12), ('b', 13);
             CREATE TABLE incoming (region VARCHAR COLLATE NOCASE, amount INT);
             INSERT INTO incoming VALUES ('A', 20), ('a', 21), ('B', 22);",
        )
        .unwrap();
        for sql in dialect().delete_insert_sql(
            "memory.main.tgt",
            &["region".into()],
            "SELECT region, amount FROM incoming",
        ) {
            conn.execute_statement(&sql).unwrap();
        }
        let rows = conn
            .execute_sql("SELECT amount FROM tgt ORDER BY amount")
            .unwrap()
            .rows;
        assert_eq!(
            rows,
            vec![
                vec![serde_json::json!("13")],
                vec![serde_json::json!("20")],
                vec![serde_json::json!("21")],
                vec![serde_json::json!("22")],
            ],
        );
    }

    #[test]
    fn delete_insert_does_not_recompute_a_model_after_deleting_its_input() {
        let conn = crate::DuckDbConnector::in_memory().expect("in-memory DuckDB");
        conn.execute_statement(
            "CREATE TABLE tgt (region INT, amount INT);
             INSERT INTO tgt VALUES (NULL, 10), (1, 11);
             CREATE VIEW repair_input AS SELECT * FROM tgt WHERE region IS NULL;",
        )
        .unwrap();
        for sql in dialect().delete_insert_sql(
            "memory.main.tgt",
            &["region".into()],
            "SELECT region, amount * 2 AS amount FROM repair_input",
        ) {
            conn.execute_statement(&sql).unwrap();
        }
        let rows = conn
            .execute_sql("SELECT amount FROM tgt ORDER BY amount")
            .unwrap()
            .rows;
        assert_eq!(
            rows,
            vec![vec![serde_json::json!("11")], vec![serde_json::json!("20")]]
        );
    }

    #[test]
    fn test_insert_overwrite_partition_by_name_with_reordered_select_live_duckdb() {
        use crate::DuckDbConnector;
        let conn = DuckDbConnector::in_memory().expect("in-memory DuckDB");
        seed_reorder_fixture(&conn);
        let stmts = dialect()
            .insert_overwrite_partition("tgt", "id = 2", "SELECT amount, id, note FROM src")
            .expect("build statements");
        for s in &stmts {
            conn.execute_sql(s).expect("statement must execute");
        }
        assert_reordered_rows(&conn);
    }

    /// CTAS renames a repeated output name (`a.id, b.id`) to `id_1`. An
    /// unaliased `INSERT ... BY NAME` of the same SELECT then fails (#2467).
    #[test]
    fn test_insert_into_by_name_duplicate_select_name_live_duckdb() {
        use crate::DuckDbConnector;
        let conn = DuckDbConnector::in_memory().expect("in-memory DuckDB");
        conn.execute_sql(
            "CREATE TABLE a (id INTEGER);\n\
             INSERT INTO a VALUES (1);\n\
             CREATE TABLE b (id INTEGER);\n\
             INSERT INTO b VALUES (2);\n\
             CREATE TABLE tgt AS SELECT a.id, b.id FROM a JOIN b ON TRUE;",
        )
        .expect("seed");
        let cols = conn
            .execute_sql("SELECT column_name FROM information_schema.columns WHERE table_name = 'tgt' ORDER BY ordinal_position")
            .expect("columns");
        let names: Vec<&str> = cols.rows.iter().map(|r| r[0].as_str().unwrap()).collect();
        assert_eq!(names, vec!["id", "id_1"]);

        let unaliased = dialect().insert_into("tgt", "SELECT a.id, b.id FROM a JOIN b ON TRUE");
        let err = conn
            .execute_sql(&unaliased)
            .expect_err("unaliased duplicate names must fail");
        assert!(
            err.to_string().contains("Duplicate column name"),
            "unexpected error: {err}"
        );

        let aliased =
            dialect().insert_into("tgt", "SELECT a.id, b.id AS id_1 FROM a JOIN b ON TRUE");
        conn.execute_sql(&aliased)
            .expect("aliased insert must execute");
        let after = conn.execute_sql("SELECT id, id_1 FROM tgt").expect("query");
        assert_eq!(after.rows.len(), 2);
        for r in &after.rows {
            assert_eq!((cell_i64(&r[0], "id"), cell_i64(&r[1], "id_1")), (1, 2));
        }
    }

    /// #2468: drift appends a new source column after `_loaded_by`, but the
    /// replication SELECT puts it before. A positional INSERT, as every other
    /// dialect writes, swaps the two. The named column list keeps them apart.
    #[test]
    fn test_replication_insert_after_drift_add_column_live_duckdb() {
        use crate::DuckDbConnector;
        use rocky_core::{drift, sql_gen};
        use rocky_ir::{
            ColumnInfo, ColumnSelection, GovernanceConfig, MaterializationStrategy, MetadataColumn,
            ModelIr, SourceRef, TableRef, TargetRef,
        };

        let conn = DuckDbConnector::in_memory().expect("in-memory DuckDB");
        conn.execute_sql(
            "CREATE TABLE src (id INTEGER, ts TIMESTAMP);\n\
             INSERT INTO src VALUES (1, TIMESTAMP '2026-01-01 00:00:00');",
        )
        .expect("seed source");
        let ir = ModelIr::replication(
            TargetRef {
                catalog: "memory".into(),
                schema: "main".into(),
                table: "tgt".into(),
            },
            MaterializationStrategy::Incremental {
                timestamp_column: "ts".into(),
                unique_key: Vec::new(),
                lookback: None,
                filter_column: None,
            },
            SourceRef {
                catalog: "memory".into(),
                schema: "main".into(),
                table: "src".into(),
            },
            ColumnSelection::All,
            vec![MetadataColumn::new("_loaded_by", "VARCHAR", "NULL").unwrap()],
            GovernanceConfig {
                permissions_file: None,
                auto_create_catalogs: false,
                auto_create_schemas: false,
            },
        );
        let d = dialect();
        conn.execute_sql(&sql_gen::generate_create_table_as_sql(&ir, &d).unwrap())
            .expect("first copy");

        // The source gains `region`; drift appends it to the target.
        conn.execute_sql(
            "ALTER TABLE src ADD COLUMN region VARCHAR;\n\
             INSERT INTO src VALUES (2, TIMESTAMP '2026-01-02 00:00:00', 'eu');",
        )
        .expect("source drift");
        let target = TableRef {
            catalog: "memory".into(),
            schema: "main".into(),
            table: "tgt".into(),
        };
        let added = vec![ColumnInfo {
            name: "region".into(),
            data_type: "VARCHAR".into(),
            nullable: true,
        }];
        for stmt in drift::generate_add_column_sql(&target, &added, &d).unwrap() {
            conn.execute_sql(&stmt).expect("add column");
        }

        let watermark = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let row_two = |conn: &DuckDbConnector| {
            let r = conn
                .execute_sql("SELECT region, _loaded_by FROM tgt WHERE id = 2")
                .expect("query");
            assert_eq!(r.rows.len(), 1);
            (
                r.rows[0][0].as_str().map(str::to_string),
                r.rows[0][1].as_str().map(str::to_string),
            )
        };

        // The positional form other dialects emit: `region` lands in `_loaded_by`.
        let select = sql_gen::generate_select_sql(&ir, &d, Some(&watermark)).unwrap();
        conn.execute_sql(&format!("INSERT INTO memory.main.tgt\n{select}"))
            .expect("positional insert");
        assert_eq!(row_two(&conn), (None, Some("eu".to_string())));
        conn.execute_sql("DELETE FROM tgt WHERE id = 2")
            .expect("reset");

        // The named form keeps each value in its own column.
        let columns = vec![
            "id".to_string(),
            "ts".to_string(),
            "region".to_string(),
            "_loaded_by".to_string(),
        ];
        let sql = sql_gen::generate_insert_sql(&ir, &d, Some(&watermark), Some(&columns)).unwrap();
        assert!(
            sql.contains("(\"id\", \"ts\", \"region\", \"_loaded_by\")"),
            "{sql}"
        );
        conn.execute_sql(&sql).expect("named insert");
        assert_eq!(row_two(&conn), (Some("eu".to_string()), None));
    }
}
