//! Data checks drafted from the same profile as a drafted contract.
//!
//! `rocky ai-contract` profiles a table once and asks the LLM for a contract.
//! The checks here come from that contract and that profile by fixed rules,
//! with no second LLM call, so the two drafts cannot disagree: a check is
//! drafted only for a claim the contract makes and the profile bears out.
//!
//! The checks are `[[tests]]` blocks for the model's sidecar. `rocky run`
//! runs those by default and an error-severity failure blocks the models
//! downstream, so a rule drafts `error` only for a claim the contract or the
//! model's own strategy states, and `warning` for one the data only suggests.

use rocky_core::models::StrategyConfig;
use rocky_core::tests::{
    TestDecl, TestSeverity, TestType, generate_test_sql_with_dialect, test_type_kind,
};
use rocky_core::traits::SqlDialect;
use serde::{Deserialize, Serialize};

use crate::client::AiError;
use crate::contract::{ColumnProfile, DraftedContract, TableProfile};

/// How many profiled rows each distinct value must stand for, on average,
/// before the observed values are taken as a column's domain.
const MIN_ROWS_PER_VALUE: u64 = 10;

/// Fivetran's row hash for a table with no primary key. It is unique by
/// construction, so its uniqueness says nothing about the table's key.
const FIVETRAN_ROW_HASH: &str = "_fivetran_id";

/// The checks drafted beside a contract.
#[derive(Debug, Clone, Default)]
pub struct DraftedChecks {
    /// The drafted checks, in profile column order.
    pub tests: Vec<TestDecl>,
    /// The checks as `[[tests]]` blocks. Empty when there are none.
    pub toml: String,
    /// What a reviewer should know: a missing key, a check left out and why.
    pub notes: Vec<String>,
}

/// A sidecar's `[[tests]]` array, alone.
#[derive(Serialize, Deserialize)]
struct TestsOnly {
    #[serde(default)]
    tests: Vec<TestDecl>,
}

/// Draft the checks that go with `drafted`.
///
/// `strategy` and `existing` are the model's own: the strategy states a key
/// that Rocky already merges on, and a check of the same type on the same
/// column is not drafted twice. Every check's SQL is generated for `dialect`,
/// so a check that could not run is left out with a note.
///
/// | Check | Drafted when | Severity |
/// |---|---|---|
/// | `not_null` | no NULLs, and the contract says `nullable = false`, or the column is the model's key | error |
/// | `not_null` | no NULLs, and the contract only lists the column as `required` / `protected`, or its `nullable = false` was withheld as unproven | warning |
/// | `unique` | every row distinct, and the column is the model's key | error |
/// | `unique` | every row distinct, and the contract lists the column as `required` / `protected` | warning |
/// | `accepted_values` | the profile holds the full value list of a text column that repeats its values | warning |
///
/// A `not_null` check beside `nullable = true` is the pairing `E012` advises:
/// `nullable = true` says the SQL does not prove the column non-null, and the
/// check looks at the rows.
///
/// # Errors
///
/// [`AiError::Api`] when the checks do not serialize to TOML.
pub fn draft_checks(
    profile: &TableProfile,
    drafted: &DraftedContract,
    strategy: &StrategyConfig,
    existing: &[TestDecl],
    dialect: &dyn SqlDialect,
) -> Result<DraftedChecks, AiError> {
    let mut out = DraftedChecks::default();
    if profile.columns.iter().all(|c| c.rows == 0) {
        out.notes
            .push("the profiled table has no rows, so no check was drafted".to_string());
        return Ok(out);
    }

    let declared_key = declared_key(strategy);
    // A snapshot table holds one row per version of a key, so a key that is
    // unique in it today stops being unique at the first change.
    let keeps_versions = matches!(strategy, StrategyConfig::Snapshot { .. });
    let mut has_unique_key = false;

    for column in &profile.columns {
        let claim = Claim::of(column, drafted, declared_key);
        for (test_type, severity) in column_checks(column, &claim, keeps_versions) {
            has_unique_key |= test_type == TestType::Unique;
            let test = TestDecl {
                test_type,
                column: Some(column.name.clone()),
                severity,
                filter: None,
            };
            let kind = test_type_kind(&test.test_type);
            if existing.iter().any(|e| covers(e, &test)) {
                out.notes.push(format!(
                    "column '{}' already has a `{kind}` test, so none was drafted",
                    column.name
                ));
                continue;
            }
            if let Some(reason) = unusable(&test, dialect) {
                out.notes.push(format!(
                    "no `{kind}` check was drafted for column '{}': {reason}",
                    column.name
                ));
                continue;
            }
            out.tests.push(test);
        }
    }

    has_unique_key |= existing.iter().any(|t| {
        matches!(
            t.test_type,
            TestType::Unique | TestType::Composite { .. } | TestType::UniqueExpr { .. }
        )
    });
    if !has_unique_key && !keeps_versions {
        out.notes.push(
            "no unique key found: no column the contract lists as a key holds a distinct, \
             non-NULL value in every profiled row. If several columns form the key, add a \
             `composite` test by hand"
                .to_string(),
        );
    }
    if !out.tests.is_empty() {
        out.toml = toml::to_string_pretty(&TestsOnly {
            tests: out.tests.clone(),
        })
        .map_err(|e| AiError::Api {
            message: format!("check serialization failed: {e}"),
        })?;
    }
    Ok(out)
}

/// Append drafted checks to the text of a model's sidecar.
///
/// Returns the merged text only when it holds the sidecar's own tests
/// followed by exactly the drafted ones, read the way the model loader reads
/// a sidecar (`${VAR}` first, then TOML).
///
/// # Errors
///
/// A message naming why the blocks cannot be appended, for example a sidecar
/// that writes its tests as an inline `tests = [...]` array.
pub fn append_checks(sidecar: &str, checks: &DraftedChecks) -> Result<String, String> {
    let read = |text: &str| -> Result<Vec<TestDecl>, String> {
        let text = rocky_core::config::substitute_env_vars(text).map_err(|e| e.to_string())?;
        toml::from_str::<TestsOnly>(&text)
            .map(|t| t.tests)
            .map_err(|e| e.to_string())
    };
    let before = read(sidecar)?;
    let merged = format!("{}\n\n{}", sidecar.trim_end(), checks.toml);
    let after = read(&merged).map_err(|e| {
        format!(
            "the sidecar does not take appended `[[tests]]` blocks (a `tests = [...]` array \
             must be rewritten as `[[tests]]` blocks first): {e}"
        )
    })?;
    let appended = after.get(before.len()..).unwrap_or_default();
    let same = appended.len() == checks.tests.len()
        && appended.iter().zip(&checks.tests).all(|(a, b)| {
            a.test_type == b.test_type
                && a.column == b.column
                && a.severity == b.severity
                && a.filter == b.filter
        });
    if same {
        Ok(merged)
    } else {
        Err("the appended `[[tests]]` blocks do not read back as drafted".to_string())
    }
}

/// What the contract and the model say about one column.
struct Claim {
    /// The model's own single-column key.
    is_declared_key: bool,
    /// The contract lists the column as `required` or `protected`.
    is_listed: bool,
    /// The contract says `nullable = false`.
    says_non_null: bool,
    /// The draft said `nullable = false`, and the claim was withheld because
    /// Rocky cannot prove it. Only the profiled rows support it.
    was_withheld: bool,
    /// The contract has a `[[columns]]` entry for the column.
    is_described: bool,
}

impl Claim {
    fn of(column: &ColumnProfile, drafted: &DraftedContract, declared_key: Option<&str>) -> Self {
        let contract = &drafted.contract;
        let entry = contract.columns.iter().find(|c| c.name == column.name);
        Self {
            is_declared_key: declared_key.is_some_and(|k| k.eq_ignore_ascii_case(&column.name)),
            is_listed: contract.rules.required.contains(&column.name)
                || contract.rules.protected.contains(&column.name),
            says_non_null: entry.is_some_and(|c| c.nullable == Some(false)),
            was_withheld: drafted.withheld_non_null.contains(&column.name),
            is_described: entry.is_some(),
        }
    }
}

/// The checks one column's claim and profile support.
fn column_checks(
    column: &ColumnProfile,
    claim: &Claim,
    keeps_versions: bool,
) -> Vec<(TestType, TestSeverity)> {
    let mut checks = Vec::new();
    let is_key = claim.is_declared_key || claim.is_listed;
    let no_nulls = column.rows > 0 && column.nulls == 0;

    if no_nulls && (is_key || claim.says_non_null || claim.was_withheld) {
        let severity = if claim.is_declared_key || claim.says_non_null {
            TestSeverity::Error
        } else {
            TestSeverity::Warning
        };
        checks.push((TestType::NotNull, severity));
    }

    if no_nulls
        && is_key
        && !keeps_versions
        && column.distinct == column.rows
        && !column.name.eq_ignore_ascii_case(FIVETRAN_ROW_HASH)
    {
        // The contract lists foreign keys as well as the primary key, and a
        // foreign key can be unique in the rows seen so far.
        let severity = if claim.is_declared_key {
            TestSeverity::Error
        } else {
            TestSeverity::Warning
        };
        checks.push((TestType::Unique, severity));
    }

    // `observed_values` is empty unless the caller opted into reading values,
    // and holds the whole domain only when it is as long as `distinct`.
    let domain_is_complete = !column.observed_values.is_empty()
        && column.observed_values.len() as u64 == column.distinct;
    if claim.is_described
        && !is_key
        && column.type_name == "String"
        && domain_is_complete
        && column.rows >= column.distinct.saturating_mul(MIN_ROWS_PER_VALUE)
    {
        checks.push((
            TestType::AcceptedValues {
                values: column.observed_values.clone(),
            },
            TestSeverity::Warning,
        ));
    }
    checks
}

/// The one column the model's strategy uses as its key, if it has one.
///
/// Rocky merges on this column, so it holds one row per value by the model's
/// own statement. A key of several columns names no single unique column.
fn declared_key(strategy: &StrategyConfig) -> Option<&str> {
    match strategy {
        StrategyConfig::Incremental { unique_key, .. }
        | StrategyConfig::Merge { unique_key, .. } => match unique_key.as_slice() {
            [one] => Some(one),
            _ => None,
        },
        // A snapshot's key identifies a row of its query, not of its table.
        StrategyConfig::Snapshot { .. }
        | StrategyConfig::FullRefresh
        | StrategyConfig::TimeInterval { .. }
        | StrategyConfig::Ephemeral
        | StrategyConfig::DeleteInsert { .. }
        | StrategyConfig::Microbatch { .. }
        | StrategyConfig::View
        | StrategyConfig::MaterializedView
        | StrategyConfig::DynamicTable { .. }
        | StrategyConfig::ContentAddressed { .. } => None,
    }
}

/// Whether `existing` already checks what `drafted` would. A test with a
/// `filter` looks at fewer rows, so it does not.
fn covers(existing: &TestDecl, drafted: &TestDecl) -> bool {
    existing.filter.is_none()
        && test_type_kind(&existing.test_type) == test_type_kind(&drafted.test_type)
        && match (&existing.column, &drafted.column) {
            (Some(a), Some(b)) => a.eq_ignore_ascii_case(b),
            _ => false,
        }
}

/// Why `test` could not be loaded from a sidecar and run, if it could not.
fn unusable(test: &TestDecl, dialect: &dyn SqlDialect) -> Option<String> {
    // A sidecar's `${VAR}` is replaced before the TOML is read.
    if let TestType::AcceptedValues { values } = &test.test_type
        && values.iter().any(|v| v.contains("${"))
    {
        return Some("a value holds `${`, which a sidecar reads as a variable".to_string());
    }
    generate_test_sql_with_dialect(test, "target", dialect)
        .err()
        .map(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rocky_compiler::contracts::CompilerContract;
    use rocky_duckdb::dialect::DuckDbSqlDialect;

    fn col(name: &str, rows: u64, nulls: u64, distinct: u64) -> ColumnProfile {
        ColumnProfile {
            name: name.to_string(),
            type_name: "String".to_string(),
            rows,
            nulls,
            null_rate: 0.0,
            distinct,
            observed_values: vec![],
            min: None,
            max: None,
        }
    }

    fn with_values(mut column: ColumnProfile, values: &[&str]) -> ColumnProfile {
        column.observed_values = values.iter().map(|v| (*v).to_string()).collect();
        column
    }

    /// A draft whose contract is `toml`, with `withheld` non-null claims.
    fn drafted(toml: &str, withheld: &[&str]) -> DraftedContract {
        let contract: CompilerContract = toml::from_str(toml).unwrap();
        DraftedContract {
            contract,
            toml: toml.to_string(),
            attempts: 1,
            unverified_types: vec![],
            unmatched_columns: vec![],
            unproven_non_null: vec![],
            withheld_non_null: withheld.iter().map(|w| (*w).to_string()).collect(),
        }
    }

    fn run(
        columns: Vec<ColumnProfile>,
        contract: &DraftedContract,
        strategy: &StrategyConfig,
        existing: &[TestDecl],
    ) -> DraftedChecks {
        let profile = TableProfile {
            model: "orders".to_string(),
            columns,
        };
        draft_checks(
            &profile,
            contract,
            strategy,
            existing,
            &DuckDbSqlDialect::default(),
        )
        .unwrap()
    }

    /// `kind:column:severity` per drafted check.
    fn summary(checks: &DraftedChecks) -> Vec<String> {
        checks
            .tests
            .iter()
            .map(|t| {
                format!(
                    "{}:{}:{}",
                    test_type_kind(&t.test_type),
                    t.column.as_deref().unwrap(),
                    match t.severity {
                        TestSeverity::Error => "error",
                        TestSeverity::Warning => "warning",
                    }
                )
            })
            .collect()
    }

    fn merge_on(keys: &[&str]) -> StrategyConfig {
        StrategyConfig::Merge {
            unique_key: keys.iter().map(|k| (*k).to_string()).collect(),
            update_columns: None,
        }
    }

    const KEYS: &str = "[[columns]]\nname = \"order_id\"\nnullable = true\n\n\
                        [[columns]]\nname = \"customer_id\"\nnullable = true\n\n\
                        [[columns]]\nname = \"status\"\nnullable = true\n\n\
                        [rules]\nrequired = [\"order_id\", \"customer_id\"]\n\
                        protected = [\"order_id\"]\n";

    /// The contract lists foreign keys too, so a listed column that is unique
    /// so far, even the only one, never gets a check that blocks a run.
    #[test]
    fn a_listed_unique_column_gets_warnings_only() {
        let checks = run(
            vec![
                col("customer_id", 500, 0, 500),
                col("order_id", 500, 3, 497),
            ],
            &drafted(KEYS, &[]),
            &StrategyConfig::FullRefresh,
            &[],
        );
        assert_eq!(
            summary(&checks),
            ["not_null:customer_id:warning", "unique:customer_id:warning"]
        );
    }

    #[test]
    fn the_models_own_key_gets_errors() {
        let checks = run(
            vec![col("order_id", 500, 0, 500)],
            &drafted(KEYS, &[]),
            &merge_on(&["ORDER_ID"]),
            &[],
        );
        assert_eq!(
            summary(&checks),
            ["not_null:order_id:error", "unique:order_id:error"]
        );
        // One column of a composite key is not unique by the model's word.
        let checks = run(
            vec![col("order_id", 500, 0, 500)],
            &drafted(KEYS, &[]),
            &merge_on(&["order_id", "line"]),
            &[],
        );
        assert_eq!(
            summary(&checks),
            ["not_null:order_id:warning", "unique:order_id:warning"]
        );
    }

    #[test]
    fn a_stated_non_null_claim_gets_an_error_and_a_withheld_one_a_warning() {
        let contract = "[[columns]]\nname = \"a\"\nnullable = false\n\n[[columns]]\nname = \"b\"\n\n\
                        [[columns]]\nname = \"c\"\nnullable = true\n";
        let columns = || vec![col("a", 9, 0, 3), col("b", 9, 0, 3), col("c", 9, 0, 3)];
        let checks = run(
            columns(),
            &drafted(contract, &["b"]),
            &StrategyConfig::FullRefresh,
            &[],
        );
        // `c` had no NULLs either, but nothing claims it should stay so.
        assert_eq!(summary(&checks), ["not_null:a:error", "not_null:b:warning"]);
    }

    /// A check the profiled rows already fail is never drafted.
    #[test]
    fn a_column_with_nulls_gets_no_not_null_or_unique() {
        let checks = run(
            vec![col("order_id", 500, 1, 499)],
            &drafted(KEYS, &["order_id"]),
            &merge_on(&["order_id"]),
            &[],
        );
        assert!(checks.tests.is_empty() && checks.toml.is_empty());
        assert!(
            checks
                .notes
                .iter()
                .any(|n| n.contains("no unique key found"))
        );
    }

    #[test]
    fn an_empty_table_drafts_nothing_and_says_so() {
        let checks = run(
            vec![col("order_id", 0, 0, 0)],
            &drafted(KEYS, &[]),
            &merge_on(&["order_id"]),
            &[],
        );
        assert!(checks.tests.is_empty());
        assert!(checks.notes[0].contains("no rows"), "{:?}", checks.notes);
    }

    #[test]
    fn accepted_values_needs_a_complete_repeating_domain() {
        let draft = |column: ColumnProfile| {
            summary(&run(
                vec![column],
                &drafted(KEYS, &[]),
                &StrategyConfig::FullRefresh,
                &[],
            ))
        };
        let values = ["paid", "it's"];
        assert_eq!(
            draft(with_values(col("status", 20, 4, 2), &values)),
            ["accepted_values:status:warning"]
        );
        // No value was read (the default), so there is no domain to draft.
        assert!(draft(col("status", 20, 4, 2)).is_empty());
        // A value list shorter than the distinct count.
        assert!(draft(with_values(col("status", 900, 0, 3), &values)).is_empty());
        // Too few rows per value.
        assert!(draft(with_values(col("status", 19, 0, 2), &values)).is_empty());
        // Not text.
        let mut number = with_values(col("status", 20, 0, 2), &["1", "2"]);
        number.type_name = "Int64".to_string();
        assert!(draft(number).is_empty());
        // A column the contract does not describe.
        assert!(draft(with_values(col("other", 20, 0, 2), &values)).is_empty());
        // A key.
        let key = draft(with_values(col("customer_id", 20, 0, 2), &values));
        assert_eq!(key, ["not_null:customer_id:warning"]);
    }

    /// The loader replaces `${VAR}` in a sidecar, so such a value would not
    /// survive the round trip.
    #[test]
    fn a_value_that_reads_as_a_variable_is_left_out() {
        let checks = run(
            vec![with_values(col("status", 20, 0, 1), &["${HOME}"])],
            &drafted(KEYS, &[]),
            &StrategyConfig::FullRefresh,
            &[],
        );
        assert!(checks.tests.is_empty());
        assert!(checks.notes[0].contains("variable"), "{:?}", checks.notes);
    }

    #[test]
    fn a_snapshot_or_a_row_hash_gets_no_unique_check() {
        let snapshot: StrategyConfig =
            toml::from_str("type = \"snapshot\"\nunique_key = \"order_id\"\n").unwrap();
        let checks = run(
            vec![col("order_id", 500, 0, 500)],
            &drafted(KEYS, &[]),
            &snapshot,
            &[],
        );
        assert_eq!(summary(&checks), ["not_null:order_id:warning"]);
        assert!(checks.notes.is_empty(), "{:?}", checks.notes);

        let checks = run(
            vec![col("_fivetran_id", 500, 0, 500)],
            &drafted("[rules]\nrequired = [\"_fivetran_id\"]\n", &[]),
            &StrategyConfig::FullRefresh,
            &[],
        );
        assert_eq!(summary(&checks), ["not_null:_fivetran_id:warning"]);
        assert!(checks.notes[0].contains("no unique key found"));
    }

    #[test]
    fn an_existing_check_is_not_drafted_again_unless_it_is_filtered() {
        let mut existing = TestDecl {
            test_type: TestType::NotNull,
            column: Some("ORDER_ID".to_string()),
            severity: TestSeverity::Warning,
            filter: None,
        };
        let draft = |existing: &TestDecl| {
            summary(&run(
                vec![col("order_id", 500, 0, 500)],
                &drafted(KEYS, &[]),
                &merge_on(&["order_id"]),
                std::slice::from_ref(existing),
            ))
        };
        assert_eq!(draft(&existing), ["unique:order_id:error"]);
        existing.filter = Some("order_id > 5".to_string());
        assert_eq!(
            draft(&existing),
            ["not_null:order_id:error", "unique:order_id:error"]
        );
    }

    #[test]
    fn appended_checks_read_back_after_the_sidecars_own() {
        let checks = run(
            vec![
                col("order_id", 500, 0, 500),
                with_values(col("status", 500, 0, 3), &["a\"b", "it's", "x\\y"]),
            ],
            &drafted(KEYS, &[]),
            &merge_on(&["order_id"]),
            &[],
        );
        assert_eq!(checks.tests.len(), 3);
        let sidecar = "# mine\nname = \"orders\"\n\n[target]\nschema = \"s\"\n\n\
                       [[tests]]\ntype = \"row_count_range\"\nmin = 1\n";
        let merged = append_checks(sidecar, &checks).unwrap();
        assert!(merged.starts_with(sidecar.trim_end()), "{merged}");
        let read: TestsOnly = toml::from_str(&merged).unwrap();
        assert_eq!(read.tests.len(), 4);

        let err = append_checks("tests = []\n", &checks).unwrap_err();
        assert!(err.contains("[[tests]]"), "{err}");
    }
}
