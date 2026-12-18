//! Columns a copy leaves behind: `omit_columns` on the source,
//! `accept_omitted_columns` on the destination.
//!
//! A test environment rarely needs every byte of production. One column of
//! documents can be most of a cluster while the application only needs the
//! rest of its table. A column named here is read by the source as `NULL`:
//! its values never leave the source host, and the destination restores the
//! column, empty.
//!
//! Such a copy is not 1:1, so it is never certified as one.
//! - The plan declares it. The table's item becomes a [`PARTIAL_TABLE`] and
//!   names each column it leaves out, with what stays behind. An older
//!   destination refuses that kind at preflight (`unknown postgres item
//!   kind`), before anything is written, rather than certifying the copy as
//!   whole.
//! - The destination consents. Without `accept_omitted_columns` its preflight
//!   fails, so `--yes` alone never accepts a copy without them.
//! - The verification proves it. The read-back reads the restored column as
//!   it is stored, not the `NULL` the source sent ([`crate::source`]), and
//!   [`verify_left_null`] counts that no restored row holds a value in it.
//!   Each column is a `deviation:` of the `RESTORE VERIFIED` line.
//!
//! The source's immutability audit is unchanged: it reads every column of the
//! table, the omitted ones included.
//!
//! Only a column nothing else is built from can be omitted. It must be
//! nullable, not generated, not part of a partitioned table, and no index,
//! constraint, materialized view or other column may depend on it. Otherwise
//! the restore would fail, or rebuild something from `NULL`s that differs
//! from the source's. Analysis refuses any other column, naming what depends
//! on it.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde::{Deserialize, Serialize};
use tokio_postgres::types::ToSql;

use rb_core::error::{BackupError, Phase, Result};
use rb_core::plan::{human_bytes, BackupPlan, Preflight};

use crate::connect::SourcePool;
use crate::ddl::{quote_ident, quote_qualified};
use crate::model::{PgPlanPayload, PgTable};
use crate::source::ItemMeta;

/// The item kind of a table that is copied without some of its columns.
pub(crate) const PARTIAL_TABLE: &str = "partial_table";

/// A column the source sends as `NULL`, as the plan records it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct OmittedColumn {
    pub(crate) name: String,
    /// Values (non-`NULL` rows) the column held when the source analyzed it.
    pub(crate) values: u64,
    /// Their stored size, compressed as on disk (`pg_column_size`).
    pub(crate) bytes: u64,
}

/// One `omit_columns` entry: `[database.]schema.table.column`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ColumnSpec {
    /// As written, for the log.
    raw: String,
    /// `None`: every database of the plan.
    database: Option<String>,
    schema: String,
    table: String,
    column: String,
}

/// Parse every `omit_columns` entry, refusing a malformed one before anything
/// connects.
pub(crate) fn parse_specs(raw: &[String]) -> Result<Vec<ColumnSpec>> {
    raw.iter().map(|spec| parse_spec(spec)).collect()
}

/// `[database.]schema.table.column`, each part an identifier as SQL reads it:
/// unquoted it is folded to lower case, `"double-quoted"` it is taken as is
/// (a `""` inside stands for one `"`), which is how a name with a dot or an
/// upper-case letter is written.
fn parse_spec(raw: &str) -> Result<ColumnSpec> {
    let malformed = |why: &str| {
        BackupError::Config(format!(
            "omit_columns entry '{raw}' {why}: expected [database.]schema.table.column"
        ))
    };
    let parts = split_identifiers(raw.trim()).ok_or_else(|| malformed("is malformed"))?;
    let mut parts = parts.into_iter();
    let (database, schema, table, column) = match parts.len() {
        3 => (None, parts.next(), parts.next(), parts.next()),
        4 => (parts.next(), parts.next(), parts.next(), parts.next()),
        _ => return Err(malformed("does not have 3 or 4 parts")),
    };
    match (schema, table, column) {
        (Some(schema), Some(table), Some(column)) => Ok(ColumnSpec {
            raw: raw.trim().to_string(),
            database,
            schema,
            table,
            column,
        }),
        _ => Err(malformed("is malformed")),
    }
}

/// Split a dotted name into its identifiers, or `None` when a part is empty
/// or a quote is not closed.
fn split_identifiers(raw: &str) -> Option<Vec<String>> {
    let mut parts = Vec::new();
    let mut chars = raw.chars().peekable();
    loop {
        let mut part = String::new();
        if chars.peek() == Some(&'"') {
            chars.next();
            loop {
                match chars.next()? {
                    '"' if chars.peek() == Some(&'"') => {
                        chars.next();
                        part.push('"');
                    }
                    '"' => break,
                    c => part.push(c),
                }
            }
            if part.is_empty() {
                return None;
            }
        } else {
            while let Some(&c) = chars.peek() {
                if c == '.' {
                    break;
                }
                if c == '"' {
                    return None;
                }
                part.push(c.to_ascii_lowercase());
                chars.next();
            }
            if part.is_empty() {
                return None;
            }
        }
        parts.push(part);
        match chars.next() {
            None => return Some(parts),
            Some('.') => continue,
            Some(_) => return None,
        }
    }
}

/// A table of the plan, by database, schema and name.
type TableKey = (String, String, String);

/// Turn the tables `specs` name into partial tables of `plan`: each omitted
/// column is checked against the catalog and measured on the source, and the
/// table's item records it. An entry that names no column of the plan omits
/// nothing and is logged.
pub(crate) async fn apply(
    pool: &SourcePool,
    payload: &PgPlanPayload,
    plan: &mut BackupPlan,
    specs: &[ColumnSpec],
) -> Result<()> {
    if specs.is_empty() {
        return Ok(());
    }
    let chosen = resolve(payload, specs)?;
    if chosen.is_empty() {
        return Ok(());
    }

    // The items the chosen tables stream with.
    let mut items: HashMap<TableKey, usize> = HashMap::new();
    for (index, item) in plan.items.iter().enumerate() {
        if item.kind != "table" {
            continue;
        }
        if let Ok(meta) = serde_json::from_value::<ItemMeta>(item.meta.clone()) {
            items.insert((meta.database, meta.schema, meta.table), index);
        }
    }

    let mut saved = 0u64;
    let mut omitted_count = 0usize;
    for (key, columns) in &chosen {
        let (database, schema, table) = key;
        let index = *items.get(key).ok_or_else(|| {
            BackupError::phase(
                Phase::Analyze,
                format!("omit_columns: {database}.{schema}.{table} has no data item in the plan"),
            )
        })?;
        let only = plan.items[index]
            .meta
            .get("only")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);
        let conn = pool.get(Some(database)).await?;
        for column in columns {
            let row = conn
                .client
                .query_opt(
                    DEPENDENTS_SQL,
                    &[schema as &(dyn ToSql + Sync), table, column],
                )
                .await
                .map_err(|e| analyze_err(key, column, "read what depends on", e))?;
            let dependents: Vec<String> = match row {
                Some(row) => row
                    .try_get::<_, Option<Vec<String>>>(0)
                    .map_err(|e| {
                        analyze_err(
                            key,
                            column,
                            "read what depends on",
                            BackupError::Other(e.into()),
                        )
                    })?
                    .unwrap_or_default(),
                None => {
                    return Err(BackupError::phase(
                        Phase::Analyze,
                        format!(
                            "omit_columns: column {database}.{schema}.{table}.{column} is no \
                             longer in the catalog"
                        ),
                    ))
                }
            };
            if !dependents.is_empty() {
                return Err(BackupError::phase(
                    Phase::Analyze,
                    format!(
                        "omit_columns: column {database}.{schema}.{table}.{column} cannot be \
                         omitted: {} depend(s) on it, and the destination would rebuild them from \
                         NULLs. Only a column nothing else is built from can be omitted",
                        dependents.join(", ")
                    ),
                ));
            }
        }
        let sql = measure_sql(schema, table, only, columns);
        let row = conn
            .client
            .query_one(&sql, &[])
            .await
            .map_err(|e| analyze_err(key, &columns.join(", "), "measure", e))?;
        let mut omitted = Vec::with_capacity(columns.len());
        for (at, column) in columns.iter().enumerate() {
            let values: i64 = row
                .try_get(2 * at)
                .map_err(|e| analyze_err(key, column, "measure", BackupError::Other(e.into())))?;
            let bytes: Option<i64> = row
                .try_get(2 * at + 1)
                .map_err(|e| analyze_err(key, column, "measure", BackupError::Other(e.into())))?;
            omitted.push(OmittedColumn {
                name: column.clone(),
                values: values.max(0) as u64,
                bytes: bytes.unwrap_or(0).max(0) as u64,
            });
        }
        drop(conn);

        let item = &mut plan.items[index];
        for column in &omitted {
            tracing::warn!(
                column = %format!("{database}.{schema}.{table}.{}", column.name),
                values = column.values,
                bytes = column.bytes,
                "omitting column {database}.{schema}.{table}.{}: {} value(s), {}, stay on the \
                 source; the destination restores the column as NULL",
                column.name,
                column.values,
                human_bytes(column.bytes),
            );
        }
        let bytes: u64 = omitted.iter().map(|column| column.bytes).sum();
        saved = saved.saturating_add(bytes);
        omitted_count += omitted.len();
        item.kind = PARTIAL_TABLE.to_string();
        item.estimated_bytes = item.estimated_bytes.saturating_sub(bytes);
        if let Some(meta) = item.meta.as_object_mut() {
            meta.insert("kind".into(), PARTIAL_TABLE.into());
            meta.insert(
                "omitted".into(),
                serde_json::to_value(&omitted).unwrap_or_default(),
            );
        }
    }
    plan.estimated_bytes = plan.estimated_bytes.saturating_sub(saved);
    plan.source_summary.push_str(&format!(
        ", {omitted_count} column(s) omitted ({} left on the source)",
        human_bytes(saved)
    ));
    Ok(())
}

fn analyze_err(key: &TableKey, column: &str, what: &str, e: BackupError) -> BackupError {
    BackupError::phase_src(
        Phase::Analyze,
        format!(
            "omit_columns: {what} column {}.{}.{}.{column}",
            key.0, key.1, key.2
        ),
        e,
    )
}

/// The columns `specs` name, by table, in each table's column order. Refuses
/// a column that cannot be omitted for what the plan's catalog alone says.
fn resolve(
    payload: &PgPlanPayload,
    specs: &[ColumnSpec],
) -> Result<BTreeMap<TableKey, Vec<String>>> {
    let mut chosen: BTreeMap<TableKey, HashSet<String>> = BTreeMap::new();
    let mut tables: HashMap<TableKey, &PgTable> = HashMap::new();
    for spec in specs {
        let mut matched = false;
        for db in &payload.databases {
            if spec.database.as_ref().is_some_and(|name| *name != db.name) {
                continue;
            }
            let found = db
                .schemas
                .iter()
                .flat_map(|schema| schema.tables.iter())
                .find(|table| table.schema == spec.schema && table.name == spec.table);
            let Some(table) = found else {
                continue;
            };
            let Some(column) = table.columns.iter().find(|c| c.name == spec.column) else {
                continue;
            };
            matched = true;
            let name = format!(
                "{}.{}.{}.{}",
                db.name, table.schema, table.name, column.name
            );
            let refuse = |why: &str| {
                BackupError::phase(
                    Phase::Analyze,
                    format!("omit_columns: column {name} cannot be omitted: {why}"),
                )
            };
            if let Some(parent) = &table.partition_of {
                return Err(refuse(&format!(
                    "its table is a partition of {}, and a partitioned table's columns cannot be \
                     omitted",
                    parent.parent
                )));
            }
            if table.kind == "p" {
                return Err(refuse(
                    "its table is partitioned, and a partitioned table's columns cannot be omitted",
                ));
            }
            if column.generated.is_some() {
                return Err(refuse(
                    "it is a generated column, which the destination computes and is never copied",
                ));
            }
            if column.not_null {
                return Err(refuse(
                    "it is NOT NULL, so the destination could not store NULL in its place",
                ));
            }
            let key = (db.name.clone(), table.schema.clone(), table.name.clone());
            tables.insert(key.clone(), table);
            chosen.entry(key).or_default().insert(column.name.clone());
        }
        if !matched {
            tracing::warn!(
                spec = %spec.raw,
                "omit_columns entry {} names no column of the databases in this plan; nothing is \
                 omitted for it",
                spec.raw
            );
        }
    }
    Ok(chosen
        .into_iter()
        .map(|(key, names)| {
            let ordered = tables
                .get(&key)
                .map(|table| {
                    table
                        .columns
                        .iter()
                        .filter(|c| names.contains(&c.name))
                        .map(|c| c.name.clone())
                        .collect()
                })
                .unwrap_or_default();
            (key, ordered)
        })
        .collect())
}

/// What depends on one column, as `pg_describe_object` names it: indexes,
/// constraints, rules, other columns' generation expressions, sequences. Two
/// dependents are harmless and left out: the column's own default, never used
/// since the source sends `NULL` explicitly, and a plain view, which holds no
/// data and on the destination reads the restored `NULL`s. `NULL` when
/// nothing else depends on the column; no row when the column is gone.
const DEPENDENTS_SQL: &str = "SELECT (SELECT pg_catalog.array_agg(\
       pg_catalog.pg_describe_object(d.classid, d.objid, d.objsubid)) \
     FROM pg_catalog.pg_depend d \
     WHERE d.refclassid = 'pg_catalog.pg_class'::pg_catalog.regclass \
       AND d.refobjid = c.oid AND d.refobjsubid = a.attnum \
       AND NOT (d.classid = 'pg_catalog.pg_attrdef'::pg_catalog.regclass AND EXISTS (\
           SELECT 1 FROM pg_catalog.pg_attrdef ad \
           WHERE ad.oid = d.objid AND ad.adrelid = c.oid AND ad.adnum = a.attnum)) \
       AND NOT (d.classid = 'pg_catalog.pg_rewrite'::pg_catalog.regclass AND EXISTS (\
           SELECT 1 FROM pg_catalog.pg_rewrite r \
           JOIN pg_catalog.pg_class v ON v.oid = r.ev_class \
           WHERE r.oid = d.objid AND v.relkind = 'v'))) \
   FROM pg_catalog.pg_class c \
   JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
   JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid \
   WHERE n.nspname = $1 AND c.relname = $2 AND a.attname = $3 \
     AND a.attnum > 0 AND NOT a.attisdropped";

/// One scan of the table: per omitted column, its values and their stored
/// size. `pg_column_size` reads the size from the value's header, so an
/// out-of-line value is not fetched from TOAST; an aggregate without
/// `GROUP BY` sorts nothing and writes no temporary file.
fn measure_sql(schema: &str, table: &str, only: bool, columns: &[String]) -> String {
    let measures = columns
        .iter()
        .map(|column| {
            let column = quote_ident(column);
            format!(
                "pg_catalog.count({column}), pg_catalog.sum(pg_catalog.pg_column_size({column}))"
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let only = if only { "ONLY " } else { "" };
    format!(
        "SELECT {measures} FROM {only}{}",
        quote_qualified(schema, table)
    )
}

/// A table of a plan that is copied without some of its columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PartialTable {
    database: String,
    schema: String,
    table: String,
    only: bool,
    omitted: Vec<OmittedColumn>,
}

impl PartialTable {
    fn column_name(&self, column: &OmittedColumn) -> String {
        format!(
            "{}.{}.{}.{}",
            self.database, self.schema, self.table, column.name
        )
    }
}

/// The partial tables of `plan`. A partial table that omits nothing, or a
/// column it does not have, is a malformed plan and refused.
pub(crate) fn partial_tables(plan: &BackupPlan) -> Result<Vec<PartialTable>> {
    let mut tables = Vec::new();
    for item in &plan.items {
        if item.kind != PARTIAL_TABLE {
            continue;
        }
        let meta: ItemMeta = serde_json::from_value(item.meta.clone()).map_err(|e| {
            BackupError::PlanRejected(format!("bad item meta '{}': {e}", item.name))
        })?;
        let malformed = |why: &str| {
            BackupError::PlanRejected(format!(
                "partial table item '{}' is malformed: {why}",
                item.name
            ))
        };
        if meta.kind != PARTIAL_TABLE {
            return Err(malformed("its meta is not a partial table's"));
        }
        if meta.omitted.is_empty() {
            return Err(malformed("it omits no column"));
        }
        if let Some(column) = meta
            .omitted
            .iter()
            .find(|column| !meta.columns.contains(&column.name))
        {
            return Err(malformed(&format!(
                "it omits {}, which it does not copy",
                column.name
            )));
        }
        tables.push(PartialTable {
            database: meta.database,
            schema: meta.schema,
            table: meta.table,
            only: meta.only,
            omitted: meta.omitted,
        });
    }
    Ok(tables)
}

/// `name (N value(s), size)` for every omitted column.
fn describe(tables: &[PartialTable]) -> (usize, String) {
    let described: Vec<String> = tables
        .iter()
        .flat_map(|table| {
            table.omitted.iter().map(move |column| {
                format!(
                    "{} ({} value(s), {})",
                    table.column_name(column),
                    column.values,
                    human_bytes(column.bytes)
                )
            })
        })
        .collect();
    (described.len(), described.join(", "))
}

fn refusal(tables: &[PartialTable]) -> String {
    let (count, list) = describe(tables);
    format!(
        "the plan leaves {count} column(s) out: {list}. Their values never left the source and \
         would be restored as NULL; rerun the destination with --accept-omitted-columns to \
         accept a copy without them"
    )
}

/// The destination's preflight: a plan that omits columns passes only when
/// the destination accepted it. Nothing is added to a plan that omits none.
pub(crate) fn preflight(pf: Preflight, tables: &[PartialTable], accepted: bool) -> Preflight {
    if tables.is_empty() {
        return pf;
    }
    let detail = if accepted {
        let (count, list) = describe(tables);
        format!(
            "{count} column(s) the source left out are restored as NULL and reported as \
             deviations: {list}"
        )
    } else {
        refusal(tables)
    };
    pf.check("omitted_columns", accepted, detail)
}

/// The same consent, at the start of the restore.
pub(crate) fn require_consent(tables: &[PartialTable], accepted: bool) -> Result<()> {
    if tables.is_empty() || accepted {
        Ok(())
    } else {
        Err(BackupError::PlanRejected(refusal(tables)))
    }
}

/// One `deviation:` per omitted column.
pub(crate) fn deviations(tables: &[PartialTable]) -> Vec<String> {
    tables
        .iter()
        .flat_map(|table| {
            table.omitted.iter().map(move |column| {
                format!(
                    "column {} omitted by the source (omit_columns): restored as NULL, {} \
                     value(s), {}, not copied",
                    table.column_name(column),
                    column.values,
                    human_bytes(column.bytes)
                )
            })
        })
        .collect()
}

/// Rows of a restored partial table that hold a value in an omitted column.
fn non_null_sql(table: &PartialTable) -> String {
    let held = table
        .omitted
        .iter()
        .map(|column| format!("{} IS NOT NULL", quote_ident(&column.name)))
        .collect::<Vec<_>>()
        .join(" OR ");
    let only = if table.only { "ONLY " } else { "" };
    format!(
        "SELECT pg_catalog.count(*) FROM {only}{} WHERE {held}",
        quote_qualified(&table.schema, &table.table)
    )
}

/// Prove on the destination that every omitted column was restored empty, so
/// that each `deviation:` states what was checked rather than what the source
/// claimed. `pool` is the read-back's read-only pool.
pub(crate) async fn verify_left_null(pool: &SourcePool, tables: &[PartialTable]) -> Result<()> {
    for table in tables {
        let name = format!("{}.{}.{}", table.database, table.schema, table.table);
        let failed = |e: BackupError| {
            BackupError::phase_src(
                Phase::Verify,
                format!("count the values left in the omitted columns of {name}"),
                e,
            )
        };
        let conn = pool.get(Some(&table.database)).await?;
        let row = conn
            .client
            .query_one(&non_null_sql(table), &[])
            .await
            .map_err(failed)?;
        let held: i64 = row
            .try_get(0)
            .map_err(|e| failed(BackupError::Other(e.into())))?;
        if held != 0 {
            let columns: Vec<&str> = table.omitted.iter().map(|c| c.name.as_str()).collect();
            return Err(BackupError::phase(
                Phase::Verify,
                format!(
                    "{held} restored row(s) of {name} hold a value in a column the plan declares \
                     omitted ({}): the source sent what its plan said it would not",
                    columns.join(", ")
                ),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connect::guard_read_only;
    use crate::model::{PgColumn, PgDatabase, PgSchema};

    fn spec(raw: &str) -> ColumnSpec {
        parse_spec(raw).expect(raw)
    }

    #[test]
    fn a_spec_names_three_or_four_identifiers_as_sql_reads_them() {
        let three = spec("public.muk_dms_file.content_binary");
        assert_eq!(three.database, None);
        assert_eq!(
            (
                three.schema.as_str(),
                three.table.as_str(),
                three.column.as_str()
            ),
            ("public", "muk_dms_file", "content_binary")
        );
        let four = spec(" rizzola.Public.MUK_dms_file.content_binary ");
        assert_eq!(four.database.as_deref(), Some("rizzola"));
        // Unquoted names fold to lower case, as in SQL.
        assert_eq!(four.schema, "public");
        assert_eq!(four.table, "muk_dms_file");
        assert_eq!(four.raw, "rizzola.Public.MUK_dms_file.content_binary");
        // Quoted names keep their case, their dots and their quotes.
        let quoted = spec(r#""My.Schema"."T""x".Col"#);
        assert_eq!(quoted.schema, "My.Schema");
        assert_eq!(quoted.table, "T\"x");
        assert_eq!(quoted.column, "col");

        for bad in [
            "",
            "table.column",
            "a.b.c.d.e",
            "a..c",
            "a.b.",
            ".a.b.c",
            r#""a.b.c"#,
            r#"a.""."c""#,
            r#"a.b"x".c"#,
            r#""a"x.b.c"#,
        ] {
            let error = parse_spec(bad).expect_err(bad).to_string();
            assert!(
                error.contains("[database.]schema.table.column"),
                "{bad}: {error}"
            );
        }
        assert_eq!(
            parse_specs(&["a.b.c".into(), "d.e.f.g".into()])
                .expect("both parse")
                .len(),
            2
        );
    }

    fn column(name: &str, not_null: bool, generated: Option<&str>) -> PgColumn {
        PgColumn {
            name: name.into(),
            type_name: "bytea".into(),
            not_null,
            generated: generated.map(str::to_string),
            ..PgColumn::default()
        }
    }

    fn table(name: &str, kind: &str, columns: Vec<PgColumn>) -> PgTable {
        PgTable {
            schema: "public".into(),
            name: name.into(),
            owner: "o".into(),
            persistence: "p".into(),
            kind: kind.into(),
            columns,
            constraints: vec![],
            indexes: vec![],
            acl: vec![],
            comment: None,
            reloptions: vec![],
            tablespace: None,
            partition_key: None,
            partition_of: None,
            inherits: vec![],
            estimated_rows: 0,
            estimated_bytes: 0,
            expected_rows: None,
        }
    }

    fn payload(databases: &[(&str, Vec<PgTable>)]) -> PgPlanPayload {
        PgPlanPayload {
            server_version: "17.0".into(),
            server_major: 17,
            roles: vec![],
            memberships: vec![],
            tablespaces: vec![],
            databases: databases
                .iter()
                .map(|(name, tables)| PgDatabase {
                    name: (*name).into(),
                    schemas: vec![PgSchema {
                        name: "public".into(),
                        owner: "o".into(),
                        comment: None,
                        acl: vec![],
                        tables: tables.clone(),
                        sequences: vec![],
                        views: vec![],
                        functions: vec![],
                    }],
                    ..PgDatabase::default()
                })
                .collect(),
            catalog_rendering: crate::model::CATALOG_RENDERING,
        }
    }

    fn files() -> PgTable {
        table(
            "files",
            "r",
            vec![
                column("id", true, None),
                column("thumb", false, None),
                column("content", false, None),
                column("size", false, Some("octet_length(content)")),
            ],
        )
    }

    #[test]
    fn specs_resolve_in_column_order_per_database_and_miss_quietly() {
        let payload = payload(&[("a", vec![files()]), ("b", vec![files()])]);
        // Unqualified: every database; repeated and out of order: once, in
        // the table's order; a typo: nothing.
        let chosen = resolve(
            &payload,
            &[
                spec("public.files.content"),
                spec("a.public.files.thumb"),
                spec("public.files.content"),
                spec("public.files.contnet"),
                spec("public.nofiles.content"),
                spec("c.public.files.content"),
            ],
        )
        .expect("resolves");
        let key = |db: &str| (db.to_string(), "public".to_string(), "files".to_string());
        assert_eq!(chosen.len(), 2);
        assert_eq!(chosen[&key("a")], ["thumb", "content"]);
        assert_eq!(chosen[&key("b")], ["content"]);
        assert!(resolve(&payload, &[spec("public.files.nope")])
            .expect("a miss is not an error")
            .is_empty());
    }

    #[test]
    fn a_column_the_restore_needs_is_refused_by_name() {
        let mut partitioned = files();
        partitioned.name = "parted".into();
        partitioned.kind = "p".into();
        let mut partition = files();
        partition.name = "part1".into();
        partition.partition_of = Some(crate::model::PgPartitionOf {
            parent: "public.parted".into(),
            bound: "DEFAULT".into(),
        });
        let payload = payload(&[("a", vec![files(), partitioned, partition])]);
        for (raw, why) in [
            ("public.files.id", "NOT NULL"),
            ("public.files.size", "generated"),
            ("public.parted.content", "partitioned"),
            ("public.part1.content", "partition of public.parted"),
        ] {
            let error = resolve(&payload, &[spec(raw)]).expect_err(raw).to_string();
            assert!(error.contains("cannot be omitted"), "{raw}: {error}");
            assert!(error.contains(why), "{raw}: {error}");
            assert!(error.contains(&format!("a.{}", raw)), "{raw}: {error}");
        }
    }

    #[test]
    fn every_statement_omission_sends_passes_the_read_only_guard() {
        let columns = ["content".to_string(), "delete".to_string()];
        let table = PartialTable {
            database: "d".into(),
            schema: "public".into(),
            table: "files".into(),
            only: true,
            omitted: columns
                .iter()
                .map(|name| OmittedColumn {
                    name: name.clone(),
                    values: 1,
                    bytes: 1,
                })
                .collect(),
        };
        for sql in [
            DEPENDENTS_SQL.to_string(),
            measure_sql("public", "files", false, &columns),
            measure_sql("public", "files", true, &columns[..1]),
            non_null_sql(&table),
        ] {
            assert!(guard_read_only(&sql).is_ok(), "refused: {sql}");
        }
        assert_eq!(
            measure_sql("public", "files", true, &columns[..1]),
            "SELECT pg_catalog.count(\"content\"), \
             pg_catalog.sum(pg_catalog.pg_column_size(\"content\")) FROM ONLY \"public\".\"files\""
        );
        assert_eq!(
            non_null_sql(&table),
            "SELECT pg_catalog.count(*) FROM ONLY \"public\".\"files\" \
             WHERE \"content\" IS NOT NULL OR \"delete\" IS NOT NULL"
        );
    }

    fn plan_with(kind: &str, meta: serde_json::Value) -> BackupPlan {
        let mut plan = crate::introspect::build_plan(
            &payload(&[("d", vec![files()])]),
            "2026-01-01T00:00:00Z".into(),
        );
        plan.items[0].kind = kind.into();
        plan.items[0].meta = meta;
        plan
    }

    fn partial_meta(omitted: serde_json::Value) -> serde_json::Value {
        serde_json::json!({
            "kind": PARTIAL_TABLE,
            "database": "d",
            "schema": "public",
            "table": "files",
            "columns": ["id", "thumb", "content"],
            "only": false,
            "expected_rows": 3,
            "omitted": omitted,
        })
    }

    #[test]
    fn the_destination_needs_consent_and_reports_each_column() {
        let plan = plan_with(
            PARTIAL_TABLE,
            partial_meta(serde_json::json!([
                { "name": "content", "values": 775550, "bytes": 7_008_000_000u64 }
            ])),
        );
        let tables = partial_tables(&plan).expect("well formed");
        assert_eq!(tables.len(), 1);

        let refused = preflight(Preflight::pass(), &tables, false);
        assert!(!refused.ok);
        let detail = &refused.checks[0].detail;
        assert!(
            detail.contains("d.public.files.content (775550 value(s), 6.53 GiB)"),
            "{detail}"
        );
        assert!(detail.contains("--accept-omitted-columns"), "{detail}");
        let error = require_consent(&tables, false).expect_err("no consent");
        assert!(matches!(error, BackupError::PlanRejected(_)), "{error}");

        let accepted = preflight(Preflight::pass(), &tables, true);
        assert!(accepted.ok);
        assert_eq!(accepted.checks[0].name, "omitted_columns");
        require_consent(&tables, true).expect("consent");

        assert_eq!(
            deviations(&tables),
            [
                "column d.public.files.content omitted by the source (omit_columns): restored as \
              NULL, 775550 value(s), 6.53 GiB, not copied"
            ]
        );

        // A plan that omits nothing is not touched, consent or not.
        let whole = crate::introspect::build_plan(
            &payload(&[("d", vec![files()])]),
            "2026-01-01T00:00:00Z".into(),
        );
        let none = partial_tables(&whole).expect("no partial table");
        assert!(none.is_empty());
        assert!(preflight(Preflight::pass(), &none, false).checks.is_empty());
        require_consent(&none, false).expect("nothing to consent to");
        assert!(deviations(&none).is_empty());
    }

    #[test]
    fn a_malformed_partial_table_is_refused() {
        for (meta, why) in [
            (partial_meta(serde_json::json!([])), "omits no column"),
            (
                partial_meta(serde_json::json!([{ "name": "size", "values": 1, "bytes": 1 }])),
                "which it does not copy",
            ),
            (
                serde_json::json!({
                    "kind": "table", "database": "d", "schema": "public", "table": "files",
                    "columns": ["content"],
                    "omitted": [{ "name": "content", "values": 1, "bytes": 1 }],
                }),
                "not a partial table's",
            ),
        ] {
            let error = partial_tables(&plan_with(PARTIAL_TABLE, meta))
                .expect_err(why)
                .to_string();
            assert!(error.contains(why), "{why}: {error}");
        }
    }
}
