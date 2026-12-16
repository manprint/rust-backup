//! PostgreSQL cluster model — the module-specific `BackupPlan.payload` (plan
//! Phase 2.2). Produced by [`crate::introspect`] (read-only) and consumed by
//! [`crate::ddl`] (DDL reconstruction) and the streaming/restore paths.
//!
//! Design: lean on PostgreSQL's own DDL-emitting helpers at introspection time
//! (`pg_get_constraintdef`, `pg_get_indexdef`, `pg_get_viewdef`,
//! `pg_get_functiondef`, `format_type`, `pg_get_expr`) so the stored definitions
//! are authoritative and version-stable, instead of hand-reconstructing them.
//! Category fields are kept as short strings (matching the catalog's single-char
//! codes where applicable) for serde stability and readable DDL.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// The catalog rendering this build produces and verifies against: every
/// definition is read under `search_path = pg_catalog, pg_temp`, so each name
/// outside `pg_catalog` comes out schema-qualified. The destination renders its
/// read-back the same way, so a plan rendered otherwise — by a source that
/// predates the pin, or postdates this build — could never verify; preflight
/// refuses it before anything is dropped or copied.
///
/// `2`: table rows stream in heap order (no `ORDER BY`) and the read-back is
/// held against an order-independent row commitment (`rowset.rs`). A release
/// at `1` sorts its read-back and compares bytes, so the two can never verify
/// each other's runs; the bump makes that a preflight refusal instead of a
/// read-back mismatch after the whole transfer.
pub const CATALOG_RENDERING: u32 = 2;

/// Top-level payload describing a PostgreSQL cluster slice for 1:1 restore.
///
/// Roles/memberships/tablespaces are cluster-global; `databases` carries one
/// fully-introspected tree per target database.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PgPlanPayload {
    /// Raw `server_version` (e.g. `"16.3"`).
    pub server_version: String,
    /// Parsed major (e.g. `16`).
    pub server_major: u32,
    /// Cluster roles (login + group), ordered for safe creation.
    pub roles: Vec<PgRole>,
    /// Role memberships (`member` is a member of `role`).
    pub memberships: Vec<PgMembership>,
    /// Non-default tablespaces (excludes `pg_default`/`pg_global`).
    pub tablespaces: Vec<PgTablespace>,
    /// Target databases with their full schema trees.
    pub databases: Vec<PgDatabase>,
    /// How the definitions were rendered (`CATALOG_RENDERING`); `0` in a
    /// plan from a source that predates the field.
    #[serde(default)]
    pub catalog_rendering: u32,
}

/// A cluster role. Passwords are NOT captured: reading `pg_authid.rolpassword`
/// needs superuser, which conflicts with the read-only-source invariant — so
/// restored roles are created without a password (documented limitation).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PgRole {
    pub name: String,
    pub superuser: bool,
    pub createdb: bool,
    pub createrole: bool,
    pub inherit: bool,
    pub login: bool,
    pub replication: bool,
    pub bypassrls: bool,
    /// `-1` means no connection limit.
    pub connlimit: i32,
    /// `VALID UNTIL` (timestamptz rendered as text), if set.
    pub valid_until: Option<String>,
    /// Role-level config (`ALTER ROLE … SET k=v`), e.g. `"search_path=app"`.
    pub config: Vec<String>,
    pub comment: Option<String>,
}

/// `member` is a member of group role `role`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgMembership {
    pub role: String,
    pub member: String,
    pub admin_option: bool,
    /// PostgreSQL 16+: whether the member inherits the role's privileges
    /// (`GRANT … WITH INHERIT`). `None` from an older source, whose grants have
    /// no such option — inheritance followed the member's own `INHERIT`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inherit_option: Option<bool>,
    /// PostgreSQL 16+: whether the member may `SET ROLE` to the role
    /// (`GRANT … WITH SET`). `None` from an older source, where it always could.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub set_option: Option<bool>,
}

/// A non-default tablespace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgTablespace {
    pub name: String,
    pub owner: String,
    pub location: String,
}

/// Locale implementation backing a database's default collation.
///
/// PostgreSQL 10–14 only support `libc` at database scope. PostgreSQL 15 adds
/// ICU and PostgreSQL 17 adds the built-in provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PgLocaleProvider {
    Libc,
    Icu,
    Builtin,
}

/// A database plus its full object tree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PgDatabase {
    pub name: String,
    pub owner: String,
    pub encoding: String,
    pub collate: String,
    pub ctype: String,
    /// Database locale provider. Missing only in plans produced before this
    /// field was introduced; those plans are interpreted as `libc`.
    #[serde(default)]
    pub locale_provider: Option<PgLocaleProvider>,
    /// ICU locale (PostgreSQL 15–16) or provider locale (PostgreSQL 17+).
    #[serde(default)]
    pub provider_locale: Option<String>,
    /// Additional ICU collation rules (PostgreSQL 16+).
    #[serde(default)]
    pub icu_rules: Option<String>,
    /// `None` when the database is on `pg_default`.
    pub tablespace: Option<String>,
    pub connlimit: i32,
    pub allow_connections: bool,
    pub is_template: bool,
    pub comment: Option<String>,
    /// Database-level config (`ALTER DATABASE … SET …`).
    pub config: Vec<String>,
    /// Per-role config inside this database (`ALTER ROLE r IN DATABASE d SET
    /// …`), keyed by role. Missing in plans produced before this field existed.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub role_config: BTreeMap<String, Vec<String>>,
    /// Raw `datacl` aclitem strings. A database's default ACL grants `CONNECT`
    /// and `TEMPORARY` to `PUBLIC`, so an empty list here means "the template
    /// default" and a non-empty one is restored by revoking those defaults
    /// first. Missing in plans produced before this field existed.
    #[serde(default)]
    pub acl: Vec<String>,
    pub extensions: Vec<PgExtension>,
    /// Relations an extension registered with `pg_extension_config_dump`. Their
    /// matching rows are user data even though the relation belongs to the
    /// extension (PostGIS `spatial_ref_sys` is the common case), so they are
    /// streamed and restored while the rest of the extension's tables are not.
    #[serde(default)]
    pub extension_configs: Vec<PgExtensionConfig>,
    pub schemas: Vec<PgSchema>,
}

/// An installed extension (restored via `CREATE EXTENSION`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgExtension {
    pub name: String,
    pub version: String,
    pub schema: String,
    /// The functions the extension owns, with the attributes `ALTER FUNCTION`
    /// can change after `CREATE EXTENSION` ran. `CREATE EXTENSION` recreates
    /// them at their packaged defaults, so a source that ran e.g. `ALTER
    /// FUNCTION unaccent(text) IMMUTABLE` — and then indexed an expression
    /// over it — is only restorable when the destination re-applies the
    /// difference. `None` in a plan written before this field existed: nothing
    /// is reconciled and nothing is compared.
    #[serde(default)]
    pub functions: Option<Vec<PgExtensionFunction>>,
}

/// A plain function owned by an extension, reduced to what can drift from the
/// packaged definition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PgExtensionFunction {
    pub schema: String,
    pub name: String,
    /// `pg_get_function_identity_arguments`.
    pub signature: String,
    /// `pg_proc.provolatile`: `i`, `s` or `v`.
    pub volatility: String,
    pub strict: bool,
    pub security_definer: bool,
    pub leakproof: bool,
    /// `pg_proc.proparallel`: `s`, `r` or `u`.
    pub parallel: String,
    /// `pg_proc.procost` as text.
    pub cost: String,
    /// `pg_proc.prorows` as text (`0` unless set-returning).
    pub rows: String,
    /// `pg_proc.proconfig` (`name=value`).
    pub config: Vec<String>,
    /// Truncated BLAKE3 of `pg_proc.prosrc`. A body cannot be re-applied from
    /// the plan, so a difference is refused rather than papered over.
    pub body: String,
}

impl PgExtensionFunction {
    /// `"schema"."name"(identity arguments)`, as `ALTER FUNCTION` takes it.
    pub fn qualified(&self) -> String {
        format!(
            "\"{}\".\"{}\"({})",
            self.schema.replace('"', "\"\""),
            self.name.replace('"', "\"\""),
            self.signature
        )
    }

    /// Whether `other` is the same function (not the same attributes).
    pub fn same_identity(&self, other: &Self) -> bool {
        self.schema == other.schema && self.name == other.name && self.signature == other.signature
    }
}

/// A relation registered through `pg_extension_config_dump`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PgExtensionConfig {
    pub extension: String,
    pub schema: String,
    pub table: String,
    /// The condition registered with the table, verbatim and including its
    /// leading `WHERE` (`pg_extension.extcondition`). `None` means the whole
    /// relation is configuration data.
    pub condition: Option<String>,
    /// `relpages * 8192`, for the plan's byte estimate only.
    #[serde(default)]
    pub estimated_bytes: i64,
    /// Exact `count(*)` of the rows the condition selects, taken on the source
    /// during `analyze`. The destination must write exactly this many.
    #[serde(default)]
    pub expected_rows: Option<i64>,
}

/// A schema (namespace) and its contained objects.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PgSchema {
    pub name: String,
    pub owner: String,
    pub comment: Option<String>,
    /// Raw `aclitem` strings (`grantee=privs/grantor`); rendered to GRANTs in DDL.
    pub acl: Vec<String>,
    pub tables: Vec<PgTable>,
    pub sequences: Vec<PgSequence>,
    pub views: Vec<PgView>,
    pub functions: Vec<PgFunction>,
}

/// A table (ordinary or partitioned).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PgTable {
    pub schema: String,
    pub name: String,
    pub owner: String,
    /// `relpersistence`: `"p"` permanent, `"u"` unlogged, `"t"` temp.
    pub persistence: String,
    /// `relkind`: `"r"` ordinary, `"p"` partitioned.
    pub kind: String,
    pub columns: Vec<PgColumn>,
    pub constraints: Vec<PgConstraint>,
    pub indexes: Vec<PgIndex>,
    /// Raw `aclitem` strings; rendered to GRANTs in DDL.
    pub acl: Vec<String>,
    pub comment: Option<String>,
    /// `reloptions` (e.g. `fillfactor=70`).
    pub reloptions: Vec<String>,
    /// Non-default tablespace, if any.
    pub tablespace: Option<String>,
    /// `pg_get_partkeydef` for a partitioned parent.
    pub partition_key: Option<String>,
    /// Set when this table is itself a partition.
    pub partition_of: Option<PgPartitionOf>,
    /// Schema-qualified parents of *classic* (`INHERITS`) inheritance, which is
    /// a different relationship from partitioning: an inheritance child keeps
    /// its own rows, and a plain `SELECT` on the parent expands into it. Empty
    /// for the overwhelmingly common non-inheriting table.
    #[serde(default)]
    pub inherits: Vec<String>,
    /// `reltuples` estimate (may be `-1`/stale; refined for progress).
    pub estimated_rows: i64,
    /// `pg_total_relation_size` estimate in bytes.
    pub estimated_bytes: i64,
    /// Exact `count(*)` in the scope this table's plan item streams (`FROM
    /// ONLY` for an inheritance parent), taken on the source during `analyze`.
    /// The destination compares it with the rows its `COPY` actually wrote:
    /// a restore that dropped rows is otherwise invisible to a byte-for-byte
    /// commitment that was computed over the rows that did arrive.
    #[serde(default)]
    pub expected_rows: Option<i64>,
}

/// Partition attachment info (parent + bound expression).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgPartitionOf {
    /// Schema-qualified parent table.
    pub parent: String,
    /// `pg_get_expr(relpartbound)` — the `FOR VALUES …`/`DEFAULT` clause.
    pub bound: String,
}

/// A table column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgColumn {
    pub name: String,
    pub ordinal: i32,
    /// `format_type(atttypid, atttypmod)` — fully-qualified type with modifiers.
    pub type_name: String,
    pub not_null: bool,
    /// `pg_get_expr(adbin)` default expression, if any.
    pub default: Option<String>,
    /// Identity: `"a"` (ALWAYS) / `"d"` (BY DEFAULT), else `None`.
    pub identity: Option<String>,
    /// Generation expression for a STORED generated column, if any.
    pub generated: Option<String>,
    /// Non-default collation name, if any.
    pub collation: Option<String>,
    /// `attislocal`: defined on this table rather than only inherited from a
    /// parent. An inheritance child's `CREATE TABLE` must list *only* its local
    /// columns — re-listing an inherited one merges it but marks it local, which
    /// is a different catalog state from the source's.
    #[serde(default = "yes")]
    pub local: bool,
    pub comment: Option<String>,
}

/// `serde` default for [`PgColumn::local`]: a plan produced before the field
/// existed can only have come from tables whose columns were all local.
fn yes() -> bool {
    true
}

impl Default for PgColumn {
    fn default() -> Self {
        Self {
            name: String::new(),
            ordinal: 0,
            type_name: String::new(),
            not_null: false,
            default: None,
            identity: None,
            generated: None,
            collation: None,
            local: true,
            comment: None,
        }
    }
}

/// A table constraint (`pg_get_constraintdef`-rendered).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgConstraint {
    pub name: String,
    /// `contype`: `"p"` PK, `"u"` unique, `"f"` FK, `"c"` check, `"x"` exclusion.
    pub kind: String,
    /// `pg_get_constraintdef(oid)` — the full constraint clause.
    pub definition: String,
    /// FK target table (`schema.name`) for restore ordering, when `kind == "f"`.
    pub references: Option<String>,
    /// `obj_description(oid, 'pg_constraint')`.
    #[serde(default)]
    pub comment: Option<String>,
    /// `convalidated`. A `NOT VALID` constraint is enforced for new rows only:
    /// the existing rows that violate it are legal state on the source, and a
    /// destination that validated the constraint would have had to reject them.
    /// Defaults to `true` so a plan written before the field deserializes as
    /// the overwhelmingly common case.
    #[serde(default = "default_true")]
    pub validated: bool,
    /// `condeferrable` — the constraint can be deferred to commit time.
    #[serde(default)]
    pub deferrable: bool,
    /// `condeferred` — it is deferred by default (`INITIALLY DEFERRED`).
    #[serde(default)]
    pub initially_deferred: bool,
}

/// An index (`pg_get_indexdef`-rendered).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgIndex {
    pub name: String,
    /// `pg_get_indexdef(indexrelid)`.
    pub definition: String,
    pub is_primary: bool,
    pub is_unique: bool,
    /// Backs a constraint — created by the constraint, so DDL skips a separate
    /// `CREATE INDEX`.
    pub is_constraint: bool,
    /// Schema-qualified parent index this one is a partition of. A partitioned
    /// table's index is rendered by `pg_get_indexdef` as `ON ONLY parent`, so it
    /// stays *invalid* until every child index is attached to it.
    #[serde(default)]
    pub attach_to: Option<String>,
    pub comment: Option<String>,
}

/// A sequence. `last_value`/`is_called` are best-effort (NULL without privilege).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PgSequence {
    pub schema: String,
    pub name: String,
    pub owner: String,
    /// `int2`/`int4`/`int8`.
    pub data_type: String,
    pub start: i64,
    pub increment: i64,
    pub min_value: i64,
    pub max_value: i64,
    pub cache: i64,
    pub cycle: bool,
    /// Current value, if readable.
    pub last_value: Option<i64>,
    pub is_called: bool,
    /// `OWNED BY schema.table.column`, if owned.
    pub owned_by: Option<String>,
    pub acl: Vec<String>,
    pub comment: Option<String>,
}

/// A view or materialized view (`pg_get_viewdef`-rendered).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgView {
    pub schema: String,
    pub name: String,
    pub owner: String,
    /// `pg_get_viewdef(oid, true)` — the SELECT body.
    pub definition: String,
    pub materialized: bool,
    /// `reloptions`: `check_option=cascaded` and `security_barrier=true` on an
    /// ordinary view, storage parameters such as `fillfactor=70` on a
    /// materialized one. They are restored state — a view that silently lost
    /// `WITH CHECK OPTION` accepts writes the source rejected.
    #[serde(default)]
    pub options: Vec<String>,
    /// `pg_class.relispopulated`. A materialized view created `WITH NO DATA`
    /// and never refreshed must stay unpopulated: refreshing it on the
    /// destination would invent rows the source does not have.
    #[serde(default = "default_true")]
    pub populated: bool,
    /// Indexes on a materialized view (an ordinary view cannot carry any). A
    /// unique index here is real restored state, and `REFRESH … CONCURRENTLY`
    /// requires one.
    #[serde(default)]
    pub indexes: Vec<PgIndex>,
    /// Exact `count(*)` of a populated materialized view on the source. Its
    /// rows are produced by `REFRESH` on the destination, not streamed, so this
    /// is the only number that can prove the refresh reproduced them.
    /// `None` for an ordinary view and for an unpopulated materialized one.
    #[serde(default)]
    pub expected_rows: Option<i64>,
    /// Schema-qualified views/materialized views this one reads. Restore order
    /// follows these edges: catalog name order does not (`app.active` selecting
    /// from `app.zombies` sorts first and would fail to resolve).
    #[serde(default)]
    pub depends_on: Vec<String>,
    pub acl: Vec<String>,
    pub comment: Option<String>,
}

/// serde default for fields that are `true` unless a plan says otherwise; an
/// older plan without the field describes a populated view.
fn default_true() -> bool {
    true
}

/// A function/procedure (`pg_get_functiondef`-rendered).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgFunction {
    pub schema: String,
    pub name: String,
    /// `pg_get_function_identity_arguments` — the argument signature.
    pub signature: String,
    /// `pg_get_functiondef(oid)` — the full `CREATE [OR REPLACE] FUNCTION …`.
    pub definition: String,
    pub owner: String,
    pub acl: Vec<String>,
    pub comment: Option<String>,
}

/// A fully-populated fixture exercising every field/variant. Shared by the model
/// serde tests and the `introspect`/`ddl` unit tests so they all build on the same
/// reference cluster.
#[cfg(test)]
pub(crate) fn test_fixture() -> PgPlanPayload {
    PgPlanPayload {
            server_version: "16.3".to_string(),
            server_major: 16,
            roles: vec![
                PgRole {
                    name: "app_owner".to_string(),
                    superuser: false,
                    createdb: false,
                    createrole: false,
                    inherit: true,
                    login: true,
                    replication: false,
                    bypassrls: false,
                    connlimit: -1,
                    valid_until: Some("2030-01-01 00:00:00+00".to_string()),
                    config: vec!["search_path=app, public".to_string()],
                    comment: Some("application owner".to_string()),
                },
                PgRole {
                    name: "readers".to_string(),
                    inherit: true,
                    connlimit: -1,
                    ..Default::default()
                },
            ],
            memberships: vec![PgMembership {
                role: "readers".to_string(),
                member: "app_owner".to_string(),
                admin_option: false,
                inherit_option: None,
                set_option: None,
            }],
            tablespaces: vec![PgTablespace {
                name: "fast".to_string(),
                owner: "app_owner".to_string(),
                location: "/mnt/fast".to_string(),
            }],
            databases: vec![PgDatabase {
                name: "appdb".to_string(),
                owner: "app_owner".to_string(),
                encoding: "UTF8".to_string(),
                collate: "en_US.utf8".to_string(),
                ctype: "en_US.utf8".to_string(),
                locale_provider: Some(PgLocaleProvider::Libc),
                provider_locale: None,
                icu_rules: None,
                tablespace: None,
                connlimit: -1,
                allow_connections: true,
                is_template: false,
                comment: Some("the app db".to_string()),
                config: vec!["statement_timeout=0".to_string()],
                role_config: Default::default(),
                acl: vec![],
                extensions: vec![PgExtension {
                    name: "pgcrypto".to_string(),
                    version: "1.3".to_string(),
                    schema: "public".to_string(),
                    functions: None,
                }],
                extension_configs: vec![],
                schemas: vec![PgSchema {
                    name: "app".to_string(),
                    owner: "app_owner".to_string(),
                    comment: None,
                    acl: vec!["app_owner=UC/app_owner".to_string()],
                    tables: vec![PgTable {
                        expected_rows: None,
                        schema: "app".to_string(),
                        name: "accounts".to_string(),
                        owner: "app_owner".to_string(),
                        persistence: "p".to_string(),
                        kind: "r".to_string(),
                        columns: vec![
                            PgColumn {
                                name: "id".to_string(),
                                ordinal: 1,
                                type_name: "bigint".to_string(),
                                not_null: true,
                                default: None,
                                identity: Some("a".to_string()),
                                generated: None,
                                collation: None,
                                local: true,
                                comment: Some("pk".to_string()),
                            },
                            PgColumn {
                                name: "email".to_string(),
                                ordinal: 2,
                                type_name: "text".to_string(),
                                not_null: true,
                                default: None,
                                identity: None,
                                generated: None,
                                collation: Some("C".to_string()),
                                local: true,
                                comment: None,
                            },
                        ],
                        constraints: vec![PgConstraint {
                            validated: true,
                            deferrable: false,
                            initially_deferred: false,
                            name: "accounts_pkey".to_string(),
                            kind: "p".to_string(),
                            definition: "PRIMARY KEY (id)".to_string(),
                            references: None,
                            comment: None,
                        }],
                        indexes: vec![PgIndex {
                            name: "accounts_email_idx".to_string(),
                            definition:
                                "CREATE UNIQUE INDEX accounts_email_idx ON app.accounts USING btree (email)"
                                    .to_string(),
                            is_primary: false,
                            is_unique: true,
                            is_constraint: false,
                            attach_to: None,
                            comment: None,
                        }],
                        acl: vec!["app_owner=arwdDxt/app_owner".to_string()],
                        comment: Some("accounts".to_string()),
                        reloptions: vec!["fillfactor=80".to_string()],
                        tablespace: None,
                        partition_key: None,
                        partition_of: None,
                        inherits: vec![],
                        estimated_rows: 1000,
                        estimated_bytes: 81920,
                    }],
                    sequences: vec![PgSequence {
                        schema: "app".to_string(),
                        name: "accounts_id_seq".to_string(),
                        owner: "app_owner".to_string(),
                        data_type: "int8".to_string(),
                        start: 1,
                        increment: 1,
                        min_value: 1,
                        max_value: i64::MAX,
                        cache: 1,
                        cycle: false,
                        last_value: Some(1001),
                        is_called: true,
                        owned_by: Some("app.accounts.id".to_string()),
                        acl: vec![],
                        comment: None,
                    }],
                    views: vec![PgView {
                        schema: "app".to_string(),
                        name: "active_accounts".to_string(),
                        owner: "app_owner".to_string(),
                        definition: "SELECT id, email FROM app.accounts;".to_string(),
                        materialized: false,
                        expected_rows: None,
                        options: Vec::new(),
                        populated: true,
                        indexes: vec![],
                        depends_on: vec![],
                        acl: vec![],
                        comment: None,
                    }],
                    functions: vec![PgFunction {
                        schema: "app".to_string(),
                        name: "touch".to_string(),
                        signature: "".to_string(),
                        definition:
                            "CREATE OR REPLACE FUNCTION app.touch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;"
                                .to_string(),
                        owner: "app_owner".to_string(),
                        acl: vec![],
                        comment: None,
                    }],
                }],
            }],
            catalog_rendering: CATALOG_RENDERING,
        }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A plan from a source that predates the rendering marker reads as
    /// rendering `0`, which no destination of this build verifies against.
    #[test]
    fn a_plan_without_the_rendering_marker_reads_as_rendering_zero() {
        let mut json = serde_json::to_value(super::test_fixture()).expect("serialize");
        json.as_object_mut()
            .expect("object")
            .remove("catalog_rendering");
        let old: PgPlanPayload = serde_json::from_value(json).expect("deserialize");
        assert_eq!(old.catalog_rendering, 0);
        assert_ne!(old.catalog_rendering, CATALOG_RENDERING);
    }

    #[test]
    fn payload_serde_roundtrip() {
        let payload = super::test_fixture();
        let json = serde_json::to_value(&payload).expect("serialize");
        let back: PgPlanPayload = serde_json::from_value(json).expect("deserialize");
        assert_eq!(payload, back, "payload must survive a serde roundtrip");
    }

    #[test]
    fn payload_roundtrips_through_string() {
        let payload = super::test_fixture();
        let s = serde_json::to_string(&payload).expect("to_string");
        let back: PgPlanPayload = serde_json::from_str(&s).expect("from_str");
        assert_eq!(payload, back);
    }

    #[test]
    fn legacy_payload_without_locale_provider_defaults_to_libc_compatibility() {
        let payload = super::test_fixture();
        let mut json = serde_json::to_value(&payload).expect("serialize");
        let db = json["databases"][0]
            .as_object_mut()
            .expect("database object");
        db.remove("locale_provider");
        db.remove("provider_locale");
        db.remove("icu_rules");

        let back: PgPlanPayload = serde_json::from_value(json).expect("legacy deserialize");
        assert_eq!(back.databases[0].locale_provider, None);
        assert_eq!(back.databases[0].provider_locale, None);
        assert_eq!(back.databases[0].icu_rules, None);
    }

    /// A plan written before constraint state was captured says nothing about
    /// validity or deferrability. It must deserialize as the common case — a
    /// validated, non-deferrable constraint — not as a `NOT VALID` one.
    #[test]
    fn constraint_model_deserializes_without_new_fields() {
        let json = serde_json::json!({
            "name": "accounts_pkey",
            "kind": "p",
            "definition": "PRIMARY KEY (id)",
            "references": null
        });
        let back: PgConstraint = serde_json::from_value(json).expect("legacy constraint");
        assert!(back.validated, "an absent convalidated means validated");
        assert!(!back.deferrable);
        assert!(!back.initially_deferred);
        assert_eq!(back.comment, None);
    }

    /// A materialized view's row count travels in the payload, and a plan
    /// written before it existed must still deserialize — as "not counted",
    /// never as zero rows.
    #[test]
    fn matview_expected_rows_roundtrips_in_payload() {
        let mut payload = super::test_fixture();
        let view = payload.databases[0].schemas[0]
            .views
            .first_mut()
            .expect("the fixture has a view");
        view.materialized = true;
        view.expected_rows = Some(42);

        let json = serde_json::to_value(&payload).expect("serialize");
        let back: PgPlanPayload = serde_json::from_value(json.clone()).expect("deserialize");
        assert_eq!(back, payload);

        let mut legacy = json;
        for view in legacy["databases"][0]["schemas"][0]["views"]
            .as_array_mut()
            .expect("views array")
        {
            view.as_object_mut()
                .expect("view object")
                .remove("expected_rows");
        }
        let back: PgPlanPayload = serde_json::from_value(legacy).expect("legacy deserialize");
        assert!(
            back.databases[0].schemas[0]
                .views
                .iter()
                .all(|v| v.expected_rows.is_none()),
            "an absent count is not zero rows"
        );
    }

    /// A plan written before extension configuration tables were captured has no
    /// `extension_configs` key: it must still deserialize, as an empty list.
    #[test]
    fn payload_without_extension_configs_deserializes() {
        let mut payload = super::test_fixture();
        payload.databases[0].extension_configs = vec![PgExtensionConfig {
            expected_rows: None,
            extension: "rbtest".to_string(),
            schema: "public".to_string(),
            table: "rbtest_cfg".to_string(),
            condition: Some("WHERE k >= 1000".to_string()),
            estimated_bytes: 8192,
        }];
        let json = serde_json::to_value(&payload).expect("serialize");
        let back: PgPlanPayload = serde_json::from_value(json.clone()).expect("deserialize");
        assert_eq!(back, payload, "the new field roundtrips");

        let mut legacy = json;
        legacy["databases"][0]
            .as_object_mut()
            .expect("database object")
            .remove("extension_configs");
        let back: PgPlanPayload = serde_json::from_value(legacy).expect("legacy deserialize");
        assert!(back.databases[0].extension_configs.is_empty());
    }
}
