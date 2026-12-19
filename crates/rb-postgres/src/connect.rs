//! PostgreSQL connection establishment (plan Phase 2.1).
//!
//! Read-only source / admin destination connections plus a server-version probe
//! that rejects unsupported majors (< [`MIN_PG_MAJOR`]). The protocol driver
//! returned by `tokio-postgres` is spawned so the [`Client`] is usable; it ends
//! when the client drops.
//!
//! TLS: `disable`/`allow`/`prefer` connect without SSL. The verifying modes
//! (`require`/`verify-ca`/`verify-full`) are implemented over rustls — see
//! [`postgres_tls`] for the root store, the optional private CA (`sslrootcert`)
//! and what each mode does and does not check.

use std::collections::HashMap;
use std::time::Duration;

use std::sync::atomic::{AtomicBool, Ordering};

use rb_core::error::{BackupError, Phase, Result};
use tokio::sync::{MappedMutexGuard, Mutex, MutexGuard};
use tokio_postgres::config::SslMode;
use tokio_postgres::tls::{MakeTlsConnect, TlsConnect};
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, Config, CopyOutStream, NoTls, Row, Socket};
use tokio_postgres_rustls::MakeRustlsConnect;
use tokio_rustls::rustls::{ClientConfig, RootCertStore};

use crate::PostgresParams;

/// The TLS crypto provider of every connection this crate makes: *ring*.
///
/// rustls 0.23.48 deprecated `ring::default_provider` because *ring* offers no
/// post-quantum key exchange; it is otherwise unchanged and still supported.
/// Moving to a provider with post-quantum key exchange (aws-lc-rs) adds a C
/// toolchain to every build, the musl cross builds included, and is a
/// separate decision; until then the provider is built here, in one place.
#[allow(deprecated)]
pub(crate) fn crypto_provider() -> tokio_rustls::rustls::crypto::CryptoProvider {
    tokio_rustls::rustls::crypto::ring::default_provider()
}

/// Minimum supported PostgreSQL major version (logical backup relies on v10+
/// catalog shape: `pg_sequence`, single-number majors, etc.).
pub const MIN_PG_MAJOR: u32 = 10;

/// A live PostgreSQL connection plus its probed server version.
///
/// Read-write: this is the destination/restore side. The source side uses
/// `ReadOnlyConnection` (crate-private), whose client cannot express a write
/// at all.
pub struct PgConnection {
    /// The query client (the protocol driver task runs in the background).
    pub client: Client,
    /// Raw `server_version` string as reported by the server (e.g. `"16.3"`).
    pub server_version: String,
    /// Parsed major version (e.g. `16`).
    pub server_major: u32,
}

impl PgConnection {
    /// Connect read-write (the destination/restore side).
    pub async fn connect(params: &PostgresParams, database: &str) -> Result<Self> {
        let (client, server_version, server_major) =
            connect_inner(params, database, Session::Restore).await?;
        Ok(Self {
            client,
            server_version,
            server_major,
        })
    }
}

/// A live SOURCE connection: the session is forced to
/// `default_transaction_read_only = on`, so any accidental write fails at the
/// server, and the handle is a [`ReadOnlyClient`], so the write never compiles
/// in the first place (I-IMMUT).
pub(crate) struct ReadOnlyConnection {
    /// The read-only query client.
    pub(crate) client: ReadOnlyClient,
    /// Raw `server_version` string as reported by the server.
    pub(crate) server_version: String,
    /// Parsed major version.
    pub(crate) server_major: u32,
    /// The server refuses every temporary file of this session
    /// (`temp_file_limit = 0`; see [`ReadOnlyClient::forbid_temp_files`]).
    pub(crate) temp_files_forbidden: bool,
}

impl ReadOnlyConnection {
    /// Connect read-only. Used for every SOURCE connection (introspection,
    /// streaming, fingerprinting) and for the destination's own read-back.
    pub(crate) async fn connect(params: &PostgresParams, database: &str) -> Result<Self> {
        Self::open(params, database, Session::Source).await
    }

    /// A read-only connection of `session`: [`Session::Source`] or
    /// [`Session::ReadBack`].
    pub(crate) async fn open(
        params: &PostgresParams,
        database: &str,
        session: Session,
    ) -> Result<Self> {
        let (client, server_version, server_major) =
            connect_inner(params, database, session).await?;
        let client = ReadOnlyClient::new(client);
        let temp_files_forbidden = client.forbid_temp_files(server_major).await;
        Ok(Self {
            client,
            server_version,
            server_major,
            temp_files_forbidden,
        })
    }
}

/// What a connection is for; decides its startup options.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Session {
    /// The restore: read-write, on the destination.
    Restore,
    /// A source session: read-only.
    Source,
    /// The destination reading its own restore back: read-only.
    ReadBack,
}

/// Connect to `database` using `params`, spawn the protocol driver, probe the
/// server version, and reject majors below [`MIN_PG_MAJOR`].
async fn connect_inner(
    params: &PostgresParams,
    database: &str,
    session: Session,
) -> Result<(Client, String, u32)> {
    let read_only = session != Session::Restore;
    require_supported_sslmode(&params.sslmode)?;

    let mut cfg = Config::new();
    cfg.host(&params.host)
        .port(params.port)
        .user(&params.user)
        .dbname(database)
        // Identifies us in pg_stat_activity for DBA visibility / audit.
        .application_name("rust-backup");
    if let Some(pw) = &params.password {
        cfg.password(pw);
    }
    // Pin every GUC that changes how a value is *rendered* as text. The
    // source fingerprint hashes each row's text and the destination
    // read-back compares catalogs and DDL rendered by the server, so the two
    // sides agree only if both sessions render identically. They did not: PG
    // 10 defaults `extra_float_digits` to 0 (which prints
    // 1.0000000000000002 and 1.0000000000000004 both as `1`) while PG 12+
    // defaults to 1, and a differing `TimeZone` renders a timestamp
    // differently — reporting a byte-perfect restore as corrupt.
    //
    // `standard_conforming_strings=on` belongs to the same family: it decides
    // whether a backslash inside '…' is an escape, so it changes how
    // `pg_get_viewdef` and friends render a literal and how the server reads
    // our own statements — which the read-only guard parses assuming `on`.
    // `pg_dump` opens every dump with the same setting.
    let mut options = String::from(
        "-c extra_float_digits=3 -c DateStyle=ISO,MDY -c IntervalStyle=postgres \
         -c TimeZone=UTC -c bytea_output=hex -c lc_monetary=C \
         -c standard_conforming_strings=on",
    );
    options.push_str(&session_guard_options(read_only));
    match session {
        Session::Restore => options.push_str(&destination_options(params)?),
        Session::ReadBack => options.push_str(READ_BACK_OPTIONS),
        Session::Source => {}
    }
    cfg.options(&options);
    // A half-open peer (a NAT that forgot the flow, a host that vanished)
    // is invisible to a connection that is waiting for a reply: without
    // keepalives a source blocked in `COPY` would wait forever instead of
    // failing. The retries multiply the interval, so the socket gives up
    // about 30 s after the last probe went unanswered.
    cfg.keepalives(true)
        .keepalives_idle(Duration::from_secs(30))
        .keepalives_interval(Duration::from_secs(10))
        .keepalives_retries(3);

    let client = connect_client(&mut cfg, params, database).await?;

    let (server_version, server_major) = probe_version(&client).await?;
    if server_major < MIN_PG_MAJOR {
        return Err(BackupError::phase(
            Phase::Connect,
            format!(
                "PostgreSQL major {server_major} (\"{server_version}\") is unsupported; \
                 minimum is {MIN_PG_MAJOR}"
            ),
        ));
    }
    // See `session_guard_options`: a startup option naming a setting the
    // server does not know is refused, so this one is set once connected. Not
    // on a source session, which sends nothing but reads.
    if session != Session::Source && server_major >= TRANSACTION_TIMEOUT_SINCE {
        client
            .query(DISABLE_TRANSACTION_TIMEOUT, &[])
            .await
            .map_err(|e| {
                BackupError::phase_src(Phase::Connect, "disable transaction_timeout", e)
            })?;
    }

    Ok((client, server_version, server_major))
}

/// Session guardrails appended to the rendered startup options.
///
/// Source sessions read: they must never wait on someone else's lock, so
/// `lock_timeout` bounds every read at 30 s, and an idle transaction of ours
/// must not pin a snapshot — both are failures we want reported, not hangs.
/// Statements themselves are not bounded: a `COPY` of a large table is
/// legitimately long. A destination session writes DDL and refreshes
/// materialized views, both of which legitimately take locks and time, so it
/// sets neither timeout.
///
/// A destination session also overrides, as startup options that outrank every
/// `ALTER DATABASE/ROLE … SET`, the settings a restore copies from the source
/// — the restore gives each database and role the source's settings, and the
/// restoring account may be one of those roles — and that would stop the
/// restore itself: `default_transaction_read_only=on` (every later write
/// refused), `lock_timeout` and `idle_in_transaction_session_timeout` (DDL and
/// `REFRESH` aborted halfway) and `role` (the restore running as another,
/// weaker role). They are set to the server's defaults: no timeout, read-write,
/// the login role. `transaction_timeout` (PostgreSQL 17+) is reset right after
/// connecting, as older servers refuse it as a startup option.
///
/// `idle_in_transaction_session_timeout=0` also overrides a server-wide value
/// for a hot backup, whose snapshot transaction sits idle by design while the
/// destination reviews the plan ([`SourcePool::snapshot`]).
///
/// A read-only session also pins the two settings that decide whether code of
/// the *source's users* runs inside it. Such code runs as the backup role, and
/// one `set_config('default_transaction_read_only', 'off', false)` in it turns
/// the session read-write for every later statement — reproduced on a live
/// server before these pins existed, by a role holding nothing but
/// `pg_read_all_data`:
///
/// * `search_path=pg_catalog,pg_temp`: every name our SQL leaves unqualified —
///   `md5`, `count`, `left`, an operator, `COLLATE "C"` — resolves in
///   `pg_catalog`, never in a schema the source's users can create objects in.
///   Without it, a database owner's `ALTER DATABASE … SET search_path = public,
///   pg_catalog` and a `public.md5(text)` of their own ran inside the
///   fingerprint. A startup option outranks every `ALTER DATABASE/ROLE … SET`.
///   It also makes `pg_get_viewdef`, `format_type` and friends schema-qualify
///   every object outside `pg_catalog`, so the plan's DDL no longer depends on
///   the destination's search path, and the destination's read-back — the same
///   kind of session — renders exactly what the source rendered.
/// * `row_security=off`: a statement on a table whose row-level-security policy
///   applies to the backup role fails instead of evaluating the policy — an
///   arbitrary expression of the table owner's (`USING (public.f())`) — and
///   instead of copying only the rows the policy lets through.
///
/// And it keeps the source's disk out of the run: `work_mem` is
/// [`SOURCE_WORK_MEM`], so the catalog queries — the only statements of a
/// source session that sort, join or aggregate — never spill to
/// `base/pgsql_tmp`, whatever the server's own `work_mem`. The data reads
/// (`COPY` of a table, the fingerprint's row hashes, row counts) are plain
/// scans that need no temporary file at any `work_mem`; that is the design,
/// and T-PG-NOTEMP-LARGE checks it with the server at 64 kB. The server is
/// then also told to refuse any temporary file outright when the role may
/// say so ([`ReadOnlyClient::forbid_temp_files`]).
fn session_guard_options(read_only: bool) -> String {
    if read_only {
        // `default_transaction_read_only=on`: every transaction in this session
        // is read-only, so an accidental write fails at the server (defensive
        // I-IMMUT).
        [
            " -c default_transaction_read_only=on",
            " -c search_path=pg_catalog,pg_temp",
            " -c row_security=off",
            " -c lock_timeout=30s",
            " -c statement_timeout=0",
            " -c idle_in_transaction_session_timeout=0",
            " -c work_mem=",
            SOURCE_WORK_MEM,
        ]
        .concat()
    } else {
        [
            " -c statement_timeout=0",
            " -c lock_timeout=0",
            " -c idle_in_transaction_session_timeout=0",
            " -c default_transaction_read_only=off",
            " -c role=none",
        ]
        .concat()
    }
}

/// The first PostgreSQL major with `transaction_timeout`.
const TRANSACTION_TIMEOUT_SINCE: u32 = 17;

/// A transaction of the restore or of its read-back — one `COPY` of a large
/// table — is legitimately long, whatever `transaction_timeout` the restore
/// copied onto the role it runs as.
const DISABLE_TRANSACTION_TIMEOUT: &str = "SET transaction_timeout = 0";

/// The destination's read-back runs as the account that restored, whose
/// settings the restore may just have made the source's: a `role` among them
/// would read the restore back as another, weaker role. The other settings
/// that matter are already pinned for every read-only session.
const READ_BACK_OPTIONS: &str = " -c role=none";

/// The destination's default `maintenance_work_mem`: the memory one index
/// build sorts in. PostgreSQL's own default (64 MB) sends the build of a
/// multi-gigabyte table's index to an external merge sort on disk — a
/// destination whose disk the restore is already writing.
pub const DEFAULT_MAINTENANCE_WORK_MEM: &str = "512MB";
/// The destination's default `work_mem`, which foreign-key validation (an
/// anti-join of the referencing table with the referenced one) and
/// materialized-view refreshes use. PostgreSQL's own default is 4 MB.
pub const DEFAULT_RESTORE_WORK_MEM: &str = "64MB";

/// The startup options of a restore (destination, read-write) session.
///
/// * `synchronous_commit=off`: each of a restore's thousands of statements —
///   every `COMMENT`, `GRANT`, `ALTER … OWNER`, constraint — is its own
///   transaction, and a synchronous commit waits for its WAL flush: measured
///   at ~9 ms a statement on a production restore, minutes of finalize spent
///   in `fsync` on a disk the destination shares with everything else. Off,
///   the WAL writer flushes in the background, and nothing is lost but the
///   last fraction of a second before a crash of the destination — which
///   fails the run anyway, before the read-back certifies anything. The
///   restore ends with one synchronous commit ([`crate::dest`]'s
///   `make_durable`) that flushes everything before the read-back starts.
/// * `maintenance_work_mem` and `work_mem`: see [`DEFAULT_MAINTENANCE_WORK_MEM`]
///   and [`DEFAULT_RESTORE_WORK_MEM`]; `server` keeps the server's value.
///
/// Session settings only: the server's configuration is never touched.
pub(crate) fn destination_options(params: &PostgresParams) -> Result<String> {
    let mut options = String::from(" -c synchronous_commit=off");
    for (name, value, default) in [
        (
            "maintenance_work_mem",
            params.maintenance_work_mem.as_deref(),
            DEFAULT_MAINTENANCE_WORK_MEM,
        ),
        (
            "work_mem",
            params.work_mem.as_deref(),
            DEFAULT_RESTORE_WORK_MEM,
        ),
    ] {
        if let Some(size) = memory_setting(name, value, default)? {
            options.push_str(&format!(" -c {name}={size}"));
        }
    }
    Ok(options)
}

/// A memory size for a startup option: digits and one of PostgreSQL's units,
/// nothing else — the options string is split on spaces, so a value with one
/// would smuggle in another setting. `None` for `server`.
fn memory_setting(name: &str, value: Option<&str>, default: &str) -> Result<Option<String>> {
    let value = value.unwrap_or(default).trim();
    if value.eq_ignore_ascii_case("server") {
        return Ok(None);
    }
    let digits = value.trim_end_matches(|c: char| c.is_ascii_alphabetic());
    let unit = &value[digits.len()..];
    let valid = (1..=10).contains(&digits.len())
        && digits.bytes().all(|b| b.is_ascii_digit())
        && digits.bytes().any(|b| b != b'0')
        && matches!(unit, "kB" | "MB" | "GB" | "TB");
    if valid {
        Ok(Some(value.to_string()))
    } else {
        Err(BackupError::Config(format!(
            "{name}={value:?} is not a PostgreSQL memory size such as 512MB or 2GB (units kB, \
             MB, GB, TB), nor `server` to keep the server's own"
        )))
    }
}

// --- the read-only client ----------------------------------------------------

/// The only handle source-side code has on a PostgreSQL session.
///
/// Two layers of I-IMMUT, one static and one dynamic:
/// * the type exposes no write method at all — no `execute`, `batch_execute`,
///   `copy_in`, `transaction`, `simple_query`, and no accessor that hands out
///   the inner [`Client`] — so a source-side write does not compile;
/// * every statement still passes [`guard_read_only`] before it reaches the
///   server, because `query` carries arbitrary SQL text and much of ours is
///   built at runtime from catalog names.
///
/// The methods mirror the `tokio_postgres::Client` ones but take the SQL as
/// `&str` (never a prepared `Statement`, which would carry text the guard never
/// saw) and return [`Result`]; the driver error is wrapped transparently so the
/// caller adds the phase and the context it knows.
pub(crate) struct ReadOnlyClient {
    inner: Client,
}

impl ReadOnlyClient {
    pub(crate) fn new(inner: Client) -> Self {
        Self { inner }
    }

    /// Whether the driver task has ended (server restart, killed backend).
    pub(crate) fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }

    pub(crate) async fn query(
        &self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<Row>> {
        guard_read_only(sql)?;
        self.inner.query(sql, params).await.map_err(driver_error)
    }

    pub(crate) async fn query_one(&self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Row> {
        guard_read_only(sql)?;
        self.inner
            .query_one(sql, params)
            .await
            .map_err(driver_error)
    }

    pub(crate) async fn query_opt(
        &self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>> {
        guard_read_only(sql)?;
        self.inner
            .query_opt(sql, params)
            .await
            .map_err(driver_error)
    }

    pub(crate) async fn copy_out(&self, sql: &str) -> Result<CopyOutStream> {
        guard_read_only(sql)?;
        self.inner.copy_out(sql).await.map_err(driver_error)
    }

    /// Open the read-only snapshot a hot backup reads through (see
    /// [`SourcePool::snapshot`]).
    ///
    /// The only statement this type sends past [`guard_read_only`], which
    /// refuses `BEGIN` from every caller: the text is the constant
    /// [`BEGIN_READ_ONLY_SNAPSHOT`] and nothing else, and what it opens cannot
    /// write — `READ ONLY` there, on a session already forced read-only at
    /// startup.
    pub(crate) async fn begin_read_only_snapshot(&self) -> Result<()> {
        self.inner
            .query(BEGIN_READ_ONLY_SNAPSHOT, &[])
            .await
            .map(drop)
            .map_err(driver_error)
    }

    /// Have the server refuse every temporary file of this session, and say
    /// whether it now does.
    ///
    /// The other statement this type sends past [`guard_read_only`], which
    /// refuses `SET`: the text is the constant [`FORBID_TEMP_FILES`], and it
    /// only lowers a resource limit of this session, which no other session
    /// sees and which ends with the connection.
    ///
    /// Only a superuser or, from PostgreSQL 15, a role granted `SET ON
    /// PARAMETER temp_file_limit` may lower it, so the privilege is read first
    /// and a role without it never sends the `SET` (whose refusal would log an
    /// `ERROR` on the source at every connection). It runs before anything else
    /// on the connection, in autocommit and before a hot backup's snapshot
    /// opens, so even a refusal leaves the session as it was. The limit then still counts when a DBA has set it for
    /// the role (`ALTER ROLE … SET temp_file_limit = 0`), so it is read back
    /// rather than assumed.
    pub(crate) async fn forbid_temp_files(&self, server_major: u32) -> bool {
        let privilege = if server_major >= 15 {
            MAY_SET_TEMP_FILE_LIMIT
        } else {
            MAY_SET_TEMP_FILE_LIMIT_LEGACY
        };
        let may_set = self
            .query_one(privilege, &[])
            .await
            .map(|row| row.get::<_, String>(0) == "on")
            .unwrap_or(false);
        if may_set && self.inner.query(FORBID_TEMP_FILES, &[]).await.is_ok() {
            return true;
        }
        self.query_one(CURRENT_TEMP_FILE_LIMIT, &[])
            .await
            .is_ok_and(|row| temp_file_limit_forbids(&row.get::<_, String>(0)))
    }
}

/// The `work_mem` of a read-only session. Only catalog queries use it — a
/// catalog of a thousand tables already sorted past 64 kB — and a sort takes
/// only what it needs, so a generous bound costs nothing on an ordinary
/// catalog and keeps a large one (tens of thousands of columns) in memory.
pub(crate) const SOURCE_WORK_MEM: &str = "64MB";

/// Lowers this session's `temp_file_limit` to zero: from then on the server
/// fails any statement of the session that would write a temporary file,
/// instead of letting it fill the source's disk.
const FORBID_TEMP_FILES: &str = "SET temp_file_limit = 0";

/// Whether the role may lower `temp_file_limit`, before PostgreSQL 15: only a
/// superuser may.
const MAY_SET_TEMP_FILE_LIMIT_LEGACY: &str = "SELECT pg_catalog.current_setting('is_superuser')";

/// Whether the role may lower `temp_file_limit`, from PostgreSQL 15: a
/// superuser, or a role granted `SET ON PARAMETER temp_file_limit`.
const MAY_SET_TEMP_FILE_LIMIT: &str =
    "SELECT CASE WHEN pg_catalog.has_parameter_privilege('temp_file_limit', 'SET') \
     THEN 'on' ELSE 'off' END";

/// The session's `temp_file_limit` as the server renders it.
const CURRENT_TEMP_FILE_LIMIT: &str = "SELECT pg_catalog.current_setting('temp_file_limit')";

/// Whether a `temp_file_limit` value, as `current_setting` renders it,
/// refuses every temporary file.
fn temp_file_limit_forbids(value: &str) -> bool {
    matches!(value.trim(), "0" | "0kB")
}

/// `REPEATABLE READ` takes the snapshot at the first statement after it and
/// keeps it until the transaction ends, so every catalog read, row count,
/// sequence read and `COPY` of the connection sees the same database state —
/// what `pg_dump` does. `READ ONLY` makes the transaction unable to write.
const BEGIN_READ_ONLY_SNAPSHOT: &str = "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY";

/// Render a driver error with what the server actually said. The driver's own
/// `Display` prints a server error as the bare words "db error"; the
/// SQLSTATE, message, detail and hint sit behind `as_db_error`, and an I/O or
/// protocol error behind `source()`.
pub(crate) fn describe_pg_error(e: &tokio_postgres::Error) -> String {
    if let Some(db) = e.as_db_error() {
        let mut out = format!("{} {}: {}", db.severity(), db.code().code(), db.message());
        if let Some(detail) = db.detail() {
            out.push_str(&format!(" (detail: {detail})"));
        }
        if let Some(hint) = db.hint() {
            out.push_str(&format!(" (hint: {hint})"));
        }
        if db.message().contains("temp_file_limit (0kB)") {
            out.push_str(
                " (rust-backup forbids temporary files on the source: this statement \
                 would have written one, and the server stopped it instead of letting it \
                 fill the disk)",
            );
        }
        return out;
    }
    match std::error::Error::source(e) {
        Some(source) => format!("{e}: {source}"),
        None => e.to_string(),
    }
}

/// Wrap a driver error without inventing a phase: every call site knows the
/// phase and the operation, and adds both with `BackupError::phase_src`.
fn driver_error(e: tokio_postgres::Error) -> BackupError {
    let described = describe_pg_error(&e);
    BackupError::Other(anyhow::Error::new(e).context(described))
}

/// Statements a source session must never send. Whole words, matched on the
/// text with literals, identifiers and comments removed.
///
/// `ANALYZE` and `SET` are denied even though neither writes user data: the
/// source session pins its GUCs at startup (see [`connect_inner`]) and never
/// needs to change one, and `ANALYZE` writes catalog statistics. `SHARE` is the
/// row lock of `SELECT … FOR SHARE` / `FOR KEY SHARE` (`FOR UPDATE` and
/// `FOR NO KEY UPDATE` already carry `UPDATE`): a lock on a row is written into
/// the row.
const DENY_WORDS: [&str; 33] = [
    "INSERT", "UPDATE", "DELETE", "MERGE", "TRUNCATE", "CREATE", "ALTER", "DROP", "GRANT",
    "REVOKE", "COMMENT", "REFRESH", "CLUSTER", "VACUUM", "ANALYZE", "REINDEX", "LOCK", "SET",
    "RESET", "BEGIN", "START", "COMMIT", "ROLLBACK", "PREPARE", "CALL", "DO", "LISTEN", "NOTIFY",
    "UNLISTEN", "DISCARD", "SECURITY", "IMPORT", "SHARE",
];

/// The functions a source statement may call, and nothing else.
///
/// An allowlist, not a deny list: PostgreSQL ships thousands of functions and
/// every major adds some, and the ones that write or change the session are not
/// a list anyone keeps complete — the deny list this replaced let
/// `set_config`, `pg_notify`, `lo_from_bytea`, `pg_try_advisory_xact_lock`,
/// `pg_stat_reset` and `pg_create_logical_replication_slot` through. Every name
/// here reads the catalog or computes a value from its arguments; none writes,
/// changes session state or takes a lock beyond the reads around it.
///
/// A call matches on its bare name, unqualified or qualified with
/// `pg_catalog`. Both reach the same built-in, because the session's
/// `search_path` is pinned to `pg_catalog` (see [`session_guard_options`]).
/// Adding a function means adding it here, and
/// `every_statement_the_source_sends_passes_the_guard` fails until then.
const ALLOWED_FUNCTIONS: [&str; 33] = [
    "ARRAY_AGG",
    "COL_DESCRIPTION",
    "COUNT",
    "CURRENT_DATABASE",
    "CURRENT_SETTING",
    "FORMAT_TYPE",
    "GENERATE_SERIES",
    "HAS_PARAMETER_PRIVILEGE",
    "HAS_SEQUENCE_PRIVILEGE",
    "LEFT",
    "MAX",
    "MD5",
    "OBJ_DESCRIPTION",
    "OCTET_LENGTH",
    "PG_BACKEND_PID",
    "PG_COLUMN_SIZE",
    "PG_DESCRIBE_OBJECT",
    "PG_ENCODING_TO_CHAR",
    "PG_GET_CONSTRAINTDEF",
    "PG_GET_EXPR",
    "PG_GET_FUNCTIONDEF",
    "PG_GET_FUNCTION_IDENTITY_ARGUMENTS",
    "PG_GET_INDEXDEF",
    "PG_GET_PARTKEYDEF",
    "PG_GET_USERBYID",
    "PG_GET_VIEWDEF",
    "PG_HAS_ROLE",
    "PG_RELATION_SIZE",
    "PG_TABLESPACE_LOCATION",
    "PG_TOTAL_RELATION_SIZE",
    "SHOBJ_DESCRIPTION",
    "SUM",
    "UNNEST",
];

/// Keywords that stand before `(` without calling a function: `IN (…)`,
/// `EXISTS (…)`, `ROW(…)`, `COALESCE(…)`. Each is a reserved keyword or one
/// PostgreSQL never accepts as an unqualified function name, so `in(…)` cannot
/// reach a function of somebody else's making. Qualified (`pg_catalog.coalesce`)
/// it is an ordinary call again, and checked as one.
const PAREN_KEYWORDS: [&str; 37] = [
    "ALL",
    "AND",
    "ANY",
    "ARRAY",
    "AS",
    "BETWEEN",
    "CASE",
    "CAST",
    "COALESCE",
    "DISTINCT",
    "ELSE",
    "EXCEPT",
    "EXISTS",
    "FROM",
    "GREATEST",
    "GROUP",
    "HAVING",
    "IN",
    "INTERSECT",
    "LATERAL",
    "LEAST",
    "LIMIT",
    "NOT",
    "NULLIF",
    "OFFSET",
    "ON",
    "OR",
    "ROW",
    "SELECT",
    "SOME",
    "THEN",
    "UNION",
    "USING",
    "VALUES",
    "WHEN",
    "WHERE",
    "WITH",
];

/// Refuse any statement that is not a read.
///
/// The check runs on the statement text with every single-quoted literal,
/// dollar-quoted literal and comment replaced by a space and every
/// double-quoted identifier by a lone `"`, so a table named `"delete"` or a
/// literal `'DROP TABLE x'` is data, not syntax. What remains must be a single
/// statement whose head is `SELECT`/`WITH`/`SHOW`/`TABLE`/`VALUES` or a
/// `COPY … TO STDOUT` (either shape this crate emits), must contain no denied
/// word, and may call only the functions in [`ALLOWED_FUNCTIONS`].
pub(crate) fn guard_read_only(sql: &str) -> Result<()> {
    let stripped = strip_literals_and_comments(sql);
    if stripped.contains(';') {
        return Err(guard_refusal(sql, "more than one statement"));
    }
    // ASCII only, as PostgreSQL itself folds keywords and unquoted names: a
    // non-ASCII letter that a full Unicode upper-casing would turn into ASCII
    // (`ﬆ` into `ST`) must not make a name match a list entry it is not.
    let upper = stripped.to_ascii_uppercase();
    let upper = upper.trim();
    let Some(body) = allowed_statement_body(upper) else {
        return Err(guard_refusal(
            sql,
            "not a read: SELECT, WITH, SHOW, TABLE, VALUES or COPY … TO STDOUT",
        ));
    };
    if let Some(word) = words(upper).find(|word| DENY_WORDS.contains(word)) {
        return Err(guard_refusal(sql, &format!("{word} is refused")));
    }
    if let Some(call) = first_refused_call(body) {
        return Err(guard_refusal(
            sql,
            &format!("{call} is outside the function allowlist"),
        ));
    }
    Ok(())
}

/// The refusal carries the head of the *original* statement (not the stripped
/// one) so the operator sees what was actually sent, and why it was refused.
fn guard_refusal(sql: &str, reason: &str) -> BackupError {
    let head: String = sql.trim().chars().take(120).collect();
    BackupError::Other(anyhow::anyhow!(
        "I-IMMUT guard refused a statement on the source ({reason}): {head}"
    ))
}

/// Replace every literal and comment with a single space and every quoted
/// identifier with a lone `"`, which keeps a quoted name visible as *a* name —
/// `"nextval"(…)` is still a call — without letting its text read as syntax.
///
/// A backslash escapes the next character only inside an escape string
/// (`E'…'`). Everywhere else it is an ordinary character, because the session
/// pins `standard_conforming_strings=on` (see [`connect_inner`]): `'a\'` is a
/// complete literal. Getting either case wrong would end a literal in the wrong
/// place and hide the text after it — `E'\'' , set_config(…)` read as one
/// literal is a call the guard never sees.
fn strip_literals_and_comments(sql: &str) -> String {
    let chars: Vec<char> = sql.chars().collect();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        let next = chars.get(i + 1).copied();
        match c {
            '\'' | '"' => {
                let escapes = c == '\'' && starts_escape_string(&chars, i);
                i += 1;
                while i < chars.len() {
                    if escapes && chars[i] == '\\' {
                        i += 2;
                        continue;
                    }
                    if chars[i] == c {
                        // A doubled quote is an escaped quote, not the end.
                        if chars.get(i + 1) == Some(&c) {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
                out.push(if c == '"' { '"' } else { ' ' });
            }
            '$' => match dollar_tag(&chars, i) {
                Some(tag) => {
                    i += tag.len();
                    // An unterminated dollar quote swallows the rest: there is
                    // no statement after it either way.
                    match find_from(&chars, i, &tag) {
                        Some(end) => i = end + tag.len(),
                        None => i = chars.len(),
                    }
                    out.push(' ');
                }
                // `$1` and friends are parameter placeholders.
                None => {
                    out.push(c);
                    i += 1;
                }
            },
            '-' if next == Some('-') => {
                while i < chars.len() && chars[i] != '\n' {
                    i += 1;
                }
                out.push(' ');
            }
            '/' if next == Some('*') => {
                // PostgreSQL block comments nest.
                let mut depth = 0usize;
                while i < chars.len() {
                    if chars[i] == '/' && chars.get(i + 1) == Some(&'*') {
                        depth += 1;
                        i += 2;
                    } else if chars[i] == '*' && chars.get(i + 1) == Some(&'/') {
                        depth -= 1;
                        i += 2;
                        if depth == 0 {
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
                out.push(' ');
            }
            _ => {
                out.push(c);
                i += 1;
            }
        }
    }
    out
}

/// Whether the `'` at `quote` opens an escape string: it follows an `E` that is
/// a token of its own, not the last letter of a word (`WHERE'x'` is not one).
fn starts_escape_string(chars: &[char], quote: usize) -> bool {
    quote >= 1
        && matches!(chars[quote - 1], 'E' | 'e')
        && (quote < 2 || !is_word_char(chars[quote - 2]))
}

/// The dollar-quote tag starting at `start` (`$$`, `$body$`), or `None` when
/// the `$` is not one (a placeholder, an operator).
fn dollar_tag(chars: &[char], start: usize) -> Option<String> {
    let mut tag = String::from("$");
    let mut i = start + 1;
    while i < chars.len() {
        let c = chars[i];
        if c == '$' {
            tag.push('$');
            return Some(tag);
        }
        let valid = if tag.len() == 1 {
            c.is_alphabetic() || c == '_'
        } else {
            c.is_alphanumeric() || c == '_'
        };
        if !valid {
            return None;
        }
        tag.push(c);
        i += 1;
    }
    None
}

/// Index of the next occurrence of `needle` in `chars` at or after `from`.
fn find_from(chars: &[char], from: usize, needle: &str) -> Option<usize> {
    let needle: Vec<char> = needle.chars().collect();
    if needle.is_empty() || chars.len() < needle.len() {
        return None;
    }
    (from..=chars.len() - needle.len()).find(|&i| chars[i..i + needle.len()] == needle[..])
}

/// The part of an allowed statement whose function calls are checked, or
/// `None` when the statement head is not one of the allowed shapes. `s` is the
/// stripped, uppercased, trimmed text.
///
/// For `COPY (query) TO STDOUT` that is the query. The table form `COPY
/// relation [(columns)] TO STDOUT` has nothing to check: a relation, a column
/// list and the options after `STDOUT` cannot call a function, and `t (a, b)`
/// would otherwise read as one.
fn allowed_statement_body(s: &str) -> Option<&str> {
    for keyword in ["SELECT", "WITH", "SHOW", "TABLE", "VALUES"] {
        if starts_with_word(s, keyword) {
            return Some(s);
        }
    }
    if !starts_with_word(s, "COPY") {
        return None;
    }
    let rest = s["COPY".len()..].trim_start();
    // A quoted relation name became a lone `"`, so the relation may be as
    // little as `"."`.
    let (body, rest) = if rest.starts_with('(') {
        let after = skip_parenthesized(rest)?;
        // Between the opening parenthesis and the one that closes it.
        let query = rest.get(1..rest.len() - after.len() - 1)?;
        (query, after)
    } else {
        let end = rest
            .find(|c: char| c.is_whitespace() || c == '(')
            .unwrap_or(rest.len());
        if end == 0 {
            return None;
        }
        let after = rest[end..].trim_start();
        let after = if after.starts_with('(') {
            skip_parenthesized(after)?
        } else {
            after
        };
        ("", after)
    };
    let rest = rest.trim_start();
    if !starts_with_word(rest, "TO") {
        return None;
    }
    let rest = rest["TO".len()..].trim_start();
    starts_with_word(rest, "STDOUT").then_some(body)
}

/// `s` begins with `word` and the word ends there (SQL identifier characters).
fn starts_with_word(s: &str, word: &str) -> bool {
    s.len() >= word.len()
        && s.is_char_boundary(word.len())
        && &s[..word.len()] == word
        && !s[word.len()..].starts_with(is_word_char)
}

fn is_word_char(c: char) -> bool {
    c.is_alphanumeric() || c == '_' || c == '$'
}

/// The text after the parenthesized group `s` starts with, or `None` when the
/// parentheses do not balance. Literals are already stripped, so no `(` inside
/// a string can be counted here.
fn skip_parenthesized(s: &str) -> Option<&str> {
    let mut depth = 0usize;
    for (index, c) in s.char_indices() {
        match c {
            '(' => depth += 1,
            ')' => {
                depth = depth.checked_sub(1)?;
                if depth == 0 {
                    return Some(&s[index + 1..]);
                }
            }
            _ => {}
        }
    }
    None
}

/// Every identifier-shaped word of `s`.
fn words(s: &str) -> impl Iterator<Item = &str> {
    s.split(|c: char| !is_word_char(c))
        .filter(|word| !word.is_empty())
}

/// The first call in `body` to a function outside [`ALLOWED_FUNCTIONS`].
///
/// A call is a name followed by `(`, with any whitespace or comment in between
/// — the server accepts both, and `nextval ('s')` is as much a call as
/// `nextval('s')`. A quoted name (`"nextval"(…)`), a quoted or multi-part
/// qualifier, and any schema but `pg_catalog` are refused outright.
///
/// Returns the first refused call as it reads in the folded text — `LOWER(`,
/// `PG_CATALOG.SET_CONFIG(`, `"(` for a quoted name — or `None` when every
/// call is allowed.
fn first_refused_call(body: &str) -> Option<String> {
    let chars: Vec<char> = body.chars().collect();
    let paren = (0..chars.len()).find(|&i| chars[i] == '(' && !paren_is_allowed(&chars, i))?;
    let end = trim_back(&chars, paren).unwrap_or(paren);
    let start = chars[..end]
        .iter()
        .rposition(|c| c.is_whitespace() || matches!(c, ',' | '(' | '=' | '<' | '>'))
        .map_or(0, |at| at + 1);
    Some(chars[start..end].iter().copied().chain(['(']).collect())
}

/// Judge what stands in front of the `(` at `paren`.
fn paren_is_allowed(chars: &[char], paren: usize) -> bool {
    let Some(end) = trim_back(chars, paren) else {
        return true;
    };
    let last = chars[end - 1];
    if last == '"' {
        // A quoted name: `"nextval"(…)`, or a quoted alias's column list,
        // which this crate never writes.
        return false;
    }
    if !is_word_char(last) {
        // A parenthesized sub-expression: `((…))`, `, (…)`, `= (…)`.
        return true;
    }
    let start = word_start(chars, end);
    let name: String = chars[start..end].iter().collect();
    let mut schema: Option<String> = None;
    let mut before = trim_back(chars, start);
    if let Some(dot) = before.filter(|&b| chars[b - 1] == '.') {
        let Some(qualifier_end) = trim_back(chars, dot - 1) else {
            return false;
        };
        if !is_word_char(chars[qualifier_end - 1]) {
            return false;
        }
        let qualifier_start = word_start(chars, qualifier_end);
        before = trim_back(chars, qualifier_start);
        if before.is_some_and(|b| chars[b - 1] == '.') {
            return false;
        }
        schema = Some(chars[qualifier_start..qualifier_end].iter().collect());
    }
    let in_pg_catalog = schema.as_deref().is_none_or(|s| s == "PG_CATALOG");
    // `x::numeric(10, 2)`: a type modifier, not a call.
    if before.is_some_and(|b| b >= 2 && chars[b - 2..b] == [':', ':']) {
        return in_pg_catalog;
    }
    let previous_word = before
        .filter(|&b| is_word_char(chars[b - 1]))
        .map(|b| chars[word_start(chars, b)..b].iter().collect::<String>());
    // `AS u(a, b)`: the column list of an alias.
    if previous_word.as_deref() == Some("AS") {
        return schema.is_none();
    }
    if schema.is_none() {
        if PAREN_KEYWORDS.contains(&name.as_str()) {
            return true;
        }
        // `ORDER BY (…)`: `BY` is not reserved, so only in that company.
        if name == "BY"
            && matches!(
                previous_word.as_deref(),
                Some("ORDER" | "GROUP" | "PARTITION")
            )
        {
            return true;
        }
    }
    in_pg_catalog && ALLOWED_FUNCTIONS.contains(&name.as_str())
}

/// Index just past the last non-whitespace character before `end`, or `None`
/// when only whitespace precedes it.
fn trim_back(chars: &[char], end: usize) -> Option<usize> {
    let mut i = end;
    while i > 0 && chars[i - 1].is_whitespace() {
        i -= 1;
    }
    (i > 0).then_some(i)
}

/// Start index of the word that ends just before `end`.
fn word_start(chars: &[char], end: usize) -> usize {
    let mut i = end;
    while i > 0 && is_word_char(chars[i - 1]) {
        i -= 1;
    }
    i
}

/// Does the role we connect as have any way to write the source? Answered on
/// the source's own connection, and only ever logged (§ I-IMMUT is enforced by
/// the guard and by `default_transaction_read_only`; refusing a role the
/// operator chose is not this tool's call).
const ROLE_PROBE_ATTRIBUTES: &str =
    "SELECT rolsuper OR rolcreatedb OR rolcreaterole FROM pg_roles WHERE rolname = current_user";

const ROLE_PROBE_GRANTS: &str =
    "SELECT EXISTS (SELECT 1 FROM information_schema.role_table_grants \
     WHERE grantee = current_user AND privilege_type IN ('INSERT','UPDATE','DELETE','TRUNCATE'))";

/// Warn once per run when the source role can write to the source. A probe that
/// fails (an old server, a role that cannot read `information_schema`) is a
/// missing warning, never a failed backup.
async fn warn_if_role_can_write(client: &ReadOnlyClient, user: &str) {
    let elevated = matches!(
        client.query_opt(ROLE_PROBE_ATTRIBUTES, &[]).await,
        Ok(Some(ref row)) if row.get::<_, Option<bool>>(0).unwrap_or(false)
    );
    let granted = matches!(
        client.query_opt(ROLE_PROBE_GRANTS, &[]).await,
        Ok(Some(ref row)) if row.get::<_, Option<bool>>(0).unwrap_or(false)
    );
    if elevated || granted {
        tracing::warn!(
            "source role {user} can write to the source; a read-only role is recommended, \
             see docs/IMMUTABILITY.md"
        );
    }
}

/// Say once per run whether the source server refuses this run's temporary
/// files. Without the refusal nothing changes in what the run asks of the
/// server — no statement of it needs a temporary file — but a DBA who wants
/// the guarantee enforced by the server learns how to grant it.
fn report_temp_file_guard(forbidden: bool, user: &str) {
    if forbidden {
        tracing::info!(
            "source sessions refuse temporary files (temp_file_limit = 0): a statement that \
             would write one to the source's disk fails instead"
        );
    } else {
        tracing::info!(
            "source role {user} may not lower temp_file_limit; to have the server refuse \
             every temporary file of a backup: GRANT SET ON PARAMETER temp_file_limit TO \
             {user} (PostgreSQL 15+) or ALTER ROLE {user} SET temp_file_limit = 0"
        );
    }
}

/// One read-only connection per database, reused by every phase of a run.
///
/// Before this, a single-database run opened about nine connections — two for
/// each introspection, three for each of the two fingerprint audits, one to
/// stream — which a `max_connections`-constrained server counts against every
/// other client. The pool keeps the boot connection and one per database.
///
/// **Never call [`SourcePool::get`] while holding a guard from the same pool**:
/// the map is behind one mutex, so a nested call would deadlock. Every caller
/// is sequential and drops its guard before asking for the next database.
pub(crate) struct SourcePool {
    params: PostgresParams,
    conns: Mutex<HashMap<String, ReadOnlyConnection>>,
    /// The role probe has run (it is about the role, not the database).
    probed: AtomicBool,
    /// Hot backup: every connection reads through one snapshot transaction.
    snapshot: bool,
    /// The destination's read-back of what it has just restored.
    read_back: bool,
}

/// A borrowed pooled connection. Held for one statement or one `COPY`.
pub(crate) type PooledConn<'a> = MappedMutexGuard<'a, ReadOnlyConnection>;

impl SourcePool {
    pub(crate) fn new(params: PostgresParams) -> Self {
        Self {
            params,
            conns: Mutex::new(HashMap::new()),
            probed: AtomicBool::new(false),
            snapshot: false,
            read_back: false,
        }
    }

    /// The pool of a hot backup: every connection opens a `REPEATABLE READ,
    /// READ ONLY` transaction before its first read and keeps it until the pool
    /// is dropped. Analysis (catalog, sequence values, row counts) and the
    /// `COPY` of each table then see one state of their database even while
    /// the application keeps writing, so the restored rows satisfy their
    /// foreign keys, no sequence restarts below an id it already handed out,
    /// and the destination's row counts match the plan's.
    ///
    /// The snapshot is per database: PostgreSQL cannot share one across
    /// databases, so a whole-cluster hot backup is consistent within each
    /// database, not between them (as with `pg_dumpall`). The transaction holds
    /// an `ACCESS SHARE` lock on every relation it has read until the run ends,
    /// so DDL on those tables waits for the backup.
    pub(crate) fn snapshot(params: PostgresParams) -> Self {
        Self {
            snapshot: true,
            ..Self::new(params)
        }
    }

    /// The destination's own read-back. It reads exactly like a source, but
    /// the role-can-write probe is about the source's immutability: run as the
    /// destination's admin it warned "source role … can write to the source"
    /// about a cluster that is meant to be written.
    ///
    /// Nor does it refuse an object this build cannot reproduce: that refusal
    /// is about what a copy would lose, the source has already made it (or its
    /// operator has accepted the loss with `allow_unsupported_objects`), and the
    /// option is a source one. Repeated here, a dotted identifier the source had
    /// accepted failed the run in verify, after every row had been loaded.
    pub(crate) fn read_back(params: PostgresParams) -> Self {
        Self {
            probed: AtomicBool::new(true),
            read_back: true,
            ..Self::new(params)
        }
    }

    /// This pool is the destination re-reading its own restore.
    pub(crate) fn is_read_back(&self) -> bool {
        self.read_back
    }

    /// The kind of session this pool opens.
    fn session(&self) -> Session {
        if self.read_back {
            Session::ReadBack
        } else {
            Session::Source
        }
    }

    pub(crate) fn params(&self) -> &PostgresParams {
        &self.params
    }

    /// A read-only connection to `database` outside the pool, for one of the
    /// immutability audit's parallel readers. It goes through the same
    /// [`ReadOnlyConnection::connect`] as a pooled one — the same startup
    /// pins, the same guard — and closes when the reader drops it. A hot
    /// backup is not audited, and a second connection could not share its
    /// snapshot, so its pool refuses.
    pub(crate) async fn open_reader(&self, database: &str) -> Result<ReadOnlyConnection> {
        if self.snapshot {
            return Err(BackupError::phase(
                Phase::Connect,
                "hot backup: no connection outside the snapshot may read the source",
            ));
        }
        ReadOnlyConnection::open(&self.params, database, self.session()).await
    }

    /// The connection for `database`, or for the bootstrap database when
    /// `None`. A connection the driver has already closed (server restart,
    /// killed backend) is replaced once rather than handed out dead.
    pub(crate) async fn get(&self, database: Option<&str>) -> Result<PooledConn<'_>> {
        let name = database
            .map(str::to_string)
            .unwrap_or_else(|| self.params.bootstrap_database());
        let mut guard = self.conns.lock().await;
        let existing = guard.get(&name).map(|conn| conn.client.is_closed());
        if self.snapshot && existing == Some(true) {
            // A new connection would read a newer state than everything this
            // run already read from the database: the copy would mix two
            // snapshots, which is exactly what a hot backup must not do.
            return Err(BackupError::phase(
                Phase::Connect,
                format!(
                    "hot backup: the connection holding the snapshot of database '{name}' \
                     was lost; restart the backup"
                ),
            ));
        }
        if existing.unwrap_or(true) {
            let conn = ReadOnlyConnection::open(&self.params, &name, self.session()).await?;
            // On the freshly opened connection, before it is handed out: the
            // probe is two `SELECT`s and runs once per run. It also runs before
            // the snapshot transaction opens, because a failed probe is only a
            // missing warning — inside the transaction it would abort it.
            if !self.probed.swap(true, Ordering::Relaxed) {
                warn_if_role_can_write(&conn.client, &self.params.user).await;
                report_temp_file_guard(conn.temp_files_forbidden, &self.params.user);
            }
            if self.snapshot {
                conn.client.begin_read_only_snapshot().await.map_err(|e| {
                    BackupError::phase_src(
                        Phase::Connect,
                        format!("open the hot-backup snapshot of database '{name}'"),
                        e,
                    )
                })?;
            }
            guard.insert(name.clone(), conn);
        }
        MutexGuard::try_map(guard, |map| map.get_mut(&name)).map_err(|_| {
            BackupError::phase(
                Phase::Connect,
                format!("pooled connection for database '{name}' disappeared"),
            )
        })
    }
}

/// Bound on one connection attempt, TCP connect through authentication. Without
/// it a host that drops packets (a firewall, a dead address behind a VIP) held
/// the run in `connect` for the kernel's own TCP timeout, minutes long.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

async fn connect_client(
    cfg: &mut Config,
    params: &PostgresParams,
    database: &str,
) -> Result<Client> {
    connect_client_within(cfg, params, database, CONNECT_TIMEOUT).await
}

/// libpq's `sslmode` ladder. `require` and above verify the server (see
/// [`postgres_tls`]); `prefer` asks for TLS and continues in plaintext only when
/// the server answers that it has none; `allow` starts in plaintext and retries
/// over TLS when the server refuses that. The two opportunistic modes encrypt
/// without authenticating the server, exactly as in libpq.
async fn connect_client_within(
    cfg: &mut Config,
    params: &PostgresParams,
    database: &str,
    deadline: Duration,
) -> Result<Client> {
    let label = format!(
        "connect postgres {}:{}/{database}",
        params.host, params.port
    );
    cfg.connect_timeout(deadline);
    match params.sslmode.as_str() {
        "require" | "verify-ca" | "verify-full" => {
            cfg.ssl_mode(SslMode::Require);
            establish(cfg, postgres_tls(params)?, deadline, &label).await
        }
        "prefer" => {
            cfg.ssl_mode(SslMode::Prefer);
            establish(cfg, opportunistic_tls()?, deadline, &label).await
        }
        "allow" => {
            cfg.ssl_mode(SslMode::Disable);
            match establish(cfg, NoTls, deadline, &label).await {
                Ok(client) => Ok(client),
                Err(plaintext) => {
                    cfg.ssl_mode(SslMode::Require);
                    establish(cfg, opportunistic_tls()?, deadline, &label)
                        .await
                        .map_err(|_| plaintext)
                }
            }
        }
        _ => {
            cfg.ssl_mode(SslMode::Disable);
            establish(cfg, NoTls, deadline, &label).await
        }
    }
}

async fn establish<T>(cfg: &Config, tls: T, deadline: Duration, label: &str) -> Result<Client>
where
    T: MakeTlsConnect<Socket> + Send + 'static,
    T::TlsConnect: Send,
    T::Stream: Send + 'static,
    <T::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    let (client, connection) = tokio::time::timeout(deadline, cfg.connect(tls))
        .await
        .map_err(|_| {
            BackupError::phase(
                Phase::Connect,
                format!("{label}: no answer within {} s", deadline.as_secs_f32()),
            )
        })?
        .map_err(|e| BackupError::phase_src(Phase::Connect, label.to_string(), e))?;
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            tracing::debug!(%e, "postgres connection closed");
        }
    });
    Ok(client)
}

/// TLS for `prefer`/`allow`: encryption without server authentication, which
/// is all those two modes ever promise.
fn opportunistic_tls() -> Result<MakeRustlsConnect> {
    use tokio_rustls::rustls::client::danger::{
        HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
    };
    use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName, UnixTime};
    use tokio_rustls::rustls::{DigitallySignedStruct, Error, SignatureScheme};

    #[derive(Debug)]
    struct Unauthenticated;

    impl ServerCertVerifier for Unauthenticated {
        fn verify_server_cert(
            &self,
            _end_entity: &CertificateDer<'_>,
            _intermediates: &[CertificateDer<'_>],
            _server_name: &ServerName<'_>,
            _ocsp_response: &[u8],
            _now: UnixTime,
        ) -> std::result::Result<ServerCertVerified, Error> {
            Ok(ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            _message: &[u8],
            _cert: &CertificateDer<'_>,
            _dss: &DigitallySignedStruct,
        ) -> std::result::Result<HandshakeSignatureValid, Error> {
            Ok(HandshakeSignatureValid::assertion())
        }

        fn verify_tls13_signature(
            &self,
            _message: &[u8],
            _cert: &CertificateDer<'_>,
            _dss: &DigitallySignedStruct,
        ) -> std::result::Result<HandshakeSignatureValid, Error> {
            Ok(HandshakeSignatureValid::assertion())
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            crypto_provider()
                .signature_verification_algorithms
                .supported_schemes()
        }
    }

    let cfg = ClientConfig::builder_with_provider(std::sync::Arc::new(crypto_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| BackupError::phase_src(Phase::Connect, "configure PostgreSQL TLS", e))?
        .dangerous()
        .with_custom_certificate_verifier(std::sync::Arc::new(Unauthenticated))
        .with_no_client_auth();
    Ok(MakeRustlsConnect::new(cfg))
}

fn postgres_tls(params: &PostgresParams) -> Result<MakeRustlsConnect> {
    use tokio_rustls::rustls::pki_types::pem::PemObject;

    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Some(path) = &params.sslrootcert {
        let pem = std::fs::read(path).map_err(|e| {
            BackupError::phase_src(Phase::Connect, format!("read sslrootcert {path}"), e)
        })?;
        let certs = tokio_rustls::rustls::pki_types::CertificateDer::pem_slice_iter(&pem)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| BackupError::phase_src(Phase::Connect, "parse sslrootcert", e))?;
        if certs.is_empty() {
            return Err(BackupError::phase(
                Phase::Connect,
                "sslrootcert contains no certificate",
            ));
        }
        roots.add_parsable_certificates(certs);
    }
    let cfg = ClientConfig::builder_with_provider(std::sync::Arc::new(crypto_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| BackupError::phase_src(Phase::Connect, "configure PostgreSQL TLS", e))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(MakeRustlsConnect::new(cfg))
}

/// Validate supported modes. TLS modes use rustls and are never downgraded.
fn require_supported_sslmode(sslmode: &str) -> Result<()> {
    match sslmode {
        "disable" | "allow" | "prefer" | "require" | "verify-ca" | "verify-full" => Ok(()),
        other => Err(BackupError::phase(
            Phase::Connect,
            format!("unsupported PostgreSQL sslmode {other:?}"),
        )),
    }
}

/// Probe `server_version` (a read-only `SHOW`) and parse its major.
async fn probe_version(client: &Client) -> Result<(String, u32)> {
    let row = client
        .query_one("SHOW server_version", &[])
        .await
        .map_err(|e| BackupError::phase_src(Phase::Connect, "probe server_version", e))?;
    let full: String = row.get(0);
    let major = parse_major(&full).ok_or_else(|| {
        BackupError::phase(
            Phase::Connect,
            format!("cannot parse PostgreSQL server_version: {full:?}"),
        )
    })?;
    Ok((full, major))
}

/// Parse the major version from a `server_version` string. PostgreSQL 10+ uses a
/// single-number major: `"15.2"` → 15, `"10.23"` → 10. Tolerates pre-release and
/// distro suffixes: `"16beta1"` → 16, `"14.2 (Debian 14.2-1.pgdg110+1)"` → 14.
pub fn parse_major(s: &str) -> Option<u32> {
    let head = s.trim().split(['.', ' ']).next()?;
    let digits: String = head.chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_major_modern_versions() {
        for (input, want) in [
            ("10.23", 10),
            ("12.18", 12),
            ("14.2", 14),
            ("15.2", 15),
            ("16.3", 16),
            ("17.0", 17),
            ("18", 18),
            ("18.7", 18),
            ("19.0", 19),
        ] {
            assert_eq!(parse_major(input), Some(want), "input={input}");
        }
    }

    #[test]
    fn parse_major_tolerates_suffixes() {
        assert_eq!(parse_major("16beta1"), Some(16));
        assert_eq!(parse_major("17rc1"), Some(17));
        assert_eq!(parse_major("19beta3"), Some(19));
        assert_eq!(parse_major("19.0 (Debian 19.0-1.pgdg13+1)"), Some(19));
        assert_eq!(parse_major("14.2 (Debian 14.2-1.pgdg110+1)"), Some(14));
        assert_eq!(parse_major("  15.4  "), Some(15));
    }

    #[test]
    fn parse_major_rejects_garbage() {
        assert_eq!(parse_major(""), None);
        assert_eq!(parse_major("not-a-version"), None);
        assert_eq!(parse_major("beta"), None);
    }

    #[test]
    fn read_only_options_include_lock_and_statement_timeouts() {
        let options = session_guard_options(true);
        assert!(
            options.contains("-c default_transaction_read_only=on"),
            "{options}"
        );
        assert!(options.contains("-c lock_timeout=30s"), "{options}");
        assert!(options.contains("-c statement_timeout=0"), "{options}");
        assert!(
            options.contains("-c idle_in_transaction_session_timeout=0"),
            "{options}"
        );
    }

    /// A source session runs as its role is configured to; the restore and its
    /// read-back run as the login role, whatever `role` the restore copied
    /// onto it.
    #[test]
    fn only_destination_sessions_reset_the_role() {
        assert!(!session_guard_options(true).contains("role="));
        assert!(session_guard_options(false).contains(" -c role=none"));
        assert_eq!(READ_BACK_OPTIONS, " -c role=none");
        assert_eq!(DISABLE_TRANSACTION_TIMEOUT, "SET transaction_timeout = 0");
    }

    /// A source session's catalog sorts stay in memory whatever the server's
    /// `work_mem`; the destination keeps the server's own.
    #[test]
    fn read_only_options_raise_work_mem_for_the_catalog() {
        let options = session_guard_options(true);
        assert!(
            options.contains(&format!(" -c work_mem={SOURCE_WORK_MEM}")),
            "{options}"
        );
        assert!(!session_guard_options(false).contains("work_mem"));
    }

    /// The `SET` that forbids temporary files never passes the guard: it is
    /// sent only by [`ReadOnlyClient::forbid_temp_files`], as a constant
    /// (`read_only_client_has_no_write_methods` pins that). The privilege and
    /// read-back probes are ordinary reads.
    #[test]
    fn the_temp_file_guard_is_a_refused_set_and_its_probes_are_reads() {
        assert!(guard_read_only(FORBID_TEMP_FILES).is_err());
        for probe in [
            MAY_SET_TEMP_FILE_LIMIT,
            MAY_SET_TEMP_FILE_LIMIT_LEGACY,
            CURRENT_TEMP_FILE_LIMIT,
        ] {
            assert!(guard_read_only(probe).is_ok(), "{probe}");
        }
    }

    #[test]
    fn temp_file_limit_zero_is_recognised_in_every_rendering() {
        assert!(temp_file_limit_forbids("0"));
        assert!(temp_file_limit_forbids("0kB"));
        assert!(!temp_file_limit_forbids("-1"));
        assert!(!temp_file_limit_forbids("10GB"));
        assert!(!temp_file_limit_forbids(""));
    }

    /// A restore session commits asynchronously and sorts in more memory
    /// than PostgreSQL's defaults; `server` keeps the server's own value, and
    /// a value that is not a plain memory size never reaches the options
    /// string, which is split on spaces.
    #[test]
    fn destination_options_commit_asynchronously_and_size_memory() {
        let mut params: PostgresParams =
            serde_json::from_value(serde_json::json!({"host": "h", "user": "u"})).expect("params");
        let options = destination_options(&params).expect("defaults");
        assert_eq!(
            options,
            " -c synchronous_commit=off -c maintenance_work_mem=512MB -c work_mem=64MB"
        );
        params.maintenance_work_mem = Some("2GB".into());
        params.work_mem = Some("server".into());
        assert_eq!(
            destination_options(&params).expect("custom"),
            " -c synchronous_commit=off -c maintenance_work_mem=2GB"
        );
        for bad in [
            "",
            "512",
            "0MB",
            "512mb",
            "1.5GB",
            "-1MB",
            "512MB -c fsync=off",
            "512\tMB",
            "99999999999MB",
        ] {
            params.maintenance_work_mem = Some(bad.into());
            assert!(
                matches!(destination_options(&params), Err(BackupError::Config(_))),
                "{bad:?} was accepted"
            );
        }
    }

    #[test]
    fn destination_options_disable_every_timeout_and_read_only_default() {
        // The destination takes locks on purpose (DDL, REFRESH): a lock timeout
        // there would abort legitimate work, and a read-only default would
        // abort all of it. The restore copies the source's database and role
        // settings, so each is overridden as a startup option, which outranks
        // them.
        let options = session_guard_options(false);
        for pin in [
            " -c statement_timeout=0",
            " -c lock_timeout=0",
            " -c idle_in_transaction_session_timeout=0",
            " -c default_transaction_read_only=off",
            " -c role=none",
        ] {
            assert!(options.contains(pin), "{pin} missing from {options}");
        }
        assert!(!options.contains("lock_timeout=30s"), "{options}");
        assert!(!options.contains("transaction_read_only=on"), "{options}");
        // The destination runs the plan's DDL and refreshes materialized views
        // under its own search path, exactly as before the source pinned one.
        assert!(!options.contains("search_path"), "{options}");
        assert!(!options.contains("row_security"), "{options}");
    }

    /// The pins that keep the source's users' code out of a read-only session:
    /// every unqualified name resolves in `pg_catalog`, and a row-level-security
    /// policy is refused rather than evaluated. Both are startup options, which
    /// outrank any `ALTER DATABASE/ROLE … SET` an owner of the source can issue.
    #[test]
    fn read_only_options_pin_search_path_and_row_security() {
        let options = session_guard_options(true);
        assert!(
            options.contains(" -c search_path=pg_catalog,pg_temp"),
            "{options}"
        );
        assert!(options.contains(" -c row_security=off"), "{options}");
        // The startup packet splits `options` on whitespace: a pin whose value
        // contained a space would silently become two broken arguments.
        for pin in options.split(" -c ").filter(|pin| !pin.is_empty()) {
            assert!(!pin.contains(' '), "pin {pin:?} would be split");
        }
    }

    /// Live check that the pool hands out one connection per database instead
    /// of opening a new one per call. Runs only against a real server.
    #[tokio::test]
    async fn pool_reuses_connection_per_database() {
        let Some(params) = live_params() else {
            eprintln!("SKIP pool_reuses_connection_per_database: set RUST_BACKUP_PG_HOST to run");
            return;
        };
        let database = params.bootstrap_database();
        let pool = SourcePool::new(params);
        let first = {
            let conn = pool.get(Some(&database)).await.expect("first connection");
            backend_pid(&conn.client).await
        };
        let second = {
            let conn = pool.get(Some(&database)).await.expect("second connection");
            backend_pid(&conn.client).await
        };
        assert_eq!(first, second, "the pool opened a second backend");
    }

    /// The one statement `begin_read_only_snapshot` sends past the guard is
    /// still refused from every other caller, and it is the transaction a hot
    /// backup needs: one snapshot for the whole connection, unable to write.
    #[test]
    fn the_snapshot_begin_is_read_only_and_refused_by_the_guard() {
        assert!(guard_read_only(BEGIN_READ_ONLY_SNAPSHOT).is_err());
        assert!(BEGIN_READ_ONLY_SNAPSHOT.contains("REPEATABLE READ"));
        assert!(BEGIN_READ_ONLY_SNAPSHOT.ends_with("READ ONLY"));
        assert!(!BEGIN_READ_ONLY_SNAPSHOT.contains(';'));
    }

    async fn backend_pid(client: &ReadOnlyClient) -> i32 {
        client
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .expect("backend pid")
            .get(0)
    }

    fn live_params() -> Option<PostgresParams> {
        let host = std::env::var("RUST_BACKUP_PG_HOST").ok()?;
        Some(PostgresParams {
            allow_unsupported_objects: false,
            hot_backup: false,
            audit_jobs: None,
            verify_jobs: None,
            maintenance_work_mem: None,
            work_mem: None,
            omit_columns: Vec::new(),
            accept_omitted_columns: false,
            keep_uncertified: false,
            dangerous_skip_verify: false,
            host,
            port: std::env::var("RUST_BACKUP_PG_PORT")
                .ok()
                .and_then(|p| p.parse().ok())
                .unwrap_or(5432),
            user: std::env::var("RUST_BACKUP_PG_USER").unwrap_or_else(|_| "postgres".into()),
            password: std::env::var("RUST_BACKUP_PG_PASSWORD").ok(),
            database: std::env::var("RUST_BACKUP_PG_DATABASE").ok(),
            sslmode: "prefer".into(),
            sslrootcert: None,
            admin: false,
            overwrite: false,
            extension_version: crate::ExtensionVersionPolicy::Source,
            matview_count_mismatch: Default::default(),
        })
    }

    #[test]
    fn sslmode_gate_accepts_plaintext_and_tls_modes() {
        for m in [
            "disable",
            "allow",
            "prefer",
            "require",
            "verify-ca",
            "verify-full",
        ] {
            assert!(require_supported_sslmode(m).is_ok(), "mode={m}");
        }
    }

    fn pool_params(port: u16) -> PostgresParams {
        PostgresParams {
            allow_unsupported_objects: false,
            hot_backup: false,
            audit_jobs: None,
            verify_jobs: None,
            maintenance_work_mem: None,
            work_mem: None,
            omit_columns: Vec::new(),
            accept_omitted_columns: false,
            keep_uncertified: false,
            dangerous_skip_verify: false,
            host: "127.0.0.1".into(),
            port,
            user: "u".into(),
            password: None,
            database: None,
            sslmode: "disable".into(),
            sslrootcert: None,
            admin: false,
            overwrite: false,
            extension_version: crate::ExtensionVersionPolicy::Source,
            matview_count_mismatch: Default::default(),
        }
    }

    /// A server that records the first message's protocol code, optionally
    /// answers an `SSLRequest` with `N` and records the next one, then hangs up.
    async fn first_protocol_codes(sslmode: &str) -> Vec<u32> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let server = tokio::spawn(async move {
            let mut codes = Vec::new();
            let (mut socket, _) = listener.accept().await.expect("accept");
            for _ in 0..2 {
                let mut head = [0u8; 8];
                if socket.read_exact(&mut head).await.is_err() {
                    break;
                }
                let code = u32::from_be_bytes([head[4], head[5], head[6], head[7]]);
                codes.push(code);
                if code != SSL_REQUEST {
                    break;
                }
                socket.write_all(b"N").await.expect("refuse TLS");
            }
            codes
        });
        let mut params = pool_params(port);
        params.sslmode = sslmode.into();
        let mut cfg = Config::new();
        cfg.host("127.0.0.1").port(port).user("u").dbname("d");
        let outcome = connect_client_within(&mut cfg, &params, "d", Duration::from_secs(5)).await;
        assert!(outcome.is_err(), "the fake server never authenticates");
        server.await.expect("server task")
    }

    const SSL_REQUEST: u32 = 80_877_103;
    const STARTUP_V3: u32 = 196_608;

    #[tokio::test]
    async fn prefer_asks_for_tls_and_falls_back_to_plaintext() {
        assert_eq!(
            first_protocol_codes("prefer").await,
            vec![SSL_REQUEST, STARTUP_V3]
        );
    }

    #[tokio::test]
    async fn disable_and_allow_start_in_plaintext() {
        for mode in ["disable", "allow"] {
            assert_eq!(first_protocol_codes(mode).await, vec![STARTUP_V3], "{mode}");
        }
    }

    #[tokio::test]
    async fn require_never_falls_back_to_plaintext() {
        assert_eq!(first_protocol_codes("require").await, vec![SSL_REQUEST]);
    }

    #[tokio::test]
    async fn a_silent_server_fails_the_connection_at_the_deadline() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let mut params = pool_params(port);
        params.sslmode = "disable".into();
        let mut cfg = Config::new();
        cfg.host("127.0.0.1").port(port).user("u").dbname("d");
        let started = std::time::Instant::now();
        let error = connect_client_within(&mut cfg, &params, "d", Duration::from_millis(300))
            .await
            .expect_err("a server that never answers must not hold the run");
        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(error.to_string().contains("no answer within"), "{error}");
        drop(listener);
    }

    #[test]
    fn sslmode_gate_rejects_unknown_modes() {
        for m in ["bogus", "verify-none"] {
            assert!(require_supported_sslmode(m).is_err(), "mode={m}");
        }
    }

    // --- the I-IMMUT statement guard -----------------------------------------

    #[test]
    fn guard_accepts_select_with_show_and_values() {
        for sql in [
            "SELECT 1",
            "SELECT count(*)::int8 FROM \"public\".\"t\"",
            "  select rolname from pg_roles order by 1  ",
            "WITH r AS (SELECT 1) SELECT * FROM r",
            "SHOW server_version",
            "TABLE pg_class",
            "VALUES (1), (2)",
            "SELECT last_value, is_called FROM \"public\".\"s\"",
        ] {
            assert!(guard_read_only(sql).is_ok(), "rejected: {sql}");
        }
    }

    #[test]
    fn guard_accepts_copy_to_stdout_table_form_and_query_form() {
        for sql in [
            // `copy_out_sql`, both shapes, with a column named `delete`.
            "COPY \"public\".\"t\" (\"id\", \"delete\") TO STDOUT (FORMAT binary)",
            "COPY \"public\".\"t\" TO STDOUT (FORMAT binary)",
            "COPY (SELECT * FROM \"ext\".\"cfg\" WHERE tenant = 'a') TO STDOUT (FORMAT binary)",
            // `checksum_sql`, with and without a condition and `ONLY`.
            "COPY (SELECT md5(ROW(t.*)::text) FROM \"public\".\"t\" t) TO STDOUT",
            "COPY (SELECT md5(ROW(t.*)::text) FROM ONLY \"public\".\"t\" t) TO STDOUT",
            "COPY (SELECT md5(ROW(t.*)::text) FROM \"ext\".\"cfg\" t WHERE keep) TO STDOUT",
            "COPY t TO STDOUT",
        ] {
            assert!(guard_read_only(sql).is_ok(), "rejected: {sql}");
        }
    }

    #[test]
    fn guard_rejects_each_denied_statement() {
        for sql in [
            "INSERT INTO t VALUES (1)",
            "UPDATE t SET x = 1",
            "DELETE FROM t",
            "TRUNCATE t",
            "CREATE TEMP TABLE t (x int)",
            "ALTER TABLE t ADD COLUMN x int",
            "DROP TABLE t",
            "SET lock_timeout = 0",
            "BEGIN READ WRITE",
            "CALL p()",
            "DO $$ BEGIN PERFORM 1; END $$",
            "COPY t FROM STDIN",
            "SELECT nextval('s')",
            "SELECT setval('s', 1)",
            "SELECT pg_advisory_lock(1)",
            "SELECT pg_export_snapshot()",
            "WITH d AS (DELETE FROM t RETURNING 1) SELECT 1",
            "MERGE INTO t USING s ON true",
            "REFRESH MATERIALIZED VIEW v",
            "GRANT SELECT ON t TO r",
            "REVOKE SELECT ON t FROM r",
            "COMMENT ON TABLE t IS 'x'",
            "VACUUM t",
            "ANALYZE t",
            "REINDEX TABLE t",
            "CLUSTER t",
            "LOCK TABLE t",
            "RESET ALL",
            "COMMIT",
            "ROLLBACK",
            "PREPARE p AS SELECT 1",
            "START TRANSACTION",
            "LISTEN c",
            "NOTIFY c",
            "UNLISTEN c",
            "DISCARD ALL",
            "IMPORT FOREIGN SCHEMA s FROM SERVER x INTO l",
            "SELECT pg_terminate_backend(1)",
            "SELECT lo_import('/etc/passwd')",
            "SELECT txid_current()",
        ] {
            assert!(guard_read_only(sql).is_err(), "accepted: {sql}");
        }
    }

    /// Each of these passed the old function deny list. Every one is refused
    /// now because it is not on the allowlist — whatever its spelling.
    #[test]
    fn guard_refuses_every_function_outside_the_allowlist() {
        for sql in [
            // Session state: the two-statement write the search_path pin closes.
            "SELECT set_config('default_transaction_read_only', 'off', false)",
            "SELECT pg_catalog.set_config('transaction_read_only', 'off', true)",
            "SELECT pg_notify('c', 'x')",
            "SELECT lo_creat(-1)",
            "SELECT lo_from_bytea(0, '\\x00')",
            "SELECT lo_put(1, 0, '\\x00')",
            "SELECT pg_try_advisory_xact_lock(1)",
            "SELECT pg_advisory_lock_shared(1)",
            "SELECT pg_stat_reset()",
            "SELECT pg_create_logical_replication_slot('s', 'test_decoding')",
            "SELECT * FROM pg_logical_slot_get_changes('s', NULL, NULL)",
            "SELECT pg_rotate_logfile()",
            "SELECT pg_promote()",
            "SELECT dblink_exec('dbname=x', 'DELETE FROM t')",
            // Spellings the server accepts and a word-followed-by-`(` match missed.
            "SELECT nextval ('s')",
            "SELECT nextval/* comment */('s')",
            "SELECT nextval\n('s')",
            "SELECT \"nextval\"('s')",
            "SELECT pg_catalog . set_config('a', 'b', false)",
            "SELECT \"pg_catalog\".set_config('a', 'b', false)",
            "SELECT pg_catalog.\"set_config\"('a', 'b', false)",
            "SELECT app.pg_catalog.md5('x')",
            // An allowed name in someone else's schema is someone else's code.
            "SELECT public.md5('x')",
            "SELECT \"public\".count(*) FROM t",
            "SELECT 1 OPERATOR(public.+) 2",
            // A keyword that is a call once qualified.
            "SELECT pg_catalog.coalesce(1)",
            // An escape string must not swallow the call behind it.
            "SELECT E'\\'' , set_config('a', 'b', false)",
            "SELECT e'\\'' , set_config('a', 'b', false)",
            // Row locks are writes to the locked row.
            "SELECT * FROM t FOR SHARE",
            "SELECT * FROM t FOR KEY SHARE",
            "SELECT * FROM t FOR NO KEY UPDATE",
            // A function inside the query of a `COPY` is checked too.
            "COPY (SELECT set_config('a', 'b', false)) TO STDOUT",
            "COPY (SELECT * FROM t WHERE public.f()) TO STDOUT (FORMAT binary)",
        ] {
            assert!(guard_read_only(sql).is_err(), "accepted: {sql}");
        }
    }

    /// What must keep working: an allowed function in each spelling, and every
    /// keyword or construct that stands before `(` without calling anything.
    #[test]
    fn guard_accepts_allowed_calls_and_parenthesized_syntax() {
        for sql in [
            "SELECT md5('x')",
            "SELECT pg_catalog.md5('x')",
            "SELECT pg_catalog . md5 ('x')",
            "SELECT COUNT(*)::int8 FROM t",
            "SELECT left(n.nspname, 3) <> 'pg_' FROM pg_namespace n",
            "SELECT x::numeric(10, 2), y::pg_catalog.varchar(3) FROM t",
            "SELECT CAST(x AS varchar(3)) FROM t",
            "SELECT u.a FROM unnest(ARRAY[1], ARRAY[2]) AS u(a, b)",
            "SELECT 1 WHERE 1 IN (1, 2) AND EXISTS (SELECT 1) AND NOT (false)",
            "SELECT COALESCE(a, b), NULLIF(a, ''), ROW(a, b) FROM t",
            "SELECT a FROM t ORDER BY (ROW(a)::text) COLLATE \"C\"",
            "SELECT a = ANY ($1) FROM t",
            "SELECT array_agg(DISTINCT (a || b)::text) FROM t",
            "SELECT name FROM (SELECT 1 AS name UNION ALL (SELECT 2)) AS s",
            "WITH r AS (SELECT 1) SELECT * FROM r",
            "SELECT E'it\\'s' AS s, 'a\\' AS t",
            "COPY (SELECT md5(ROW(t.*)::text) FROM \"public\".\"t\" t) TO STDOUT",
            "COPY \"public\".\"t\" (\"id\", \"md5\") TO STDOUT (FORMAT binary)",
            "COPY t (a, b) TO STDOUT (FORMAT binary)",
        ] {
            assert!(guard_read_only(sql).is_ok(), "rejected: {sql}");
        }
    }

    /// The census: every SQL statement written into the source side — the
    /// introspection, the data stream, the fingerprint, the role probe — read
    /// out of the source files themselves and run through the guard, so a
    /// statement added tomorrow that calls a function the allowlist lacks fails
    /// here rather than in a customer's first backup. Format placeholders are
    /// filled with a plain name; the builders that assemble statements at run
    /// time are covered by their own modules' tests.
    #[test]
    fn every_statement_the_source_sends_passes_the_guard() {
        let mut statements = Vec::new();
        for (file, source) in [
            ("connect.rs", include_str!("connect.rs")),
            ("immutability.rs", include_str!("immutability.rs")),
            ("introspect.rs", include_str!("introspect.rs")),
            ("lib.rs", include_str!("lib.rs")),
            ("omit.rs", include_str!("omit.rs")),
            ("source.rs", include_str!("source.rs")),
        ] {
            // The production code only: the tests feed the guard refusals on
            // purpose.
            let code = source.split("\n#[cfg(test)]").next().unwrap_or(source);
            for literal in rust_string_literals(code) {
                let sql = fill_format_placeholders(&literal);
                let head = sql.trim().to_ascii_uppercase();
                let first = head
                    .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                    .next()
                    .unwrap_or_default();
                // A bare keyword is a list entry (`["SELECT", "WITH", …]`),
                // not a statement.
                if ["SELECT", "WITH", "COPY", "SHOW"].contains(&first) && head.len() > first.len() {
                    statements.push((file, sql));
                }
            }
        }
        // A census that finds nothing proves nothing: the extractor must keep
        // seeing the introspection's statements.
        assert!(
            statements.len() >= 50,
            "only {} statements found",
            statements.len()
        );
        let refused: Vec<String> = statements
            .iter()
            .filter(|(_, sql)| guard_read_only(sql).is_err())
            .map(|(file, sql)| format!("{file}: {sql}"))
            .collect();
        assert!(refused.is_empty(), "refused:\n{}", refused.join("\n"));
    }

    /// `{scope}`, `{}` and `{0:?}` become `x`; `{{` and `}}` become braces.
    fn fill_format_placeholders(text: &str) -> String {
        let mut out = String::with_capacity(text.len());
        let mut chars = text.chars().peekable();
        while let Some(c) = chars.next() {
            match c {
                '{' if chars.peek() == Some(&'{') => {
                    chars.next();
                    out.push('{');
                }
                '}' if chars.peek() == Some(&'}') => {
                    chars.next();
                    out.push('}');
                }
                '{' => {
                    for inner in chars.by_ref() {
                        if inner == '}' {
                            break;
                        }
                    }
                    out.push('x');
                }
                _ => out.push(c),
            }
        }
        out
    }

    /// Every string literal of Rust source `code`, escapes resolved — enough
    /// of a lexer for this crate: comments, char literals versus lifetimes,
    /// raw strings and the `\`-newline continuation the SQL is written with.
    fn rust_string_literals(code: &str) -> Vec<String> {
        let chars: Vec<char> = code.chars().collect();
        let mut literals = Vec::new();
        let mut i = 0;
        while i < chars.len() {
            let c = chars[i];
            let next = chars.get(i + 1).copied();
            let starts_token = i == 0 || !(chars[i - 1].is_alphanumeric() || chars[i - 1] == '_');
            if c == '/' && next == Some('/') {
                while i < chars.len() && chars[i] != '\n' {
                    i += 1;
                }
            } else if c == '/' && next == Some('*') {
                i += 2;
                while i + 1 < chars.len() && !(chars[i] == '*' && chars[i + 1] == '/') {
                    i += 1;
                }
                i += 2;
            } else if c == '\'' {
                // `'x'`, `'\n'`, `'\u{1F600}'` — or the lifetime `'a`.
                if next == Some('\\') {
                    i += 3;
                    while i < chars.len() && chars[i] != '\'' {
                        i += 1;
                    }
                    i += 1;
                } else if chars.get(i + 2) == Some(&'\'') {
                    i += 3;
                } else {
                    i += 1;
                }
            } else if c == 'r' && starts_token && matches!(next, Some('"' | '#')) {
                let mut j = i + 1;
                while chars.get(j) == Some(&'#') {
                    j += 1;
                }
                let hashes = j - i - 1;
                if chars.get(j) != Some(&'"') {
                    i += 1;
                    continue;
                }
                let body_start = j + 1;
                let mut k = body_start;
                while k < chars.len() {
                    if chars[k] == '"' && (1..=hashes).all(|h| chars.get(k + h) == Some(&'#')) {
                        break;
                    }
                    k += 1;
                }
                literals.push(chars[body_start..k.min(chars.len())].iter().collect());
                i = k + 1 + hashes;
            } else if c == '"' {
                let mut literal = String::new();
                i += 1;
                while i < chars.len() && chars[i] != '"' {
                    if chars[i] == '\\' {
                        let escaped = chars.get(i + 1).copied().unwrap_or('\\');
                        i += 2;
                        match escaped {
                            '\n' => {
                                while i < chars.len() && chars[i].is_whitespace() {
                                    i += 1;
                                }
                            }
                            'n' => literal.push('\n'),
                            't' => literal.push('\t'),
                            'r' => literal.push('\r'),
                            '0' => literal.push('\0'),
                            'u' => {
                                // `\u{…}`: the code point is never SQL syntax.
                                while i < chars.len() && chars[i] != '}' {
                                    i += 1;
                                }
                                i += 1;
                                literal.push('?');
                            }
                            other => literal.push(other),
                        }
                    } else {
                        literal.push(chars[i]);
                        i += 1;
                    }
                }
                i += 1;
                literals.push(literal);
            } else {
                i += 1;
            }
        }
        literals
    }

    #[test]
    fn guard_rejects_multi_statement() {
        for sql in [
            "SELECT 1; DROP TABLE t",
            "SELECT 1;",
            "COPY (SELECT 1) TO STDOUT; INSERT INTO t VALUES (1)",
        ] {
            assert!(guard_read_only(sql).is_err(), "accepted: {sql}");
        }
    }

    #[test]
    fn guard_ignores_literals_and_comments() {
        // Denied words inside a literal, an identifier or a comment are data,
        // not syntax — refusing them would break legitimate reads.
        for sql in [
            "SELECT 'DROP TABLE x' -- INSERT",
            "SELECT 'it''s a DELETE' AS s",
            "SELECT $q$ TRUNCATE t $q$",
            "SELECT 1 /* UPDATE t SET x = 1 */",
            "SELECT 1 /* nested /* ALTER */ still a comment */",
            "SELECT \"delete\" FROM \"public\".\"insert\"",
            "SELECT * FROM t WHERE name = 'GRANT' AND id = $1",
        ] {
            assert!(guard_read_only(sql).is_ok(), "rejected: {sql}");
        }
        // …and the guard still sees the syntax around them.
        assert!(guard_read_only("SELECT 'ok'; DROP TABLE x").is_err());
        assert!(guard_read_only("/* SELECT */ DROP TABLE x").is_err());
    }

    /// The type is the static half of I-IMMUT, so it is worth a test that fails
    /// when someone adds a write method or an unguarded read to it. A runtime
    /// counter cannot do this: every `ReadOnlyClient` method needs a live
    /// server, so an unguarded one would simply never be exercised here.
    #[test]
    fn read_only_client_has_no_write_methods() {
        let source = include_str!("connect.rs");
        let (_, rest) = source
            .split_once("impl ReadOnlyClient {")
            .expect("the impl block");
        let block = rest.split("\n}\n").next().expect("the end of the block");
        for forbidden in [
            "execute",
            "copy_in",
            "transaction",
            "simple_query",
            "prepare",
            "&Client",
            "&self.inner",
        ] {
            assert!(
                !block.contains(forbidden),
                "ReadOnlyClient exposes {forbidden}"
            );
        }
        // Every statement-taking method guards first.
        let taking_sql = block.matches("sql: &str").count();
        assert_eq!(taking_sql, 4, "methods taking SQL changed");
        assert_eq!(
            block.matches("guard_read_only(sql)?").count(),
            taking_sql,
            "a method takes SQL without calling the guard"
        );
        // The inner client is reached by the guarded methods, by `is_closed`,
        // and by exactly two unguarded statements, each a constant: the
        // hot-backup snapshot `BEGIN` and the `SET temp_file_limit = 0` that
        // forbids temporary files.
        assert_eq!(
            block
                .matches(".query(BEGIN_READ_ONLY_SNAPSHOT, &[])")
                .count(),
            1,
            "the snapshot BEGIN must send its constant and nothing else"
        );
        assert_eq!(
            block
                .matches("self.inner.query(FORBID_TEMP_FILES, &[])")
                .count(),
            1,
            "the temp-file guard must send its constant and nothing else"
        );
        assert_eq!(
            block.matches("self.inner").count(),
            taking_sql + 3,
            "a new path reaches the inner client"
        );
    }

    #[test]
    fn role_probe_query_text_is_read_only() {
        for sql in [ROLE_PROBE_ATTRIBUTES, ROLE_PROBE_GRANTS] {
            assert!(guard_read_only(sql).is_ok(), "rejected the probe: {sql}");
        }
    }

    #[test]
    fn guard_refusal_names_the_statement_head() {
        let error = guard_read_only("DROP TABLE very_important").expect_err("must refuse");
        let text = error.to_string();
        assert!(text.contains("I-IMMUT guard refused"), "{text}");
        for (sql, reason) in [
            ("SELECT 1; SELECT 2", "(more than one statement)"),
            ("DELETE FROM t", "(not a read"),
            ("SELECT * FROM t FOR SHARE", "(SHARE is refused)"),
            (
                "SELECT lower(x) FROM t",
                "(LOWER( is outside the function allowlist)",
            ),
            (
                "SELECT pg_catalog.set_config('a', 'b', false)",
                "(PG_CATALOG.SET_CONFIG( is outside the function allowlist)",
            ),
        ] {
            let text = guard_read_only(sql).expect_err(sql).to_string();
            assert!(text.contains(reason), "{sql}: {text}");
        }
        assert!(text.contains("DROP TABLE very_important"), "{text}");
    }
}
