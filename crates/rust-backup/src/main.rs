#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)
)]
//! rust-backup — CLI entrypoint.
//!
//! Wires the module registry, transport, and session runner together. Module
//! connection params are assembled from typed common flags plus `-P key=value`
//! escapes into a JSON object that each module deserializes — so a new module
//! needs no new common flags (I-MODULAR at the CLI too).
//!
//! CONFIG PRECEDENCE (D10): CLI > env > YAML. clap resolves CLI vs env; the YAML
//! target (matched by module+role in `--config`) is the underlay merged field by
//! field in [`resolve_target`], so a flag left unset falls through to YAML and
//! then to the built-in default.

mod board;

use std::io::IsTerminal;
use std::sync::Arc;
use tracing::Instrument;

use anyhow::{anyhow, Context};
use clap::{Args, Parser, Subcommand, ValueEnum};
use rb_core::config::{Role, ServerConfig, SessionConfig, TargetSpec, TransportConfig};
use rb_core::module::{ModuleRegistry, OverwriteTarget, TargetParams};
use rb_core::progress::Progress;
use rb_core::session;

/// Value parser for every boolean flag that also reads an env var.
///
/// clap's default `bool` parser accepts only "true"/"false", so
/// `RUST_BACKUP_YES=1` — the idiom every unit file and CI job reaches for —
/// aborted with `invalid value '1' for '--yes'` instead of auto-accepting.
/// This accepts the usual truthy/falsey spellings (1/0, y/n, on/off, …).
fn boolish() -> clap::builder::BoolishValueParser {
    clap::builder::BoolishValueParser::new()
}

/// Parse `--relay-max-rate`: decimal megabytes per second (1 MB = 1 000 000
/// bytes), fractions allowed, `0` = unlimited. Returns bytes/second.
fn parse_relay_max_rate(raw: &str) -> std::result::Result<u64, String> {
    let mb: f64 = raw
        .trim()
        .parse()
        .map_err(|_| format!("'{raw}' is not a number of MB/s (e.g. 50 or 2.5)"))?;
    if !mb.is_finite() || mb < 0.0 {
        return Err(format!(
            "'{raw}' must be a finite, non-negative number of MB/s"
        ));
    }
    let bytes = (mb * rb_transport::ratelimit::BYTES_PER_MB as f64).round();
    if bytes > u64::MAX as f64 {
        return Err(format!("'{raw}' MB/s is out of range"));
    }
    if mb > 0.0 && bytes < 1.0 {
        return Err(format!(
            "'{raw}' MB/s is below 1 byte/s; use 0 for unlimited"
        ));
    }
    Ok(bytes as u64)
}

#[derive(Parser)]
#[command(
    name = "rust-backup",
    version,
    about = "Modular streaming source→destination backup over a bore-style tunnel"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
    /// Increase log verbosity (repeatable).
    #[arg(short, long, global = true, action = clap::ArgAction::Count)]
    verbose: u8,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the coordination server.
    Server(ServerArgs),
    /// Run a multi-target session from a YAML config.
    Run {
        #[arg(long, env = "RUST_BACKUP_CONFIG")]
        config: String,
        #[arg(long, env = "RUST_BACKUP_PARALLEL_TARGETS")]
        parallel_targets: Option<usize>,
        #[arg(long, env = "RUST_BACKUP_FAIL_FAST", value_parser = boolish())]
        fail_fast: bool,
    },
    /// Dry-run: analyze a source and print its plan; no transport, no transfer.
    Plan(PlanArgs),
    /// PostgreSQL backup/restore (10+).
    Postgres(TargetArgs),
    /// MongoDB backup/restore (4..=9).
    Mongodb(TargetArgs),
    /// Filesystem backup/restore (POSIX; ownership/perms on Linux).
    Filesystem(TargetArgs),
    /// S3-compatible object storage backup/restore.
    S3(TargetArgs),
}

#[derive(Args)]
struct ServerArgs {
    #[arg(long, env = "RUST_BACKUP_BIND_ADDR", default_value = "0.0.0.0")]
    bind_addr: String,
    #[arg(long, env = "RUST_BACKUP_CONTROL_PORT", default_value_t = 7835)]
    control_port: u16,
    #[arg(long, env = "RUST_BACKUP_SECRET")]
    secret: Option<String>,
    /// Read the shared secret from a file (preferred to --secret).
    #[arg(long, env = "RUST_BACKUP_SECRET_FILE")]
    secret_file: Option<String>,
    /// PEM certificate enabling TLS on the control listener.
    #[arg(long, env = "RUST_BACKUP_TLS_CERT")]
    tls_cert: Option<String>,
    /// PEM private key enabling TLS on the control listener.
    #[arg(long, env = "RUST_BACKUP_TLS_KEY")]
    tls_key: Option<String>,
    #[arg(long, env = "RUST_BACKUP_MAX_CONNS", default_value_t = 256)]
    max_conns: usize,
    /// Enable the UDP/QUIC direct-path brokering.
    // Accept both `--udp` and `--udp=false`: e2e/automation must be able to
    // force relay-only server brokering without relying on an environment var.
    #[arg(
        long,
        env = "RUST_BACKUP_UDP",
        default_value_t = true,
        action = clap::ArgAction::Set,
        num_args = 0..=1,
        default_missing_value = "true",
        value_parser = boolish()
    )]
    udp: bool,
    /// Global cap on relayed traffic in MB/s (decimal, 1 MB = 1 000 000 bytes; fractions allowed). Aggregate across every relayed stream, channel and direction; the direct UDP/QUIC path is never limited. 0 or unset = unlimited.
    #[arg(long = "relay-max-rate", env = "RUST_BACKUP_RELAY_MAX_RATE", value_name = "MB/s", value_parser = parse_relay_max_rate)]
    relay_max_rate: Option<u64>,
}

#[derive(Clone, Copy, ValueEnum)]
enum CliRole {
    Source,
    Destination,
}

impl From<CliRole> for Role {
    fn from(r: CliRole) -> Role {
        match r {
            CliRole::Source => Role::Source,
            CliRole::Destination => Role::Destination,
        }
    }
}

/// Module name accepted by the `plan` dry-run subcommand.
#[derive(Clone, Copy, ValueEnum)]
enum CliModule {
    Postgres,
    Mongodb,
    Filesystem,
    S3,
}

impl CliModule {
    fn name(self) -> &'static str {
        match self {
            CliModule::Postgres => "postgres",
            CliModule::Mongodb => "mongodb",
            CliModule::Filesystem => "filesystem",
            CliModule::S3 => "s3",
        }
    }
}

/// Module connection params, shared by the transfer subcommands and `plan`.
/// Module connection params.
///
/// CREDENTIAL HANDLING: every one of these carries its documented
/// `RUST_BACKUP_<UPPER_SNAKE>` env var, because `/proc/<pid>/cmdline` is
/// world-readable on Linux while `/proc/<pid>/environ` is owner-only — a
/// password, an S3 secret key or a Mongo URI passed as a flag is visible to
/// every local account for as long as the transfer runs.
#[derive(Args, Default)]
struct ModuleParamArgs {
    #[arg(long, env = "RUST_BACKUP_HOST")]
    host: Option<String>,
    #[arg(long, env = "RUST_BACKUP_PORT")]
    port: Option<u16>,
    #[arg(long, env = "RUST_BACKUP_USER")]
    user: Option<String>,
    /// Backend password. Prefer the env var to a flag (see above).
    #[arg(long, env = "RUST_BACKUP_PASSWORD")]
    password: Option<String>,
    #[arg(long, env = "RUST_BACKUP_DATABASE")]
    database: Option<String>,
    #[arg(long, env = "RUST_BACKUP_SSLMODE")]
    sslmode: Option<String>,
    /// mongodb: full connection URI. Prefer the env var to a flag.
    #[arg(long, env = "RUST_BACKUP_URI")]
    uri: Option<String>,
    #[arg(long = "auth-db", env = "RUST_BACKUP_AUTH_DB")]
    auth_db: Option<String>,
    #[arg(long, env = "RUST_BACKUP_ROOT")]
    root: Option<String>,
    #[arg(long, env = "RUST_BACKUP_BUCKET")]
    bucket: Option<String>,
    #[arg(long, env = "RUST_BACKUP_ENDPOINT")]
    endpoint: Option<String>,
    #[arg(long, env = "RUST_BACKUP_REGION")]
    region: Option<String>,
    #[arg(long, env = "RUST_BACKUP_PREFIX")]
    prefix: Option<String>,
    #[arg(long = "access-key", env = "RUST_BACKUP_ACCESS_KEY")]
    access_key: Option<String>,
    /// s3: secret key. Prefer the env var to a flag.
    #[arg(long = "secret-key", env = "RUST_BACKUP_SECRET_KEY")]
    secret_key: Option<String>,
    // No clap `default_value`: one would be folded into the overlay on every run
    // and a YAML `extension_version: default` could never win — exactly the bug
    // `Option<bool>` avoids for the boolean flags below. Absent here means
    // absent from the overlay, and the module's serde default is `source`.
    /// postgres destination: extension version policy (source|default).
    #[arg(
        long = "extension-version",
        env = "RUST_BACKUP_EXTENSION_VERSION",
        value_parser = clap::builder::PossibleValuesParser::new(["source", "default"])
    )]
    extension_version: Option<String>,

    // --- bool module params ---
    //
    // `Option<bool>`, not `bool`: a plain `bool` collapses "flag absent" and
    // "flag given as false" into the same value, so `overlay` could only ever
    // encode `true` and a YAML `overwrite: true` could not be turned off from
    // the CLI or the environment — which is exactly the opposite of the
    // documented CLI > env > YAML precedence. `num_args(0..=1)` +
    // `default_missing_value` keeps the bare `--overwrite` spelling working,
    // and `require_equals` keeps `--overwrite` from swallowing a positional.
    /// postgres: connect as admin (destination).
    #[arg(long, env = "RUST_BACKUP_ADMIN", value_parser = boolish(), num_args = 0..=1, default_missing_value = "true", require_equals = true)]
    admin: Option<bool>,
    /// Destination: replace existing databases, collections or objects.
    #[arg(long, env = "RUST_BACKUP_OVERWRITE", value_parser = boolish(), num_args = 0..=1, default_missing_value = "true", require_equals = true)]
    overwrite: Option<bool>,
    /// s3: use path-style addressing (MinIO).
    #[arg(long = "path-style", env = "RUST_BACKUP_PATH_STYLE", value_parser = boolish(), num_args = 0..=1, default_missing_value = "true", require_equals = true)]
    path_style: Option<bool>,
    /// s3 source: plan from the listing alone — no HeadObject, tag or ACL read per object before the plan; each object's headers travel with its bytes, its tag and ACL checks run as it is read.
    #[arg(long = "listing-only", env = "RUST_BACKUP_LISTING_ONLY", value_parser = boolish(), num_args = 0..=1, default_missing_value = "true", require_equals = true)]
    listing_only: Option<bool>,
    /// filesystem: follow symlinks.
    #[arg(long = "follow-symlinks", env = "RUST_BACKUP_FOLLOW_SYMLINKS", value_parser = boolish(), num_args = 0..=1, default_missing_value = "true", require_equals = true)]
    follow_symlinks: Option<bool>,
    /// filesystem: do NOT preserve ownership (default is to preserve).
    #[arg(
        long = "no-preserve-ownership",
        env = "RUST_BACKUP_NO_PRESERVE_OWNERSHIP",
        value_parser = boolish(),
        num_args = 0..=1,
        default_missing_value = "true",
        require_equals = true
    )]
    no_preserve_ownership: Option<bool>,
    /// filesystem: preserve xattrs.
    #[arg(long = "preserve-xattr", env = "RUST_BACKUP_PRESERVE_XATTR", value_parser = boolish(), num_args = 0..=1, default_missing_value = "true", require_equals = true)]
    preserve_xattr: Option<bool>,
    /// filesystem source: accept access-time updates when O_NOATIME is not permitted (not the file owner and no CAP_FOWNER).
    #[arg(
        long = "allow-atime-updates",
        env = "RUST_BACKUP_ALLOW_ATIME_UPDATES",
        value_parser = boolish(),
        num_args = 0..=1,
        default_missing_value = "true",
        require_equals = true
    )]
    allow_atime_updates: Option<bool>,
    /// both sides: hot backup of an online source, no immutability audit — postgres reads one snapshot; mongodb, filesystem and s3 copy each item as read and skip one that changes meanwhile.
    #[arg(
        long = "hot-backup",
        env = "RUST_BACKUP_HOT_BACKUP",
        value_parser = boolish(),
        num_args = 0..=1,
        default_missing_value = "true",
        require_equals = true
    )]
    hot_backup: Option<bool>,
    /// postgres, mongodb, filesystem source: readers the immutability audit runs at once (1..=64; default 4).
    #[arg(long = "audit-jobs", env = "RUST_BACKUP_AUDIT_JOBS")]
    audit_jobs: Option<u32>,
    /// postgres destination: connections per database the read-back of the restored tables reads with (1..=64; default 4).
    #[arg(long = "verify-jobs", env = "RUST_BACKUP_VERIFY_JOBS")]
    verify_jobs: Option<u32>,
    /// postgres destination: maintenance_work_mem of the restore's sessions, for index builds (e.g. 1GB; default 512MB; `server` keeps the server's).
    #[arg(
        long = "maintenance-work-mem",
        env = "RUST_BACKUP_MAINTENANCE_WORK_MEM"
    )]
    maintenance_work_mem: Option<String>,
    /// postgres destination: work_mem of the restore's sessions, for foreign-key validation and materialized-view refreshes (default 64MB; `server` keeps the server's).
    #[arg(long = "work-mem", env = "RUST_BACKUP_WORK_MEM")]
    work_mem: Option<String>,
    /// postgres source: copy a column as NULL, its values left on the source ([database.]schema.table.column; repeatable or comma-separated). The destination must accept it with --accept-omitted-columns.
    #[arg(
        long = "omit-column",
        env = "RUST_BACKUP_OMIT_COLUMN",
        value_delimiter = ','
    )]
    omit_column: Vec<String>,
    /// postgres destination: accept a plan whose source omitted columns; they are restored as NULL and reported as deviations.
    #[arg(
        long = "accept-omitted-columns",
        env = "RUST_BACKUP_ACCEPT_OMITTED_COLUMNS",
        value_parser = boolish(),
        num_args = 0..=1,
        default_missing_value = "true",
        require_equals = true
    )]
    accept_omitted_columns: Option<bool>,
    /// postgres destination: keep the databases of a restore that was not certified instead of dropping them; each is named in an ERROR line and the run still fails.
    #[arg(
        long = "keep-uncertified",
        env = "RUST_BACKUP_KEEP_UNCERTIFIED",
        value_parser = boolish(),
        num_args = 0..=1,
        default_missing_value = "true",
        require_equals = true
    )]
    keep_uncertified: Option<bool>,
    /// every destination: DANGEROUS — restore best effort and verify nothing: every failure is recorded, the run goes on to its end, nothing written is removed, and a report lists what failed; the run is NOT VERIFIED.
    #[arg(
        long = "dangerous-skip-verify",
        env = "RUST_BACKUP_DANGEROUS_SKIP_VERIFY",
        value_parser = boolish(),
        num_args = 0..=1,
        default_missing_value = "true",
        require_equals = true
    )]
    dangerous_skip_verify: Option<bool>,

    /// Extra module params as key=value (repeatable); overrides typed flags.
    #[arg(short = 'P', long = "param")]
    param: Vec<String>,

    /// YAML config underlay (values not set on the CLI/env come from here).
    #[arg(long, env = "RUST_BACKUP_CONFIG")]
    config: Option<String>,
}

#[derive(Args)]
struct TargetArgs {
    /// Which side to run.
    role: CliRole,

    // --- transport (each optional so a YAML underlay can supply it) ---
    #[arg(long, env = "RUST_BACKUP_TO")]
    to: Option<String>,
    #[arg(long, env = "RUST_BACKUP_CHANNEL")]
    channel: Option<String>,
    #[arg(long, env = "RUST_BACKUP_SECRET")]
    secret: Option<String>,
    /// Read the transport shared secret from a file (preferred to --secret).
    #[arg(long, env = "RUST_BACKUP_SECRET_FILE")]
    secret_file: Option<String>,
    #[arg(long, env = "RUST_BACKUP_CARRIERS")]
    carriers: Option<u32>,
    /// Try the direct UDP/QUIC path (`--udp=false` forces relay-only).
    #[arg(
        long,
        env = "RUST_BACKUP_UDP",
        action = clap::ArgAction::Set,
        num_args = 0..=1,
        default_missing_value = "true",
        value_parser = boolish()
    )]
    udp: Option<bool>,
    /// Disable the direct UDP/QUIC path (relay only). Wins over `--udp`.
    #[arg(long = "no-udp")]
    no_udp: bool,
    #[arg(long, env = "RUST_BACKUP_INSECURE", value_parser = boolish())]
    insecure: bool,
    /// Aggregate payload limit in bytes/second (0/unset means unlimited).
    #[arg(long, env = "RUST_BACKUP_MAX_RATE")]
    max_rate: Option<u64>,
    /// Auto-accept the plan (destination only). Never confirms an overwrite.
    #[arg(long = "yes", env = "RUST_BACKUP_YES", value_parser = boolish())]
    yes: bool,
    /// Destination with --overwrite: confirm the overwrite without a prompt by naming the destination it replaces, exactly as the confirmation shows it (host:port, bucket, root).
    #[arg(long = "confirm-overwrite", env = "RUST_BACKUP_CONFIRM_OVERWRITE")]
    confirm_overwrite: Option<String>,

    #[command(flatten)]
    module: ModuleParamArgs,
}

/// How the destination's operator decides on a plan.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Acceptance {
    /// `--yes`: approve the plan without asking. It never approves an
    /// overwrite, which is confirmed by name.
    auto_accept: bool,
    /// `--confirm-overwrite`: the destination an overwrite was confirmed for
    /// ahead of time.
    confirm_overwrite: Option<String>,
}

impl Acceptance {
    fn of(target: &TargetSpec) -> Self {
        Acceptance {
            auto_accept: target.auto_accept,
            confirm_overwrite: target.confirm_overwrite.clone(),
        }
    }
}

#[derive(Args)]
struct PlanArgs {
    /// Module to analyze.
    module: CliModule,
    #[command(flatten)]
    params: ModuleParamArgs,
}

impl ModuleParamArgs {
    /// The typed flags + `-P` escapes as a JSON object (CLI/env layer only).
    fn overlay(&self) -> anyhow::Result<serde_json::Map<String, serde_json::Value>> {
        use serde_json::{Map, Value};
        let mut m = Map::new();
        let mut put_str = |k: &str, v: &Option<String>| {
            if let Some(s) = v {
                m.insert(k.into(), Value::String(s.clone()));
            }
        };
        put_str("host", &self.host);
        put_str("user", &self.user);
        put_str("password", &self.password);
        put_str("database", &self.database);
        put_str("sslmode", &self.sslmode);
        put_str("uri", &self.uri);
        put_str("auth_db", &self.auth_db);
        put_str("root", &self.root);
        put_str("bucket", &self.bucket);
        put_str("endpoint", &self.endpoint);
        put_str("region", &self.region);
        put_str("prefix", &self.prefix);
        put_str("access_key", &self.access_key);
        put_str("secret_key", &self.secret_key);
        put_str("extension_version", &self.extension_version);
        put_str("maintenance_work_mem", &self.maintenance_work_mem);
        put_str("work_mem", &self.work_mem);
        if let Some(p) = self.port {
            m.insert("port".into(), Value::Number(p.into()));
        }
        if let Some(jobs) = self.audit_jobs {
            m.insert("audit_jobs".into(), Value::Number(jobs.into()));
        }
        if let Some(jobs) = self.verify_jobs {
            m.insert("verify_jobs".into(), Value::Number(jobs.into()));
        }
        // Given at all, the list replaces a YAML one rather than adding to it,
        // like every other module param.
        if !self.omit_column.is_empty() {
            m.insert(
                "omit_columns".into(),
                Value::Array(
                    self.omit_column
                        .iter()
                        .map(|column| Value::String(column.clone()))
                        .collect(),
                ),
            );
        }
        // A bool folds whenever it was actually given, in either direction, so
        // an explicit `false` overrides a YAML `true` like every other field.
        let mut put_bool = |k: &str, v: Option<bool>| {
            if let Some(b) = v {
                m.insert(k.into(), Value::Bool(b));
            }
        };
        put_bool("admin", self.admin);
        put_bool("overwrite", self.overwrite);
        put_bool("path_style", self.path_style);
        put_bool("listing_only", self.listing_only);
        put_bool("follow_symlinks", self.follow_symlinks);
        put_bool("preserve_xattr", self.preserve_xattr);
        put_bool("allow_atime_updates", self.allow_atime_updates);
        put_bool("hot_backup", self.hot_backup);
        put_bool("accept_omitted_columns", self.accept_omitted_columns);
        put_bool("keep_uncertified", self.keep_uncertified);
        put_bool("dangerous_skip_verify", self.dangerous_skip_verify);
        // The switch is spelled in the negative; the parameter is not.
        put_bool(
            "preserve_ownership",
            self.no_preserve_ownership.map(|no| !no),
        );
        // -P key=value overrides (best-effort typed: bool/number/string). A
        // key written with `-`, as the flags are, is the `_` parameter.
        for kv in &self.param {
            let (k, v) = kv
                .split_once('=')
                .ok_or_else(|| anyhow!("-P expects key=value, got '{kv}'"))?;
            m.insert(k.replace('-', "_"), parse_scalar(v));
        }
        Ok(m)
    }

    /// The parameters given by name — the `--config` target's `params:` and
    /// the `-P` escapes — checked against the ones `module` reads, so a
    /// misspelled one stops the run instead of being ignored. The typed flags
    /// and their env vars are not checked: they are shared by every module,
    /// and one a module does not read (`RUST_BACKUP_VERIFY_JOBS` left set for
    /// a mongodb run) is left alone, as before.
    fn check_named(
        &self,
        module: &Arc<dyn rb_core::BackupModule>,
        role: Role,
    ) -> anyhow::Result<()> {
        use serde_json::Value;
        let mut named = match self.underlay(module.name(), role)? {
            Some(TargetSpec {
                params: Value::Object(params),
                ..
            }) => params,
            _ => serde_json::Map::new(),
        };
        for kv in &self.param {
            if let Some((k, _)) = kv.split_once('=') {
                named.insert(k.replace('-', "_"), Value::Null);
            }
        }
        rb_core::config::check_params(module.name(), module.param_names(), &Value::Object(named))
            .map_err(anyhow::Error::new)
    }

    /// The YAML target this invocation sits on top of, if any.
    fn underlay(&self, module: &str, role: Role) -> anyhow::Result<Option<TargetSpec>> {
        let Some(path) = &self.config else {
            return Ok(None);
        };
        let cfg = SessionConfig::from_path(path).map_err(anyhow::Error::new)?;
        Ok(cfg
            .targets
            .into_iter()
            .find(|t| t.module == module && t.role == role))
    }
}

/// Merge the YAML underlay params with the CLI/env overlay (overlay wins per key).
fn merge_params(
    underlay: Option<&serde_json::Value>,
    overlay: serde_json::Map<String, serde_json::Value>,
) -> TargetParams {
    use serde_json::Value;
    let mut base = match underlay {
        Some(Value::Object(o)) => o.clone(),
        _ => serde_json::Map::new(),
    };
    for (k, v) in overlay {
        base.insert(k, v);
    }
    TargetParams(Value::Object(base))
}

/// Resolve transport + params + accept policy for one CLI target.
fn resolve_target(
    a: &TargetArgs,
    module: &str,
    role: Role,
) -> anyhow::Result<(TransportConfig, TargetParams, Acceptance)> {
    let underlay = a.module.underlay(module, role)?;
    let mut transport = underlay
        .as_ref()
        .map(|t| t.transport.clone())
        .unwrap_or_default();

    if let Some(to) = &a.to {
        transport.to = to.clone();
    }
    if let Some(channel) = &a.channel {
        transport.channel = channel.clone();
    }
    if a.secret.is_some() && a.secret_file.is_some() {
        return Err(config_error(
            "--secret and --secret-file are mutually exclusive",
        ));
    }
    if let Some(secret) = &a.secret {
        transport.secret = Some(secret.clone());
    }
    if let Some(path) = &a.secret_file {
        transport.secret = Some(read_secret_file(path)?);
    }
    if let Some(carriers) = a.carriers {
        transport.carriers = carriers;
    }
    // `--udp[=BOOL]`/`RUST_BACKUP_UDP` is the documented switch; `--no-udp` is
    // its explicit negation and wins, so a unit file can set the env var and a
    // one-off invocation can still force relay-only.
    if let Some(udp) = a.udp {
        transport.udp = udp;
    }
    if a.no_udp {
        transport.udp = false;
    }
    if a.insecure {
        transport.insecure = true;
    }
    if a.max_rate.is_some() {
        transport.max_rate = a.max_rate.filter(|rate| *rate > 0);
    }

    if transport.to.is_empty() {
        return Err(config_error("--to is required (or set it in --config)"));
    }
    if transport.channel.is_empty() {
        return Err(config_error(
            "--channel is required (or set it in --config)",
        ));
    }
    if !(1..=32).contains(&transport.carriers) {
        return Err(config_error(format!(
            "carriers={} is outside the supported range 1..=32",
            transport.carriers
        )));
    }

    let params = merge_params(underlay.as_ref().map(|t| &t.params), a.module.overlay()?);
    let acceptance = Acceptance {
        auto_accept: a.yes || underlay.as_ref().is_some_and(|t| t.auto_accept),
        confirm_overwrite: a
            .confirm_overwrite
            .clone()
            .or_else(|| underlay.as_ref().and_then(|t| t.confirm_overwrite.clone())),
    };
    Ok((transport, params, acceptance))
}

/// Type a `-P key=value` escape.
///
/// The integer coercion exists for numeric module params (`port`), but it used
/// to swallow every digit-only string: `-P password=123456` reached the module
/// as a JSON number and failed with "invalid type: integer, expected a
/// string", and `-P database=007` was silently rewritten to `7`. So:
///
/// * a value in double quotes is always a string (the explicit escape),
/// * a bare integer is a number only when it round-trips exactly,
/// * everything else stays a string.
fn parse_scalar(v: &str) -> serde_json::Value {
    use serde_json::Value;
    if let Some(quoted) = v
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
        .filter(|_| v.len() >= 2)
    {
        return Value::String(quoted.to_string());
    }
    match v {
        "true" => Value::Bool(true),
        "false" => Value::Bool(false),
        _ => match v.parse::<i64>() {
            // `"007".parse()` succeeds as 7 and `"+7"` as 7; neither renders
            // back to what the operator typed, so neither is a number here.
            Ok(n) if n.to_string() == v => Value::Number(n.into()),
            _ => Value::String(v.to_string()),
        },
    }
}

fn build_registry() -> ModuleRegistry {
    let mut reg = ModuleRegistry::new();
    reg.register(rb_postgres::module());
    reg.register(rb_mongodb::module());
    reg.register(rb_filesystem::module());
    reg.register(rb_s3::module());
    reg
}

#[tokio::main]
async fn main() {
    if let Err(error) = run_main().await {
        eprintln!("{error:#}");
        std::process::exit(exit_code(&error));
    }
}

async fn run_main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    init_tracing(cli.verbose);
    let registry = build_registry();

    // An operator interrupt has to unwind the run, not kill the process where it
    // stands. SIGINT's default disposition terminates immediately, so no `Drop`
    // ran: the destination's active file — the one item that is genuinely
    // mid-write — was left at its final path, the length of however many bytes
    // had arrived, indistinguishable from a complete file. `select!` drops the
    // losing branch, so cancelling here runs `ActiveFile::drop` and removes it.
    //
    // A `SIGKILL` still denies every cleanup by definition; that case is covered
    // separately by refusing a dirty destination on the next run.
    let run = dispatch(cli.cmd, &registry);
    tokio::pin!(run);
    let signal = tokio::select! {
        biased;
        signal = shutdown_signal() => signal,
        result = &mut run => return result,
    };
    // A restore in flight is not dropped: it is told to stop, and given a
    // bounded time to remove what it created (a half-restored database or
    // collection has no file-level guard to do that for it).
    rb_core::interrupt::request(signal);
    // A best-effort restore (`--dangerous-skip-verify`) is stopped the same
    // way, but removes nothing it wrote.
    let in_flight = rb_core::interrupt::restores_in_flight();
    let keeping = rb_core::interrupt::restores_keeping().min(in_flight);
    let cleaned = if in_flight == 0 {
        true
    } else {
        if keeping == in_flight {
            tracing::warn!(
                "interrupted by {signal}: stopping the best-effort restore \
                 (--dangerous-skip-verify), which removes nothing it wrote (up to {} s; \
                 interrupt again to exit immediately)",
                INTERRUPT_GRACE.as_secs()
            );
        } else {
            tracing::warn!(
                "interrupted by {signal}: removing the partial restore (up to {} s; \
                 interrupt again to exit immediately)",
                INTERRUPT_GRACE.as_secs()
            );
        }
        tokio::select! {
            biased;
            _ = shutdown_signal() => false,
            _ = tokio::time::sleep(INTERRUPT_GRACE) => false,
            _ = async { tokio::select! {
                _ = &mut run => {},
                _ = rb_core::interrupt::restores_settled() => {},
            } } => true,
        }
    };
    if cleaned {
        Err(interrupted_error(signal, in_flight, keeping))
    } else {
        Err(anyhow!(
            "interrupted by {signal}: the run was aborted before the destination finished \
             removing its partial restore. Nothing incomplete is ever certified — no VERIFIED \
             line was printed — but the destination may hold an incomplete copy: remove it \
             (or re-run with --overwrite) before trusting it."
        ))
    }
}

/// The error of a run interrupted while `in_flight` restores were applying,
/// `keeping` of them best effort (`--dangerous-skip-verify`), once every
/// restore has settled.
fn interrupted_error(signal: &str, in_flight: usize, keeping: usize) -> anyhow::Error {
    if keeping == 0 {
        anyhow!(
            "interrupted by {signal}: the run was aborted before completion. \
             Nothing incomplete is ever certified — no VERIFIED line was printed — \
             and what the destination had partially restored was removed. Re-run the transfer."
        )
    } else if keeping >= in_flight {
        anyhow!(
            "interrupted by {signal}: the run was aborted before completion. \
             Nothing was certified, and the best-effort restore (--dangerous-skip-verify) \
             removed nothing it wrote: the destination keeps an INCOMPLETE copy, and the \
             report above says what failed. Re-run the transfer to complete it."
        )
    } else {
        anyhow!(
            "interrupted by {signal}: the run was aborted before completion. \
             Nothing incomplete is ever certified — no VERIFIED line was printed. What the \
             destinations had partially restored was removed, except by the {keeping} \
             best-effort restore(s) (--dangerous-skip-verify), which keep an INCOMPLETE copy. \
             Re-run the transfer."
        )
    }
}

/// How long an interrupted restore may spend removing what it created.
const INTERRUPT_GRACE: std::time::Duration = std::time::Duration::from_secs(30);

/// Resolve on the first `SIGINT`/`SIGTERM`, naming the one that arrived.
///
/// A failure to install either handler must not take the process down: the run
/// is still perfectly valid, it simply loses the graceful-interrupt path, so the
/// arm stays pending instead.
async fn shutdown_signal() -> &'static str {
    use tokio::signal::unix::{signal, SignalKind};

    match (
        signal(SignalKind::interrupt()),
        signal(SignalKind::terminate()),
    ) {
        (Ok(mut interrupt), Ok(mut terminate)) => tokio::select! {
            _ = interrupt.recv() => "SIGINT",
            _ = terminate.recv() => "SIGTERM",
        },
        (Ok(mut interrupt), Err(error)) => {
            tracing::warn!(%error, "cannot handle SIGTERM; only SIGINT will be graceful");
            interrupt.recv().await;
            "SIGINT"
        }
        (Err(error), Ok(mut terminate)) => {
            tracing::warn!(%error, "cannot handle SIGINT; only SIGTERM will be graceful");
            terminate.recv().await;
            "SIGTERM"
        }
        (Err(error), Err(_)) => {
            tracing::warn!(%error, "cannot install signal handlers; an interrupt will kill the \
                 process outright and the destination's active item will be left behind");
            std::future::pending().await
        }
    }
}

async fn dispatch(cmd: Cmd, registry: &ModuleRegistry) -> anyhow::Result<()> {
    match cmd {
        Cmd::Server(a) => {
            if a.secret.is_some() && a.secret_file.is_some() {
                return Err(config_error(
                    "--secret and --secret-file are mutually exclusive",
                ));
            }
            let server_secret = if let Some(secret) = a.secret {
                Some(secret)
            } else if let Some(path) = a.secret_file {
                Some(read_secret_file(&path)?)
            } else {
                None
            };
            let cfg = ServerConfig {
                bind_addr: a.bind_addr,
                control_port: a.control_port,
                secret: server_secret,
                tls_cert: a.tls_cert,
                tls_key: a.tls_key,
                max_conns: a.max_conns,
                udp: a.udp,
                relay_max_rate: a.relay_max_rate.filter(|rate| *rate > 0),
            };
            rb_transport::run_server(&cfg)
                .await
                .context("coordination server")?;
            Ok(())
        }
        Cmd::Run {
            config,
            parallel_targets,
            fail_fast,
        } => run_session(registry, &config, parallel_targets, fail_fast).await,
        Cmd::Plan(a) => print_plan(registry, &a).await,
        Cmd::Postgres(a) => run_target(registry, "postgres", &a).await,
        Cmd::Mongodb(a) => run_target(registry, "mongodb", &a).await,
        Cmd::Filesystem(a) => run_target(registry, "filesystem", &a).await,
        Cmd::S3(a) => run_target(registry, "s3", &a).await,
    }
}

/// Stable shell-facing error codes. Keep this independent from stderr wording.
fn exit_code(error: &anyhow::Error) -> i32 {
    if let Some(typed) = error.downcast_ref::<rb_core::BackupError>() {
        return exit_code_backup(typed);
    }
    // Fallback only for errors that genuinely originate outside rb-core (clap,
    // filesystem config reads, or a transport library before it is phase-wrapped).
    // Only the phase tags `BackupError::Phase` really renders (`[{phase:?}]`)
    // plus the non-rb-core wordings are matched here. The old list also tested
    // for `[Config]`, `[Preflight]`, `[PlanRejected]` and `[SourceMutated]`,
    // none of which any `Display` impl can produce — those variants render as
    // "configuration error:", "preflight failed:", "plan rejected:" and
    // "SOURCE-IMMUTABILITY VIOLATION:", and all of them reach the typed path
    // above anyway.
    let text = format!("{error:#}");
    if text.contains("unknown module") || text.contains("--to is required") {
        2
    } else if text.contains("[Verify]") || text.contains("[Apply]") {
        5
    } else if text.contains("[Connect]") || text.contains("transport:") {
        7
    } else {
        1
    }
}

fn exit_code_backup(error: &rb_core::BackupError) -> i32 {
    use rb_core::BackupError::{Config, Integrity, Phase, PlanRejected, Preflight, SourceMutated};
    match error {
        Config(_) => 2,
        Preflight(_) => 3,
        PlanRejected(_) => 4,
        Integrity(_)
        | Phase {
            phase: rb_core::Phase::Apply | rb_core::Phase::Verify,
            ..
        } => 5,
        SourceMutated(_) => 6,
        Phase {
            phase: rb_core::Phase::Connect,
            ..
        } => 7,
        _ => 1,
    }
}

/// A mistake in the operator's configuration: exit code 2 ("fix the command or
/// the file"), the code `docs/usage/11-codici-uscita.md` promises for it. Typed
/// rather than left to [`exit_code`]'s text fallback, which knows only a few
/// wordings: an untyped `anyhow!` here exited 1, the code of an unclassified
/// failure, and a script could not tell a typo from a crash.
fn config_error(message: impl Into<String>) -> anyhow::Error {
    anyhow::Error::new(rb_core::BackupError::Config(message.into()))
}

fn read_secret_file(path: &str) -> anyhow::Result<String> {
    let value = std::fs::read_to_string(path)
        .map_err(|e| config_error(format!("failed to read secret file {path}: {e}")))?;
    let value = value.trim_end_matches(['\r', '\n']).to_string();
    if value.is_empty() {
        return Err(config_error(format!("secret file {path} is empty")));
    }
    Ok(value)
}

/// Run one target from CLI args.
async fn run_target(reg: &ModuleRegistry, module: &str, a: &TargetArgs) -> anyhow::Result<()> {
    let m = reg
        .get(module)
        .ok_or_else(|| anyhow!("unknown module '{module}'"))?;
    let role: Role = a.role.into();
    a.module.check_named(&m, role)?;
    let (transport, params, acceptance) = resolve_target(a, module, role)?;
    execute(
        &m,
        role,
        &transport,
        &params,
        &acceptance,
        Progress::default(),
    )
    .await
    .map(drop)
}

/// `plan` dry-run: open the source read-only, analyze, print the plan. No
/// transport is established and nothing is transferred; the source is only read.
async fn print_plan(reg: &ModuleRegistry, a: &PlanArgs) -> anyhow::Result<()> {
    let module = a.module.name();
    let m = reg
        .get(module)
        .ok_or_else(|| anyhow!("unknown module '{module}'"))?;
    a.params.check_named(&m, Role::Source)?;
    let underlay = a.params.underlay(module, Role::Source)?;
    let params = merge_params(underlay.as_ref().map(|t| &t.params), a.params.overlay()?);
    refuse_unsupported_hot_backup(&m, &params)?;
    let src = m.open_source(&params).await.map_err(anyhow::Error::new)?;
    // A source larger than one plan is shown as the run would cut it: every
    // segment's plan, each refused exactly as the run would refuse it. A
    // progressive source prints each segment as its listing cuts it.
    match src.begin_progressive().await.map_err(anyhow::Error::new)? {
        Some(rb_core::module::ProgressiveStart::Segmented) => {
            println!(
                "Segmented run: segments of at most {} items, cut while the source is listed, \
                 each planned, transferred and verified in turn\n",
                rb_core::module::segment_items()
            );
            while let Some(cut) = src.next_segment().await.map_err(anyhow::Error::new)? {
                let plan = src
                    .analyze_segment(cut.index)
                    .await
                    .map_err(anyhow::Error::new)?;
                rb_core::channel::validate_plan_bounds(&plan).map_err(anyhow::Error::new)?;
                let count = if cut.last {
                    cut.index.saturating_add(1)
                } else {
                    0
                };
                println!(
                    "Segment {} ({} items listed so far)\n{}",
                    rb_core::plan::position(cut.index, count),
                    cut.items_through,
                    plan.render()
                );
                if cut.last {
                    println!(
                        "Segmented run: {} items, {} in {} segments",
                        cut.items_through,
                        rb_core::plan::human_bytes(cut.bytes_through),
                        count
                    );
                }
            }
            return Ok(());
        }
        Some(rb_core::module::ProgressiveStart::Single) => {
            let plan = src.analyze().await.map_err(anyhow::Error::new)?;
            rb_core::channel::validate_plan_bounds(&plan).map_err(anyhow::Error::new)?;
            println!("{}", plan.render());
            return Ok(());
        }
        None => {}
    }
    let layout = src.segment_layout().await.map_err(anyhow::Error::new)?;
    if let Some(layout) = layout.filter(|layout| layout.segments > 1) {
        println!(
            "Segmented run: {} items, {} in {} segments of at most {} items, each planned, \
             transferred and verified in turn\n",
            layout.items,
            rb_core::plan::human_bytes(layout.bytes),
            layout.segments,
            rb_core::module::segment_items()
        );
        for index in 0..layout.segments {
            let plan = src
                .analyze_segment(index)
                .await
                .map_err(anyhow::Error::new)?;
            rb_core::channel::validate_plan_bounds(&plan).map_err(anyhow::Error::new)?;
            println!(
                "Segment {}/{}\n{}",
                u64::from(index) + 1,
                layout.segments,
                plan.render()
            );
        }
        return Ok(());
    }
    let plan = src.analyze().await.map_err(anyhow::Error::new)?;
    // The dry-run has to refuse exactly what a transfer would refuse, or its
    // whole point is lost: a plan past the item ceiling must be named here, in
    // seconds, and not once the run is already under way.
    rb_core::channel::validate_plan_bounds(&plan).map_err(anyhow::Error::new)?;
    println!("{}", plan.render());
    Ok(())
}

/// Run a multi-target session from YAML.
async fn run_session(
    reg: &ModuleRegistry,
    path: &str,
    requested_parallel: Option<usize>,
    requested_fail_fast: bool,
) -> anyhow::Result<()> {
    let mut cfg = SessionConfig::from_path(path).map_err(anyhow::Error::new)?;
    if cfg.server.is_some() {
        return Err(config_error(
            "`run --config` does not start `server:`; start `rust-backup server` separately",
        ));
    }
    // Refused before the first target starts: found at its turn, a bad later
    // target stopped a session whose earlier targets had already run — and, in
    // a parallel session, aborted the transfers still in flight.
    for (i, target) in cfg.targets.iter().enumerate() {
        let module = reg
            .get(&target.module)
            .ok_or_else(|| anyhow!("target {i}: unknown module '{}'", target.module))?;
        rb_core::config::check_params(module.name(), module.param_names(), &target.params)
            .map_err(anyhow::Error::new)
            .with_context(|| format!("target {i} ({}/{:?})", target.module, target.role))?;
        refuse_unsupported_hot_backup(&module, &TargetParams(target.params.clone()))
            .with_context(|| format!("target {i} ({}/{:?})", target.module, target.role))?;
    }
    if let Some(parallel) = requested_parallel {
        cfg.parallel_targets = parallel.max(1);
    }
    if requested_fail_fast {
        cfg.fail_fast = true;
    }
    if let Some(warning) =
        board::SessionBoard::new(&cfg.targets, cfg.parallel_targets.max(1)).slot_warning()
    {
        tracing::warn!("{warning}");
    }
    run_session_targets(reg, &cfg).await
}

/// Run the session's targets, `parallel_targets` at a time (one: in the order
/// written). A failed target never interrupts another one: a transfer in
/// flight runs to its own end — a restore stopped halfway is worse than either
/// outcome — and without `fail_fast` every target is tried. `fail_fast` only
/// stops starting the targets still waiting, which are then reported as not
/// started.
async fn run_session_targets(reg: &ModuleRegistry, cfg: &SessionConfig) -> anyhow::Result<()> {
    let parallel = cfg.parallel_targets.max(1);
    let board = board::SessionBoard::new(&cfg.targets, parallel);
    // One target at a time logs its own progress; the board adds nothing until
    // several run at once.
    let monitor = (parallel > 1).then(|| board.spawn_monitor());
    let outcome = schedule(
        cfg.targets.len(),
        parallel,
        cfg.fail_fast,
        &board,
        |i| {
            let target = cfg.targets[i].clone();
            let module = reg.get(&target.module);
            let progress = board.progress(i);
            async move {
                let module = module.ok_or_else(|| anyhow!("unknown module '{}'", target.module))?;
                let params = TargetParams(target.params.clone());
                tracing::info!(target = i, module = %target.module, role = ?target.role, "session target");
                execute(
                    &module,
                    target.role,
                    &target.transport,
                    &params,
                    &Acceptance::of(&target),
                    progress,
                )
                .await
                .with_context(|| format!("target {i} ({}/{:?})", target.module, target.role))
            }
        },
    )
    .await;
    if let Some(monitor) = monitor {
        monitor.abort();
    }
    if cfg.targets.len() > 1 {
        tracing::info!("{}", board.status());
    }
    session_result(outcome)
}

/// How a run that reached its end ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    /// The copy was verified (a hot backup's included).
    Verified,
    /// Restored best effort (`--dangerous-skip-verify`): nothing verified.
    Unverified,
}

impl Verdict {
    /// The `status=` of the run's last line.
    fn status(self) -> &'static str {
        match self {
            Verdict::Verified => "verified",
            Verdict::Unverified => "unverified",
        }
    }
}

/// What a session did with its targets.
#[derive(Debug, Default)]
struct SessionOutcome {
    /// Every failure, in the order the targets ended.
    errors: Vec<anyhow::Error>,
    /// Targets never started because an earlier one failed under `fail_fast`.
    not_started: Vec<usize>,
}

/// Run targets `0..count` in order, at most `parallel` at a time, each through
/// `run`. Every target that starts runs to its end: a failure is recorded,
/// never propagated to the others. Under `fail_fast` the first failure stops
/// the targets not started yet; they are marked so on the board.
async fn schedule<F, Fut>(
    count: usize,
    parallel: usize,
    fail_fast: bool,
    board: &board::SessionBoard,
    run: F,
) -> SessionOutcome
where
    F: Fn(usize) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<Verdict>> + Send + 'static,
{
    use tokio::task::JoinSet;
    let mut running = JoinSet::new();
    let mut indices = std::collections::HashMap::new();
    let mut next = 0;
    let mut stop = false;
    let mut outcome = SessionOutcome::default();
    loop {
        while !stop && running.len() < parallel.max(1) && next < count {
            board.set_state(next, board::TargetState::Running);
            let handle = running.spawn(run(next));
            indices.insert(handle.id(), next);
            next += 1;
        }
        let Some(joined) = running.join_next_with_id().await else {
            break;
        };
        let (index, result) = match joined {
            Ok((id, result)) => (indices.remove(&id), result),
            // A panic inside one target: that target failed, nothing else.
            Err(error) => {
                let index = indices.remove(&error.id());
                let label = index.map_or_else(String::new, |i| format!("target {i}: "));
                (index, Err(anyhow!("{label}target task failed: {error}")))
            }
        };
        let state = match result {
            Ok(Verdict::Verified) => board::TargetState::Verified,
            Ok(Verdict::Unverified) => board::TargetState::Unverified,
            Err(_) => board::TargetState::Failed,
        };
        if let Some(index) = index {
            board.set_state(index, state);
        }
        if let Err(error) = result {
            outcome.errors.push(error);
            if fail_fast && !stop {
                stop = true;
                for waiting in next..count {
                    board.set_state(waiting, board::TargetState::NotStarted);
                }
                if next < count {
                    tracing::warn!(
                        running = running.len(),
                        not_started = count - next,
                        "fail_fast: a target failed — the targets not started yet will not \
                         start; those already running continue to their end"
                    );
                }
            }
        }
    }
    // Marked on the board when `fail_fast` stopped them.
    outcome.not_started = (next..count).collect();
    outcome
}

/// The session's exit: success when every target succeeded, otherwise the most
/// severe failure, naming every failed and every not-started target.
fn session_result(outcome: SessionOutcome) -> anyhow::Result<()> {
    let SessionOutcome {
        errors,
        not_started,
    } = outcome;
    if errors.is_empty() {
        return Ok(());
    }
    let not_started = (!not_started.is_empty()).then(|| {
        format!(
            "fail_fast: {} target(s) not started ({})",
            not_started.len(),
            not_started
                .iter()
                .map(|i| format!("target {i}"))
                .collect::<Vec<_>>()
                .join(", ")
        )
    });
    // Preserve a TYPED error. Collapsing the failures into a formatted string
    // lost both the exit-code classification (`downcast_ref::<BackupError>`
    // survives `context`, a fresh `anyhow!` does not) and every cause below the
    // outermost layer, so an immutability violation in a parallel session
    // reported exit 1 and no reason at all.
    let total = errors.len();
    if total == 1 {
        let worst = most_severe(errors);
        return Err(match not_started {
            Some(line) => worst.context(line),
            None => worst,
        });
    }
    // Every failure is named: a summary that showed only the most severe one
    // hid, say, a filesystem target that never paired behind a postgres
    // verify error.
    let listed: Vec<String> = errors
        .iter()
        .map(|error| format!("  - {error:#}"))
        .collect();
    let worst = most_severe(errors);
    Err(worst.context(format!(
        "{total} target(s) failed:\n{}{}\nthe exit code is the most severe one's",
        listed.join("\n"),
        not_started
            .map(|line| format!("\n{line}"))
            .unwrap_or_default()
    )))
}

/// The failure a session should be judged by: the one whose exit code is the
/// most severe, ties broken by arrival order.
fn most_severe(errors: Vec<anyhow::Error>) -> anyhow::Error {
    let mut ranked: Vec<(usize, anyhow::Error)> = errors
        .into_iter()
        .map(|error| (severity_rank(exit_code(&error)), error))
        .collect();
    ranked.sort_by_key(|(rank, _)| std::cmp::Reverse(*rank));
    ranked
        .into_iter()
        .next()
        .map(|(_, error)| error)
        .unwrap_or_else(|| anyhow!("session target failed"))
}

/// Ordering over the shell-facing exit codes, worst first. Source mutation
/// outranks everything: it is the invariant the tool exists to protect.
fn severity_rank(code: i32) -> usize {
    match code {
        6 => 7, // source mutated
        5 => 6, // apply/verify/integrity
        3 => 5, // preflight
        4 => 4, // plan rejected
        7 => 3, // connect
        2 => 2, // config
        _ => 1,
    }
}

/// How often a running transfer logs its progress line (I-OBSERV).
const PROGRESS_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);

/// How often the reporter looks at the stage between two lines, so "N in this
/// stage" is measured from the stage change rather than from the next line.
const STAGE_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(250);

/// Periodic progress reporter. Each line names the stage the run is in (see
/// `rb_core::progress::Stage`), its own counters, how long that stage has run,
/// and the rate over the last interval rather than since the start — an
/// average keeps falling through minutes of index builds and read-back, which
/// reads as a stalled transfer. Aborted with its guard when the run ends, so a
/// finished run never keeps logging.
struct ProgressReporter {
    task: tokio::task::JoinHandle<()>,
    progress: Progress,
    label: String,
    started: std::time::Instant,
}

impl ProgressReporter {
    fn spawn(progress: Progress, label: String) -> Self {
        let started = std::time::Instant::now();
        // Emit the initial snapshot synchronously. A very small transfer can
        // otherwise finish and drop the reporter before its spawned task is
        // first scheduled, leaving that target with no progress record.
        let first = progress.snapshot();
        let mut state = rb_core::progress::Ticker::new(&first, started);
        tracing::info!(target_label = %label, "{}", state.line(&first, started));
        let task_progress = progress.clone();
        let task_label = label.clone();
        let task = tokio::spawn(async move {
            let mut poll = tokio::time::interval_at(
                tokio::time::Instant::now() + STAGE_POLL_INTERVAL,
                STAGE_POLL_INTERVAL,
            );
            let mut next_line = std::time::Instant::now() + PROGRESS_INTERVAL;
            loop {
                poll.tick().await;
                let now = std::time::Instant::now();
                let snapshot = task_progress.snapshot();
                // A prompt is open: a line every few seconds would scroll it
                // away, and the operator would not see what is asked.
                let prompting = snapshot.stage == rb_core::progress::Stage::Confirming;
                if now < next_line || prompting {
                    if prompting {
                        next_line = now + PROGRESS_INTERVAL;
                    }
                    state.observe(&snapshot, now);
                    continue;
                }
                next_line += PROGRESS_INTERVAL;
                let line = state.line(&snapshot, now);
                tracing::info!(target_label = %task_label, "{line}");
            }
        });
        ProgressReporter {
            task,
            progress,
            label,
            started,
        }
    }

    fn finish(&mut self, result: &anyhow::Result<Verdict>) {
        self.task.abort();
        let failure = result.as_ref().err();
        let succeeded = failure.is_none();
        if succeeded {
            self.progress.complete();
        }
        let elapsed = self.started.elapsed().as_secs_f64();
        let took = rb_core::progress::human_duration(elapsed);
        let summary = self.progress.line(elapsed);
        let line = if succeeded {
            format!("done: {summary} average, {took} in total")
        } else {
            let reason = failure
                .map(|error| format!("{error:#}"))
                .unwrap_or_default();
            format!(
                "failed during {} after {took}: {reason} ({summary} average)",
                self.progress.stage().label()
            )
        };
        let status = match result {
            Ok(verdict) => verdict.status(),
            Err(_) => "failed",
        };
        tracing::info!(target_label = %self.label, status, "{line}");
    }
}

impl Drop for ProgressReporter {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Connect the transport for `role` and drive the session.
/// Reduce `transport.carriers` to the module's declared maximum, logging once
/// when that changes the requested value.
fn clamp_carriers(
    module: &Arc<dyn rb_core::BackupModule>,
    transport: &TransportConfig,
) -> TransportConfig {
    let capped = transport.carriers.min(module.max_carriers()).max(1);
    if capped != transport.carriers {
        tracing::info!(
            module = module.name(),
            requested = transport.carriers,
            carriers = capped,
            "module supports fewer data carriers than requested"
        );
    }
    let mut transport = transport.clone();
    transport.carriers = capped;
    transport
}

/// `hot_backup` is a promise only a module that can read a consistent snapshot
/// of an online source keeps. Every other module ignores unknown params, so
/// without this refusal `--hot-backup` would run a cold copy of a live backend
/// and fail its immutability audit at the end of the transfer — or, on the
/// destination, accept nothing it was asked to accept.
fn refuse_unsupported_hot_backup(
    module: &Arc<dyn rb_core::BackupModule>,
    params: &TargetParams,
) -> anyhow::Result<()> {
    let requested = params
        .0
        .get("hot_backup")
        .and_then(serde_json::Value::as_bool)
        == Some(true);
    if requested && !module.supports_hot_backup() {
        return Err(anyhow::Error::new(rb_core::BackupError::Config(format!(
            "--hot-backup is not supported by the {} module: it cannot read a consistent \
             snapshot of an online source",
            module.name()
        ))));
    }
    Ok(())
}

async fn execute(
    module: &Arc<dyn rb_core::BackupModule>,
    role: Role,
    transport: &TransportConfig,
    params: &TargetParams,
    acceptance: &Acceptance,
    progress: Progress,
) -> anyhow::Result<Verdict> {
    refuse_unsupported_hot_backup(module, params)?;
    note_destination_only(role, params);
    // Clamp the requested carrier count by what THIS module can restore before
    // the transport opens anything. The destination also enforces its own cap
    // during negotiation, but a module's declared capability must be honoured
    // on the side that owns the module handle instead of being dead metadata.
    let transport = &clamp_carriers(module, transport);
    let mut reporter = ProgressReporter::spawn(
        progress.clone(),
        format!("{}/{:?} channel={}", module.name(), role, transport.channel),
    );
    let result: anyhow::Result<Verdict> = async {
        match role {
            Role::Source => {
                let src = module
                    .open_source(params)
                    .await
                    .map_err(anyhow::Error::new)?;
                // Before the transport opens: a source whose backend cannot
                // be reached must not register the channel and draw the
                // destination into a run that cannot start.
                probe_backend(module.name(), role, src.probe()).await?;
                let ch = rb_transport::connect_source(transport).await.map_err(|e| {
                    anyhow::Error::new(rb_core::BackupError::phase_src(
                        rb_core::Phase::Connect,
                        "connect source transport",
                        e,
                    ))
                })?;
                let outcome =
                    session::run_source_limited(&*src, &ch, &progress, transport.max_rate)
                        .await
                        .map_err(anyhow::Error::new)?;
                Ok(if outcome.verification.unverified {
                    Verdict::Unverified
                } else {
                    Verdict::Verified
                })
            }
            Role::Destination => {
                let dst = module
                    .open_destination(params)
                    .await
                    .map_err(anyhow::Error::new)?;
                // Decided before the transport opens: an overwrite nobody can
                // confirm, or one confirmed for another destination, stops
                // here — before the source is waited for, and long before
                // anything is touched.
                let confirmation = overwrite_confirmation(
                    dst.overwrite_target().as_ref(),
                    acceptance.confirm_overwrite.as_deref(),
                    std::io::stdin().is_terminal(),
                )
                .map_err(anyhow::Error::new)?;
                // Before the transport opens: the preflight that would find a
                // wrong endpoint runs only once the plan is here, after the
                // source has analyzed — minutes, on a large source.
                probe_backend(module.name(), role, dst.probe()).await?;
                let ch = rb_transport::connect_destination(transport)
                    .await
                    .map_err(|e| {
                        anyhow::Error::new(rb_core::BackupError::phase_src(
                            rb_core::Phase::Connect,
                            "connect destination transport",
                            e,
                        ))
                    })?;
                let auto_accept = acceptance.auto_accept;
                let module_name = module.name();
                let mut review = move |review: &session::PlanReview<'_>| -> std::pin::Pin<
                    Box<dyn std::future::Future<Output = bool> + Send>,
                > {
                    if let Some(target) = review.overwrite {
                        let banner =
                            target.render_confirmation(module_name, review.plan, review.preflight);
                        if confirmation == OverwriteConfirmation::Given {
                            tracing::warn!(
                                "\n{banner}\noverwrite of {} confirmed ahead of time by \
                                 --confirm-overwrite",
                                target.confirm
                            );
                        } else {
                            // The formal confirmation replaces the plan prompt:
                            // the plan summary is part of what it shows.
                            let target = target.clone();
                            return Box::pin(async move {
                                tokio::task::spawn_blocking(move || {
                                    prompt_overwrite(&banner, &target)
                                })
                                .await
                                .unwrap_or(false)
                            });
                        }
                    }
                    if auto_accept {
                        return Box::pin(async { true });
                    }
                    let rendered = review.plan.render_summary();
                    Box::pin(async move {
                        tokio::task::spawn_blocking(move || prompt_yes_rendered(&rendered))
                            .await
                            .unwrap_or(false)
                    })
                };
                session::run_destination_reviewed(&*dst, &ch, &progress, &mut review)
                    .await
                    .map_err(anyhow::Error::new)?;
                Ok(if dst.best_effort().is_some() {
                    Verdict::Unverified
                } else {
                    Verdict::Verified
                })
            }
        }
    }
    // Every line the transport and the session log for this run names its
    // target, so the lines of parallel targets can be told apart.
    .instrument(tracing::info_span!(
        "target",
        module = %module.name(),
        role = ?role,
        channel = %transport.channel
    ))
    .await;
    reporter.finish(&result);
    result
}

/// `dangerous_skip_verify` is the destination's alone: a source given it says
/// so instead of ignoring it in silence.
fn note_destination_only(role: Role, params: &TargetParams) {
    let given = params
        .0
        .get("dangerous_skip_verify")
        .and_then(serde_json::Value::as_bool)
        == Some(true);
    if given && role == Role::Source {
        tracing::warn!(
            "--dangerous-skip-verify is a destination parameter and the source ignores it: the \
             destination decides to restore best effort, and the source audits itself either way"
        );
    }
}

/// Run a side's reachability probe ([`rb_core::module::Source::probe`],
/// [`rb_core::module::Destination::probe`]) and say in the error that the run
/// stopped before it began: nothing was transferred, the peer was not waited
/// for.
async fn probe_backend(
    module: &str,
    role: Role,
    probe: impl std::future::Future<Output = rb_core::Result<()>>,
) -> anyhow::Result<()> {
    let side = match role {
        Role::Source => "source",
        Role::Destination => "destination",
    };
    tracing::info!("checking that the {side} {module} backend is reachable");
    match probe.await {
        Ok(()) => {
            tracing::info!("the {side} {module} backend is reachable");
            Ok(())
        }
        Err(error) => Err(anyhow::Error::new(rb_core::BackupError::phase_src(
            rb_core::Phase::Connect,
            format!(
                "the {side} {module} backend is not reachable with the configured parameters \
                 (checked before the transport opened: nothing was transferred): {error}"
            ),
            error,
        ))),
    }
}

/// How an overwrite is confirmed in this run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OverwriteConfirmation {
    /// The destination overwrites nothing: there is nothing to confirm.
    NotNeeded,
    /// `--confirm-overwrite` named this very destination.
    Given,
    /// The operator types the destination's name at the terminal, once the
    /// plan has arrived and the preflight has said what is there.
    Prompt,
}

/// Decide, before the transport opens, how the overwrite `target` gets
/// confirmed — and refuse the run when it cannot be: confirmed for another
/// destination, or with nobody at a terminal to type it. `--yes` plays no part.
fn overwrite_confirmation(
    target: Option<&OverwriteTarget>,
    given: Option<&str>,
    interactive: bool,
) -> Result<OverwriteConfirmation, rb_core::BackupError> {
    let Some(target) = target else {
        return Ok(OverwriteConfirmation::NotNeeded);
    };
    if target.confirm.is_empty() {
        return Err(rb_core::BackupError::Config(
            "--overwrite: the destination parameters name no destination that could be \
             confirmed; check them (nothing was touched)"
                .into(),
        ));
    }
    match given {
        Some(given) if target.is_confirmed_by(given) => Ok(OverwriteConfirmation::Given),
        Some(given) => Err(rb_core::BackupError::Config(format!(
            "--confirm-overwrite names {:?}, but this run would overwrite {:?}: check the \
             destination parameters (nothing was touched)",
            given.trim(),
            target.confirm
        ))),
        None if interactive => Ok(OverwriteConfirmation::Prompt),
        None => Err(rb_core::BackupError::Config(format!(
            "--overwrite without a terminal to confirm it: check that {:?} is the destination \
             you mean to overwrite, then pass --confirm-overwrite={:?} \
             (RUST_BACKUP_CONFIRM_OVERWRITE, or confirm_overwrite in the session file); \
             --yes does not confirm an overwrite (nothing was touched)",
            target.confirm, target.confirm
        ))),
    }
}

/// The formal overwrite confirmation: the destination, the source and what the
/// preflight found there, then the destination's name typed back. Anything
/// else — `yes` included — aborts.
fn prompt_overwrite(banner: &str, target: &OverwriteTarget) -> bool {
    use std::io::Write;
    prompt_one_at_a_time(
        || {
            print!(
                "\n{banner}\nType the destination to overwrite it — {} — or anything else to \
                 abort: ",
                target.confirm
            );
            let _ = std::io::stdout().flush();
        },
        read_stdin_line,
        |answer| target.is_confirmed_by(answer),
    )
}

/// Interactive async-accept: show the plan and read `yes`/`no` from stdin.
fn prompt_yes_rendered(rendered: &str) -> bool {
    use std::io::Write;
    prompt_one_at_a_time(
        || {
            print!("\n{rendered}\nProceed with restore? [yes/no] ");
            let _ = std::io::stdout().flush();
        },
        read_stdin_line,
        is_yes,
    )
}

fn read_stdin_line() -> Option<String> {
    let mut line = String::new();
    std::io::stdin().read_line(&mut line).ok().map(|_| line)
}

fn is_yes(answer: &str) -> bool {
    matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes")
}

/// Ask one question and read its answer with every other prompt of this
/// process held off: parallel targets of one `run` share a single stdin, and an
/// answer typed under two interleaved questions would approve the wrong plan.
fn prompt_one_at_a_time(
    ask: impl FnOnce(),
    read: impl FnOnce() -> Option<String>,
    accepts: impl FnOnce(&str) -> bool,
) -> bool {
    static PROMPT: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _turn = PROMPT
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    ask();
    read().is_some_and(|line| accepts(&line))
}

/// The crates whose events reach the log by default: every crate of this
/// workspace, dependencies left quiet unless `RUST_LOG` asks for them.
///
/// The module crates used to be missing, so every line a module logged —
/// including its warnings and errors, such as an S3 multipart upload that
/// could not be aborted and keeps billed parts behind — was filtered out
/// before an operator could see it.
const LOG_TARGETS: &[&str] = &[
    "rust_backup",
    "rb_core",
    "rb_transport",
    "rb_postgres",
    "rb_mongodb",
    "rb_filesystem",
    "rb_s3",
];

fn default_log_filter(level: &str) -> String {
    LOG_TARGETS
        .iter()
        .map(|target| format!("{target}={level}"))
        .collect::<Vec<_>>()
        .join(",")
}

fn init_tracing(verbose: u8) {
    let level = match verbose {
        0 => "info",
        1 => "debug",
        _ => "trace",
    };
    let filter = std::env::var("RUST_LOG").unwrap_or_else(|_| default_log_filter(level));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init();
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    /// `plan` and the config loader used to rebuild a module error as a plain
    /// string (`anyhow!("{e}")`), which threw the typed `BackupError` away: a
    /// missing credential exited 1 instead of the documented 2, because the
    /// text fallback has no case for "configuration error:". The wrapping must
    /// survive a `context` layer too, which is how the real call sites use it.
    #[test]
    fn wrapping_a_module_error_keeps_its_documented_exit_code() {
        use rb_core::BackupError;
        let cases: Vec<(BackupError, i32)> = vec![
            (BackupError::Config("secret key missing".into()), 2),
            (BackupError::Preflight("destination not writable".into()), 3),
            (BackupError::PlanRejected("operator declined".into()), 4),
            (BackupError::SourceMutated("fingerprint changed".into()), 6),
        ];
        for (error, want) in cases {
            let rendered = error.to_string();
            let wrapped = anyhow::Error::new(error).context("analyze the source");
            assert_eq!(
                exit_code(&wrapped),
                want,
                "wrapped {rendered:?} must keep exit code {want}"
            );
        }
    }

    /// The shell contract is classified from the TYPED error, over the errors
    /// the program can really produce — not from literals no `Display` impl
    /// emits. Each case is built the way the corresponding failure builds it.
    #[test]
    fn exit_code_maps_real_error_classes() {
        use rb_core::BackupError;
        let cases: Vec<(anyhow::Error, i32)> = vec![
            (
                anyhow::Error::new(BackupError::Config("bad params".into())),
                2,
            ),
            (
                anyhow::Error::new(BackupError::Preflight("no space".into())),
                3,
            ),
            (
                anyhow::Error::new(BackupError::PlanRejected("rejected by operator".into())),
                4,
            ),
            (
                anyhow::Error::new(BackupError::phase(rb_core::Phase::Apply, "restore failed")),
                5,
            ),
            (
                anyhow::Error::new(BackupError::Integrity("digest mismatch".into())),
                5,
            ),
            (
                anyhow::Error::new(BackupError::SourceMutated("fingerprint changed".into())),
                6,
            ),
            (
                anyhow::Error::new(BackupError::phase(rb_core::Phase::Connect, "no route")),
                7,
            ),
            (anyhow!("unknown module 'nope'"), 2),
            (anyhow!("--to is required (or set it in --config)"), 2),
        ];
        for (error, code) in cases {
            assert_eq!(exit_code(&error), code, "for {error:#}");
            // Wrapping in session/target context must not change the class.
            let wrapped = error.context("target 3 (s3/Source)");
            assert_eq!(exit_code(&wrapped), code, "wrapped: {wrapped:#}");
        }
    }

    /// A parallel session must be judged by its most severe failure and must
    /// keep that failure's type, so the shell still sees the right code and the
    /// operator still sees the reason.
    #[test]
    fn parallel_session_reports_the_most_severe_typed_failure() {
        use rb_core::BackupError;
        let errors = vec![
            anyhow::Error::new(BackupError::phase(rb_core::Phase::Connect, "no route"))
                .context("target 1 (filesystem/Destination)"),
            anyhow::Error::new(BackupError::SourceMutated(
                "source fingerprint changed during backup".into(),
            ))
            .context("target 0 (s3/Source)"),
        ];
        let worst = most_severe(errors);
        assert_eq!(exit_code(&worst), 6);
        let rendered = format!("{worst:#}");
        assert!(
            rendered.contains("SOURCE-IMMUTABILITY VIOLATION"),
            "the cause must survive: {rendered}"
        );
        assert!(rendered.contains("target 0"), "{rendered}");
    }

    fn session_board(count: usize, parallel: usize) -> board::SessionBoard {
        let targets: Vec<rb_core::config::TargetSpec> = (0..count)
            .map(|i| {
                serde_json::from_value(serde_json::json!({
                    "module": "filesystem",
                    "role": "destination",
                    "transport": { "to": "127.0.0.1:7835", "channel": format!("c{i}") },
                }))
                .expect("target spec")
            })
            .collect();
        board::SessionBoard::new(&targets, parallel)
    }

    /// What a scheduled fake target saw: which targets started, and whether a
    /// long one ran to its end.
    #[derive(Default)]
    struct Seen {
        started: std::sync::Mutex<Vec<usize>>,
        finished: std::sync::Mutex<Vec<usize>>,
        running: std::sync::atomic::AtomicUsize,
        most_at_once: std::sync::atomic::AtomicUsize,
    }

    /// A fake target: `fails` fail after `delay_ms`, the others succeed.
    fn fake_target(
        seen: &Arc<Seen>,
        fails: &'static [usize],
        delay_ms: fn(usize) -> u64,
    ) -> impl Fn(
        usize,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<Verdict>> + Send>,
    > {
        use std::sync::atomic::Ordering;
        let seen = Arc::clone(seen);
        move |i| {
            let seen = Arc::clone(&seen);
            Box::pin(async move {
                seen.started.lock().expect("lock").push(i);
                let now = seen.running.fetch_add(1, Ordering::SeqCst) + 1;
                seen.most_at_once.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(std::time::Duration::from_millis(delay_ms(i))).await;
                seen.running.fetch_sub(1, Ordering::SeqCst);
                if fails.contains(&i) {
                    return Err(anyhow!("target {i} failed"));
                }
                seen.finished.lock().expect("lock").push(i);
                Ok(Verdict::Verified)
            })
        }
    }

    /// The production failure: the postgres target failed its verify under
    /// `fail_fast`, and the S3 transfer running beside it was killed. A
    /// running target now always runs to its end; only the ones still
    /// waiting are not started.
    #[tokio::test]
    async fn fail_fast_never_interrupts_a_running_target() {
        let seen = Arc::new(Seen::default());
        let board = session_board(4, 2);
        let outcome = schedule(
            4,
            2,
            true,
            &board,
            fake_target(&seen, &[0], |i| if i == 0 { 10 } else { 300 }),
        )
        .await;
        assert_eq!(*seen.started.lock().expect("lock"), vec![0, 1]);
        assert_eq!(
            *seen.finished.lock().expect("lock"),
            vec![1],
            "target 1 ran to its end"
        );
        assert_eq!(outcome.errors.len(), 1);
        assert_eq!(outcome.not_started, vec![2, 3]);
        let status = board.status();
        assert!(
            status.contains("target 0 filesystem/Destination channel=c0: FAILED"),
            "{status}"
        );
        assert!(status.contains("channel=c1: done (verified)"), "{status}");
        assert!(
            status.contains("channel=c3: not started (fail_fast"),
            "{status}"
        );
        let error = session_result(outcome).expect_err("failed");
        let rendered = format!("{error:#}");
        assert!(
            rendered.contains("fail_fast: 2 target(s) not started (target 2, target 3)"),
            "{rendered}"
        );
        assert!(rendered.contains("target 0 failed"), "{rendered}");
    }

    /// Without `fail_fast` every target is tried, also one at a time — the
    /// sequential session stopped at the first failure, against its docs.
    #[tokio::test]
    async fn without_fail_fast_every_target_runs_also_sequentially() {
        for parallel in [1, 2] {
            let seen = Arc::new(Seen::default());
            let board = session_board(3, parallel);
            let outcome = schedule(
                3,
                parallel,
                false,
                &board,
                fake_target(&seen, &[0, 1], |_| 5),
            )
            .await;
            let mut started = seen.started.lock().expect("lock").clone();
            started.sort_unstable();
            assert_eq!(started, vec![0, 1, 2], "parallel={parallel}");
            assert_eq!(*seen.finished.lock().expect("lock"), vec![2]);
            assert_eq!(outcome.errors.len(), 2);
            assert!(outcome.not_started.is_empty());
            assert!(
                seen.most_at_once.load(std::sync::atomic::Ordering::SeqCst) <= parallel,
                "parallel={parallel}"
            );
            let rendered = format!("{:#}", session_result(outcome).expect_err("failed"));
            assert!(rendered.contains("2 target(s) failed"), "{rendered}");
            assert!(!rendered.contains("not started"), "{rendered}");
        }
    }

    #[tokio::test]
    async fn sequential_fail_fast_does_not_start_the_rest() {
        let seen = Arc::new(Seen::default());
        let board = session_board(3, 1);
        let outcome = schedule(3, 1, true, &board, fake_target(&seen, &[0], |_| 5)).await;
        assert_eq!(*seen.started.lock().expect("lock"), vec![0]);
        assert_eq!(outcome.not_started, vec![1, 2]);
        assert_eq!(
            seen.most_at_once.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
    }

    #[tokio::test]
    async fn a_session_that_succeeds_reports_nothing() {
        let seen = Arc::new(Seen::default());
        let board = session_board(3, 2);
        let outcome = schedule(3, 2, true, &board, fake_target(&seen, &[], |_| 1)).await;
        assert!(session_result(outcome).is_ok());
        assert_eq!(seen.finished.lock().expect("lock").len(), 3);
    }

    /// An interrupt never claims to have removed what a best-effort restore
    /// (`--dangerous-skip-verify`) wrote: it keeps it.
    #[test]
    fn an_interrupt_names_what_a_best_effort_restore_kept() {
        let plain = interrupted_error("SIGINT", 1, 0).to_string();
        assert!(plain.contains("partially restored was removed"), "{plain}");
        let kept = interrupted_error("SIGINT", 1, 1).to_string();
        assert!(
            kept.contains("removed nothing it wrote") && kept.contains("INCOMPLETE copy"),
            "{kept}"
        );
        assert!(!kept.contains("was removed"), "{kept}");
        let mixed = interrupted_error("SIGTERM", 3, 1).to_string();
        assert!(
            mixed.contains("except by the 1 best-effort restore(s)"),
            "{mixed}"
        );
    }

    /// A best-effort target (`--dangerous-skip-verify`) that reached its end
    /// succeeds, and the board says it is NOT verified.
    #[tokio::test]
    async fn an_unverified_target_succeeds_and_is_shown_not_verified() {
        let board = session_board(2, 2);
        let outcome = schedule(2, 2, false, &board, |i| async move {
            Ok(if i == 0 {
                Verdict::Unverified
            } else {
                Verdict::Verified
            })
        })
        .await;
        let status = board.status();
        assert!(session_result(outcome).is_ok());
        assert!(
            status.contains("channel=c0: done, NOT VERIFIED (--dangerous-skip-verify"),
            "{status}"
        );
        assert!(status.contains("channel=c1: done (verified)"), "{status}");
        assert_eq!(Verdict::Unverified.status(), "unverified");
        assert_eq!(Verdict::Verified.status(), "verified");
    }

    /// A panic inside one target fails that target alone, under its index.
    #[tokio::test]
    async fn a_panicking_target_fails_alone() {
        let board = session_board(2, 2);
        let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let done = Arc::clone(&finished);
        let outcome = schedule(2, 2, true, &board, move |i| {
            let done = Arc::clone(&done);
            async move {
                if i == 0 {
                    panic!("boom");
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                done.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(Verdict::Verified)
            }
        })
        .await;
        assert!(finished.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(outcome.errors.len(), 1);
        let rendered = format!("{:#}", outcome.errors[0]);
        assert!(
            rendered.starts_with("target 0: target task failed"),
            "{rendered}"
        );
        assert!(board.status().contains("channel=c0: FAILED"));
    }

    /// The exit code of a session with targets not started is still the most
    /// severe failure's.
    #[test]
    fn not_started_targets_keep_the_failure_type() {
        use rb_core::BackupError;
        let outcome = SessionOutcome {
            errors: vec![
                anyhow::Error::new(BackupError::SourceMutated("changed".into()))
                    .context("target 0 (postgres/Source)"),
            ],
            not_started: vec![1],
        };
        let error = session_result(outcome).expect_err("failed");
        assert_eq!(exit_code(&error), 6);
        assert!(format!("{error:#}").contains("fail_fast: 1 target(s) not started (target 1)"));
    }

    /// A module that can only restore one carrier must not be handed four.
    #[test]
    fn requested_carriers_are_clamped_to_the_module_capability() {
        let mut transport = rb_core::config::TransportConfig {
            to: "coord:7835".into(),
            channel: "ch".into(),
            secret: None,
            carriers: 4,
            udp: false,
            insecure: false,
            max_rate: None,
        };
        let postgres = rb_postgres::module();
        assert_eq!(postgres.max_carriers(), 1);
        assert_eq!(clamp_carriers(&postgres, &transport).carriers, 1);

        let filesystem = rb_filesystem::module();
        assert!(filesystem.max_carriers() >= 4);
        assert_eq!(clamp_carriers(&filesystem, &transport).carriers, 4);

        transport.carriers = 0;
        assert_eq!(clamp_carriers(&filesystem, &transport).carriers, 1);
    }

    #[test]
    fn typed_exit_code_ignores_error_message_wording() {
        for message in ["first wording", "a completely different wording"] {
            let error =
                anyhow::Error::new(rb_core::BackupError::phase(rb_core::Phase::Verify, message));
            assert_eq!(exit_code(&error), 5);
        }
    }

    fn write_yaml(body: &str) -> std::path::PathBuf {
        let mut path = std::env::temp_dir();
        path.push(format!(
            "rust-backup-cli-test-{}-{:?}.yml",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::write(&path, body).expect("write test yaml");
        path
    }

    const YAML: &str = r#"
targets:
  - module: postgres
    role: source
    transport: { to: yaml-coord:7835, channel: yaml-ch, secret: yaml-secret, carriers: 1, udp: true }
    params: { host: yaml-db, user: yaml-ro, port: 5433 }
  - module: postgres
    role: destination
    transport: { to: yaml-coord:7835, channel: yaml-ch }
    params: { host: yaml-db-b, admin: true }
    auto_accept: true
    confirm_overwrite: "yaml-db-b:5432"
"#;

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(args).expect("cli parses")
    }

    #[test]
    fn server_udp_accepts_bare_and_explicit_boolean_values() {
        let Cmd::Server(defaults) = parse(&["rust-backup", "server"]).cmd else {
            panic!("expected server subcommand")
        };
        assert!(defaults.udp);

        let Cmd::Server(enabled) = parse(&["rust-backup", "server", "--udp"]).cmd else {
            panic!("expected server subcommand")
        };
        assert!(enabled.udp);

        let Cmd::Server(disabled) = parse(&["rust-backup", "server", "--udp=false"]).cmd else {
            panic!("expected server subcommand")
        };
        assert!(!disabled.udp);
    }

    #[test]
    fn relay_max_rate_is_decimal_megabytes_per_second() {
        assert_eq!(parse_relay_max_rate("5"), Ok(5_000_000));
        assert_eq!(parse_relay_max_rate(" 2.5 "), Ok(2_500_000));
        assert_eq!(parse_relay_max_rate("0.000001"), Ok(1));
        assert_eq!(parse_relay_max_rate("0"), Ok(0));
        for bad in ["-1", "abc", "", "NaN", "inf", "0.0000001", "5MB", "1e300"] {
            assert!(
                parse_relay_max_rate(bad).is_err(),
                "{bad:?} must be rejected"
            );
        }

        let Cmd::Server(server) = parse(&["rust-backup", "server", "--relay-max-rate", "12.5"]).cmd
        else {
            panic!("expected server subcommand")
        };
        assert_eq!(server.relay_max_rate, Some(12_500_000));
        assert!(
            Cli::try_parse_from(["rust-backup", "server", "--relay-max-rate", "-3"]).is_err(),
            "a negative rate must be refused at parse time"
        );
    }

    #[tokio::test]
    async fn run_config_rejects_ignored_server_section() {
        let yaml =
            write_yaml("server: { bind_addr: 127.0.0.1, control_port: 7835 }\ntargets: []\n");
        let error = run_session(
            &build_registry(),
            yaml.to_str().expect("utf8 path"),
            None,
            false,
        )
        .await
        .expect_err("server section must not be silently ignored");
        assert!(error.to_string().contains("does not start `server:`"));
        assert_eq!(exit_code(&error), 2, "a server section is a config mistake");
        std::fs::remove_file(yaml).ok();
    }

    /// Every configuration mistake the usage guide lists exits 2. These used to
    /// be untyped errors that only `--to is required` escaped, by its wording:
    /// the others exited 1, the code of an unclassified failure.
    #[test]
    fn configuration_mistakes_exit_with_code_2() {
        let dir = std::env::temp_dir().join(format!("rb-config-exit-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let empty = dir.join("empty.secret");
        let secret = dir.join("good.secret");
        std::fs::write(&empty, "\n").expect("write empty secret");
        std::fs::write(&secret, "s3cret\n").expect("write secret");
        let (empty, secret) = (
            empty.to_str().expect("utf8").to_string(),
            secret.to_str().expect("utf8").to_string(),
        );
        let missing = dir
            .join("absent.secret")
            .to_str()
            .expect("utf8")
            .to_string();
        let base = ["rust-backup", "filesystem", "source", "--root", "/srv/data"];
        let cases: [(&str, Vec<&str>); 6] = [
            ("--to is required", vec!["--channel", "c"]),
            ("--channel is required", vec!["--to", "coord:7835"]),
            (
                "mutually exclusive",
                vec![
                    "--to",
                    "coord:7835",
                    "--channel",
                    "c",
                    "--secret",
                    "x",
                    "--secret-file",
                    &secret,
                ],
            ),
            (
                "is empty",
                vec![
                    "--to",
                    "coord:7835",
                    "--channel",
                    "c",
                    "--secret-file",
                    &empty,
                ],
            ),
            (
                "failed to read secret file",
                vec![
                    "--to",
                    "coord:7835",
                    "--channel",
                    "c",
                    "--secret-file",
                    &missing,
                ],
            ),
            (
                "outside the supported range",
                vec!["--to", "coord:7835", "--channel", "c", "--carriers", "64"],
            ),
        ];
        for (expected, extra) in cases {
            let args: Vec<&str> = base.iter().copied().chain(extra).collect();
            let Cmd::Filesystem(a) = parse(&args).cmd else {
                panic!("expected filesystem subcommand")
            };
            let Err(error) = resolve_target(&a, "filesystem", Role::Source) else {
                panic!("{expected}: the configuration must be refused")
            };
            assert!(
                error.to_string().contains(expected),
                "{expected}: {error:#}"
            );
            assert_eq!(exit_code(&error), 2, "{expected}: {error:#}");
        }
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn parallel_prompts_take_turns_at_the_terminal() {
        let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let answers = [("a", "yes\n"), ("b", "no\n"), ("c", " Y \n")];
        let handles: Vec<_> = answers
            .into_iter()
            .map(|(name, answer)| {
                let log = log.clone();
                std::thread::spawn(move || {
                    let asked = log.clone();
                    let accepted = prompt_one_at_a_time(
                        move || asked.lock().unwrap().push(format!("ask {name}")),
                        || {
                            std::thread::sleep(std::time::Duration::from_millis(30));
                            log.lock().unwrap().push(format!("read {name}"));
                            Some(answer.to_string())
                        },
                        is_yes,
                    );
                    (name, accepted)
                })
            })
            .collect();
        let mut verdicts: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        verdicts.sort();
        assert_eq!(verdicts, [("a", true), ("b", false), ("c", true)]);
        let log = log.lock().unwrap();
        for turn in log.chunks(2) {
            assert_eq!(
                turn[0].replace("ask", "read"),
                turn[1],
                "a second question was printed before the first was answered: {log:?}"
            );
        }
        assert!(!prompt_one_at_a_time(|| {}, || None, is_yes));
    }

    /// A module that cannot take a hot backup, as a third-party one may be.
    struct ColdOnly;

    #[async_trait::async_trait]
    impl rb_core::BackupModule for ColdOnly {
        fn name(&self) -> &'static str {
            "coldonly"
        }
        fn version_support(&self) -> &'static str {
            "test"
        }
        async fn open_source(
            &self,
            _: &TargetParams,
        ) -> rb_core::Result<Box<dyn rb_core::module::Source>> {
            Err(rb_core::BackupError::Config("test module".into()))
        }
        async fn open_destination(
            &self,
            _: &TargetParams,
        ) -> rb_core::Result<Box<dyn rb_core::module::Destination>> {
            Err(rb_core::BackupError::Config("test module".into()))
        }
    }

    #[tokio::test]
    async fn a_bad_later_target_is_refused_before_any_target_runs() {
        let mut registry = build_registry();
        registry.register(Arc::new(ColdOnly));
        for (second, expected) in [
            (
                "module: nosuch\n    role: source\n    params: {}",
                "target 1: unknown module 'nosuch'",
            ),
            (
                "module: coldonly\n    role: source\n    params: { hot_backup: true }",
                "--hot-backup is not supported",
            ),
            // The 1.9.0 report: a misspelled parameter was ignored in silence.
            (
                "module: s3\n    role: destination\n    \
                 params: { bucket: b, dangerous_skip_verfy: true }",
                "target 1 (s3/Destination): configuration error: s3 parameters: unknown setting \
                 `dangerous_skip_verfy` (did you mean `dangerous_skip_verify`?)",
            ),
        ] {
            let yaml = write_yaml(&format!(
                "targets:\n  - module: filesystem\n    role: source\n    \
                 transport: {{ to: \"127.0.0.1:1\", channel: first }}\n    \
                 params: {{ root: /nonexistent-rust-backup-root }}\n  - {second}\n    \
                 transport: {{ to: \"127.0.0.1:1\", channel: second }}\n"
            ));
            let error = run_session(&registry, yaml.to_str().expect("utf8 path"), None, false)
                .await
                .expect_err("the session must be refused");
            assert!(format!("{error:#}").contains(expected), "{error:#}");
            assert_eq!(exit_code(&error), 2, "{error:#}");
            std::fs::remove_file(yaml).ok();
        }
    }

    /// Every module names the parameters it reads, so a session file or a
    /// `-P` escape that names any other is refused; the CLI's own typed
    /// flags, shared by every module, are each read by at least one.
    #[test]
    fn every_module_names_its_parameters() {
        let registry = build_registry();
        let mut read_somewhere = std::collections::BTreeSet::new();
        for name in ["postgres", "mongodb", "filesystem", "s3"] {
            let module = registry.get(name).expect("registered");
            let names = module.param_names();
            assert!(names.contains(&"overwrite"), "{name}: {names:?}");
            assert!(
                names.contains(&"dangerous_skip_verify"),
                "{name}: {names:?}"
            );
            read_somewhere.extend(names.iter().copied());
        }
        let cli = parse(&[
            "rust-backup",
            "postgres",
            "source",
            "--host",
            "h",
            "--user",
            "u",
            "--password",
            "p",
            "--database",
            "d",
            "--sslmode",
            "disable",
            "--uri",
            "mongodb://x",
            "--auth-db",
            "admin",
            "--root",
            "/r",
            "--bucket",
            "b",
            "--endpoint",
            "http://e",
            "--region",
            "r",
            "--prefix",
            "p/",
            "--access-key",
            "a",
            "--secret-key",
            "s",
            "--extension-version",
            "default",
            "--maintenance-work-mem",
            "64MB",
            "--work-mem",
            "4MB",
            "--port",
            "1",
            "--audit-jobs",
            "1",
            "--verify-jobs",
            "1",
            "--omit-column",
            "d.s.t.c",
            "--admin",
            "--overwrite",
            "--path-style",
            "--listing-only",
            "--follow-symlinks",
            "--preserve-xattr",
            "--allow-atime-updates",
            "--hot-backup",
            "--accept-omitted-columns",
            "--keep-uncertified",
            "--dangerous-skip-verify",
            "--no-preserve-ownership",
        ]);
        let Cmd::Postgres(args) = cli.cmd else {
            panic!("postgres args")
        };
        for key in args.module.overlay().expect("overlay").keys() {
            assert!(
                read_somewhere.contains(key.as_str()),
                "no module reads {key}"
            );
        }
    }

    /// A `-P` escape is checked like a session file's params, and one written
    /// with `-` is the `_` parameter.
    #[test]
    fn a_misspelled_escape_is_refused_and_a_dashed_one_is_read() {
        let registry = build_registry();
        let s3 = registry.get("s3").expect("registered");
        let cli = parse(&[
            "rust-backup",
            "s3",
            "destination",
            "-P",
            "dangerous-skip-verify=true",
        ]);
        let Cmd::S3(args) = cli.cmd else {
            panic!("s3 args")
        };
        args.module
            .check_named(&s3, Role::Destination)
            .expect("a dashed key is read");
        let overlay = args.module.overlay().expect("overlay");
        assert_eq!(overlay["dangerous_skip_verify"], true);

        let cli = parse(&["rust-backup", "s3", "destination", "-P", "listingonly=true"]);
        let Cmd::S3(args) = cli.cmd else {
            panic!("s3 args")
        };
        let error = args
            .module
            .check_named(&s3, Role::Destination)
            .expect_err("a misspelled escape is refused");
        assert_eq!(exit_code(&error), 2, "{error:#}");
        assert!(
            format!("{error:#}").contains("`listingonly` (did you mean `listing_only`?)"),
            "{error:#}"
        );
    }

    /// The YAML destination target sets `admin: true`. A `bool` field could only
    /// ever encode `true` in the overlay, so an explicit `--admin=false` (or
    /// `RUST_BACKUP_ADMIN=0`) silently lost to the YAML — the precedence
    /// documented in USAGE.md held for every field except the booleans, which
    /// are the ones that destroy data (`overwrite`) or escalate privilege
    /// (`admin`).
    #[test]
    fn an_explicit_false_overrides_a_yaml_true() {
        let yaml = write_yaml(YAML);
        let path = yaml.to_str().expect("utf8 path").to_string();

        let cli = parse(&[
            "rust-backup",
            "postgres",
            "destination",
            "--admin=false",
            "--config",
            &path,
        ]);
        let Cmd::Postgres(explicit) = cli.cmd else {
            panic!("expected postgres subcommand")
        };
        let (_, params, _) =
            resolve_target(&explicit, "postgres", Role::Destination).expect("resolve");
        assert_eq!(
            params.0["admin"], false,
            "an explicit --admin=false must beat the YAML target's admin: true"
        );

        // The other two directions still behave: unset falls through to YAML,
        // and the bare flag still means true.
        let cli = parse(&["rust-backup", "postgres", "destination", "--config", &path]);
        let Cmd::Postgres(unset) = cli.cmd else {
            panic!("expected postgres subcommand")
        };
        let (_, params, _) =
            resolve_target(&unset, "postgres", Role::Destination).expect("resolve");
        assert_eq!(params.0["admin"], true);

        let cli = parse(&["rust-backup", "postgres", "destination", "--overwrite"]);
        let Cmd::Postgres(bare) = cli.cmd else {
            panic!("expected postgres subcommand")
        };
        assert_eq!(bare.module.overwrite, Some(true), "a bare flag means true");

        std::fs::remove_file(yaml).ok();
    }

    /// D10: a flag left unset falls through to the YAML target; a flag that IS
    /// set overrides it, per field.
    #[test]
    fn cli_overrides_yaml_per_field() {
        let yaml = write_yaml(YAML);
        let cli = parse(&[
            "rust-backup",
            "postgres",
            "source",
            "--channel",
            "cli-ch",
            "--host",
            "cli-db",
            "--config",
            yaml.to_str().expect("utf8 path"),
        ]);
        let Cmd::Postgres(a) = cli.cmd else {
            panic!("expected postgres subcommand")
        };
        let (transport, params, acceptance) =
            resolve_target(&a, "postgres", Role::Source).expect("resolve");
        // From YAML (not set on the CLI):
        assert_eq!(transport.to, "yaml-coord:7835");
        assert_eq!(transport.secret.as_deref(), Some("yaml-secret"));
        assert_eq!(params.0["user"], "yaml-ro");
        assert_eq!(params.0["port"], 5433);
        // Overridden on the CLI:
        assert_eq!(transport.channel, "cli-ch");
        assert_eq!(params.0["host"], "cli-db");
        assert!(!acceptance.auto_accept);
        assert_eq!(acceptance.confirm_overwrite, None);
        std::fs::remove_file(yaml).ok();
    }

    /// The underlay is selected by module AND role: the destination row supplies
    /// its own params and `auto_accept`.
    #[test]
    fn underlay_is_matched_by_role() {
        let yaml = write_yaml(YAML);
        let cli = parse(&[
            "rust-backup",
            "postgres",
            "destination",
            "--config",
            yaml.to_str().expect("utf8 path"),
        ]);
        let Cmd::Postgres(a) = cli.cmd else {
            panic!("expected postgres subcommand")
        };
        let (transport, params, acceptance) =
            resolve_target(&a, "postgres", Role::Destination).expect("resolve");
        assert_eq!(transport.channel, "yaml-ch");
        assert_eq!(params.0["host"], "yaml-db-b");
        assert_eq!(params.0["admin"], true);
        assert!(
            acceptance.auto_accept,
            "auto_accept comes from the YAML target"
        );
        assert_eq!(
            acceptance.confirm_overwrite.as_deref(),
            Some("yaml-db-b:5432"),
            "confirm_overwrite comes from the YAML target"
        );
        std::fs::remove_file(yaml).ok();
    }

    /// Without a YAML underlay the transport essentials are mandatory.
    #[test]
    fn missing_transport_essentials_are_rejected() {
        let cli = parse(&["rust-backup", "filesystem", "source", "--root", "/data"]);
        let Cmd::Filesystem(a) = cli.cmd else {
            panic!("expected filesystem subcommand")
        };
        let err = resolve_target(&a, "filesystem", Role::Source).expect_err("must fail");
        assert!(err.to_string().contains("--to is required"), "{err}");
    }

    /// Multi-carrier is accepted through the negotiated safety cap, and invalid
    /// counts fail before a session starts.
    #[test]
    fn multi_carrier_range_is_enforced() {
        let cli = parse(&[
            "rust-backup",
            "filesystem",
            "source",
            "--to",
            "coord:7835",
            "--channel",
            "c1",
            "--carriers",
            "4",
        ]);
        let Cmd::Filesystem(a) = cli.cmd else {
            panic!("expected filesystem subcommand")
        };
        let (transport, _, _) = resolve_target(&a, "filesystem", Role::Source).expect("4 works");
        assert_eq!(transport.carriers, 4);

        let cli = parse(&[
            "rust-backup",
            "filesystem",
            "source",
            "--to",
            "coord:7835",
            "--channel",
            "c1",
            "--carriers",
            "33",
        ]);
        let Cmd::Filesystem(a) = cli.cmd else {
            panic!("expected filesystem subcommand")
        };
        let err = resolve_target(&a, "filesystem", Role::Source).expect_err("must fail");
        assert!(err.to_string().contains("1..=32"), "{err}");
    }

    /// `-P key=value` beats the typed flag and keeps scalar typing.
    #[test]
    fn param_escape_overrides_typed_flag() {
        let cli = parse(&[
            "rust-backup",
            "postgres",
            "source",
            "--to",
            "coord:7835",
            "--channel",
            "c1",
            "--host",
            "flag-host",
            "-P",
            "host=escape-host",
            "-P",
            "port=6000",
            "-P",
            "overwrite=true",
        ]);
        let Cmd::Postgres(a) = cli.cmd else {
            panic!("expected postgres subcommand")
        };
        let (_, params, _) = resolve_target(&a, "postgres", Role::Source).expect("resolve");
        assert_eq!(params.0["host"], "escape-host");
        assert_eq!(params.0["port"], 6000);
        assert_eq!(params.0["overwrite"], true);
    }

    /// `--extension-version` is a destination-side policy: it reaches the
    /// module params of a destination run, clap refuses any value outside the
    /// two documented ones, and a source run that never passes it leaves the
    /// module at its own default (`source` — install the exact version).
    #[test]
    fn extension_version_flag_is_destination_only() {
        let cli = parse(&[
            "rust-backup",
            "postgres",
            "destination",
            "--to",
            "coord:7835",
            "--channel",
            "c1",
            "--host",
            "db",
            "--user",
            "admin",
            "--admin",
            "--yes",
            "--extension-version",
            "default",
        ]);
        let Cmd::Postgres(a) = cli.cmd else {
            panic!("expected postgres subcommand")
        };
        let (_, params, _) = resolve_target(&a, "postgres", Role::Destination).expect("resolve");
        assert_eq!(params.0["extension_version"], "default");
        let typed: rb_postgres::PostgresParams = params.deserialize().expect("typed params");
        assert_eq!(
            typed.extension_version,
            rb_postgres::ExtensionVersionPolicy::Default
        );

        // Only `source` and `default` are policies.
        let Err(err) = Cli::try_parse_from([
            "rust-backup",
            "postgres",
            "destination",
            "--extension-version",
            "latest",
        ]) else {
            panic!("an unknown policy must be rejected")
        };
        assert!(err.to_string().contains("latest"), "{err}");

        // A source run does not carry the key, so the module keeps its default.
        let cli = parse(&[
            "rust-backup",
            "postgres",
            "source",
            "--to",
            "coord:7835",
            "--channel",
            "c1",
            "--host",
            "db",
            "--user",
            "ro",
        ]);
        let Cmd::Postgres(a) = cli.cmd else {
            panic!("expected postgres subcommand")
        };
        let (_, params, _) = resolve_target(&a, "postgres", Role::Source).expect("resolve");
        assert!(params.0.get("extension_version").is_none());
        let typed: rb_postgres::PostgresParams = params.deserialize().expect("typed params");
        assert_eq!(
            typed.extension_version,
            rb_postgres::ExtensionVersionPolicy::Source
        );
    }

    /// The restore tuning flags reach the module params of a postgres
    /// destination, typed as the module reads them.
    #[test]
    fn restore_tuning_flags_reach_the_postgres_destination() {
        let cli = parse(&[
            "rust-backup",
            "postgres",
            "destination",
            "--to",
            "coord:7835",
            "--channel",
            "c1",
            "--host",
            "db",
            "--user",
            "admin",
            "--verify-jobs",
            "8",
            "--maintenance-work-mem",
            "1GB",
            "--work-mem",
            "server",
        ]);
        let Cmd::Postgres(a) = cli.cmd else {
            panic!("expected postgres subcommand")
        };
        let (_, params, _) = resolve_target(&a, "postgres", Role::Destination).expect("resolve");
        let typed: rb_postgres::PostgresParams = params.deserialize().expect("typed params");
        assert_eq!(typed.verify_jobs, Some(8));
        assert_eq!(typed.maintenance_work_mem.as_deref(), Some("1GB"));
        assert_eq!(typed.work_mem.as_deref(), Some("server"));
    }

    /// `--omit-column` reaches a postgres source as `omit_columns`, repeated
    /// or comma-separated, and `--accept-omitted-columns` a destination as
    /// `accept_omitted_columns`; neither is set unless given.
    #[test]
    fn omitted_column_flags_reach_the_postgres_module() {
        let cli = parse(&[
            "rust-backup",
            "postgres",
            "source",
            "--to",
            "coord:7835",
            "--channel",
            "c1",
            "--host",
            "db",
            "--user",
            "ro",
            "--omit-column",
            "public.muk_dms_file.content_binary",
            "--omit-column",
            "rizzola.public.a.b,public.c.d",
        ]);
        let Cmd::Postgres(a) = cli.cmd else {
            panic!("expected postgres subcommand")
        };
        let (_, params, _) = resolve_target(&a, "postgres", Role::Source).expect("resolve");
        let typed: rb_postgres::PostgresParams = params.deserialize().expect("typed params");
        assert_eq!(
            typed.omit_columns,
            [
                "public.muk_dms_file.content_binary",
                "rizzola.public.a.b",
                "public.c.d"
            ]
        );
        assert!(!typed.accept_omitted_columns);

        let cli = parse(&[
            "rust-backup",
            "postgres",
            "destination",
            "--to",
            "coord:7835",
            "--channel",
            "c1",
            "--host",
            "db",
            "--user",
            "admin",
            "--accept-omitted-columns",
        ]);
        let Cmd::Postgres(a) = cli.cmd else {
            panic!("expected postgres subcommand")
        };
        let (_, params, _) = resolve_target(&a, "postgres", Role::Destination).expect("resolve");
        assert!(params.0.get("omit_columns").is_none());
        let typed: rb_postgres::PostgresParams = params.deserialize().expect("typed params");
        assert!(typed.accept_omitted_columns);
        assert!(typed.omit_columns.is_empty());
    }

    /// `--keep-uncertified` reaches a postgres destination as
    /// `keep_uncertified`, off unless given; `=false` is an explicit false
    /// (which beats a YAML `true`, like every boolean flag).
    #[test]
    fn keep_uncertified_reaches_the_postgres_destination() {
        let typed = |extra: &[&str]| -> (Option<serde_json::Value>, bool) {
            let mut args = vec![
                "rust-backup",
                "postgres",
                "destination",
                "--to",
                "coord:7835",
                "--channel",
                "c1",
                "--host",
                "db",
                "--user",
                "admin",
            ];
            args.extend_from_slice(extra);
            let Cmd::Postgres(a) = parse(&args).cmd else {
                panic!("expected postgres subcommand")
            };
            let (_, params, _) =
                resolve_target(&a, "postgres", Role::Destination).expect("resolve");
            let raw = params.0.get("keep_uncertified").cloned();
            let typed: rb_postgres::PostgresParams = params.deserialize().expect("typed params");
            (raw, typed.keep_uncertified)
        };
        assert_eq!(typed(&[]), (None, false));
        assert_eq!(
            typed(&["--keep-uncertified"]),
            (Some(serde_json::Value::Bool(true)), true)
        );
        assert_eq!(
            typed(&["--keep-uncertified=false"]),
            (Some(serde_json::Value::Bool(false)), false)
        );
    }

    /// `--dangerous-skip-verify` (and its env var) reaches every module's
    /// destination as `dangerous_skip_verify`, which then restores best
    /// effort; off unless given, and `=false` is an explicit false.
    #[tokio::test]
    async fn dangerous_skip_verify_reaches_every_destination() {
        let cases: [(&str, &[&str]); 4] = [
            ("postgres", &["--host", "db", "--user", "admin"]),
            ("mongodb", &["--host", "db"]),
            ("filesystem", &["--root", "/tmp/rb-never-opened"]),
            (
                "s3",
                &[
                    "--bucket",
                    "b",
                    "--endpoint",
                    "http://127.0.0.1:9",
                    "--region",
                    "us-east-1",
                ],
            ),
        ];
        let registry = build_registry();
        for (module, extra) in cases {
            for (flag, expected) in [
                (None, None),
                (Some("--dangerous-skip-verify"), Some(true)),
                (Some("--dangerous-skip-verify=false"), Some(false)),
            ] {
                let mut args = vec![
                    "rust-backup",
                    module,
                    "destination",
                    "--to",
                    "coord:7835",
                    "--channel",
                    "c1",
                ];
                args.extend_from_slice(extra);
                args.extend(flag);
                let cli = parse(&args);
                let a = match cli.cmd {
                    Cmd::Postgres(a) | Cmd::Mongodb(a) | Cmd::Filesystem(a) | Cmd::S3(a) => a,
                    _ => panic!("expected a module subcommand"),
                };
                let (_, params, _) =
                    resolve_target(&a, module, Role::Destination).expect("resolve");
                assert_eq!(
                    params
                        .0
                        .get("dangerous_skip_verify")
                        .and_then(serde_json::Value::as_bool),
                    expected,
                    "{module} {flag:?}"
                );
                let destination = registry
                    .get(module)
                    .expect("module")
                    .open_destination(&params)
                    .await
                    .expect("open destination");
                assert_eq!(
                    destination.best_effort().is_some(),
                    expected == Some(true),
                    "{module} {flag:?}"
                );
            }
        }
    }

    /// The CLI value wins over a YAML underlay, like every other module param.
    #[test]
    fn merge_params_carries_extension_version() {
        let yaml = write_yaml(YAML);
        let path = yaml.to_str().expect("utf8 path").to_string();

        let cli = parse(&[
            "rust-backup",
            "postgres",
            "destination",
            "--extension-version",
            "default",
            "--config",
            &path,
        ]);
        let Cmd::Postgres(a) = cli.cmd else {
            panic!("expected postgres subcommand")
        };
        let (_, params, _) = resolve_target(&a, "postgres", Role::Destination).expect("resolve");
        assert_eq!(params.0["extension_version"], "default");

        // Absent on the CLI, absent from the overlay: the module default holds.
        let cli = parse(&["rust-backup", "postgres", "destination", "--config", &path]);
        let Cmd::Postgres(a) = cli.cmd else {
            panic!("expected postgres subcommand")
        };
        let (_, params, _) = resolve_target(&a, "postgres", Role::Destination).expect("resolve");
        assert!(params.0.get("extension_version").is_none());
        std::fs::remove_file(yaml).ok();
    }

    #[test]
    fn overwrite_flag_is_accepted_after_destination_options() {
        let cli = parse(&[
            "rust-backup",
            "postgres",
            "destination",
            "--to",
            "coord:7835",
            "--channel",
            "c1",
            "--host",
            "db",
            "--admin",
            "--yes",
            "--overwrite",
            "--confirm-overwrite",
            "db:5432",
        ]);
        let Cmd::Postgres(a) = cli.cmd else {
            panic!("expected postgres subcommand")
        };
        let (_, params, acceptance) =
            resolve_target(&a, "postgres", Role::Destination).expect("resolve");
        assert_eq!(params.0["overwrite"], true);
        assert_eq!(params.0["admin"], true);
        assert!(acceptance.auto_accept);
        assert_eq!(acceptance.confirm_overwrite.as_deref(), Some("db:5432"));
        assert!(
            params.0.get("confirm_overwrite").is_none(),
            "the confirmation is the operator's, never a module parameter"
        );
    }

    fn overwrite_target(confirm: &str) -> OverwriteTarget {
        OverwriteTarget {
            confirm: confirm.into(),
            identity: vec![("server".into(), confirm.into())],
            effect: "replaced".into(),
        }
    }

    /// The overwrite is decided before the transport opens: confirmed ahead of
    /// time for this very destination, prompted for at a terminal, or refused
    /// with an error that names the destination and touches nothing. `--yes`
    /// has no say in it.
    #[test]
    fn an_overwrite_is_confirmed_by_name_or_refused_before_connecting() {
        use OverwriteConfirmation::{Given, NotNeeded, Prompt};
        let target = overwrite_target("db.example:5432");
        let decide = |given: Option<&str>, interactive| {
            overwrite_confirmation(Some(&target), given, interactive)
        };

        assert_eq!(
            overwrite_confirmation(None, None, false).unwrap(),
            NotNeeded
        );
        assert_eq!(
            overwrite_confirmation(None, Some("anything"), false).unwrap(),
            NotNeeded,
            "a confirmation with nothing to overwrite is moot, not an error"
        );
        assert_eq!(decide(Some("db.example:5432"), false).unwrap(), Given);
        assert_eq!(decide(Some(" db.example:5432\n"), false).unwrap(), Given);
        assert_eq!(decide(None, true).unwrap(), Prompt);

        for wrong in ["db.example", "DB.EXAMPLE:5432", "yes", ""] {
            let error = decide(Some(wrong), true).expect_err("a wrong name never confirms");
            assert!(matches!(error, rb_core::BackupError::Config(_)), "{error}");
            assert!(error.to_string().contains("db.example:5432"), "{error}");
            assert!(error.to_string().contains("nothing was touched"), "{error}");
        }

        let unattended = decide(None, false).expect_err("nobody can type it");
        let message = unattended.to_string();
        assert!(
            message.contains("--confirm-overwrite=\"db.example:5432\""),
            "{message}"
        );
        assert!(message.contains("--yes does not confirm"), "{message}");

        let nameless = overwrite_target("");
        let error = overwrite_confirmation(Some(&nameless), Some(""), true)
            .expect_err("an empty name confirms nothing");
        assert!(error.to_string().contains("name no destination"), "{error}");
    }

    /// The typed confirmation accepts the destination's name and nothing else:
    /// not `yes`, not a prefix, not a different case.
    #[test]
    fn the_overwrite_prompt_wants_the_destination_typed_back() {
        let target = overwrite_target("backups");
        let answer = |line: &'static str| {
            prompt_one_at_a_time(|| {}, || Some(line.into()), |a| target.is_confirmed_by(a))
        };
        assert!(answer("backups\n"));
        assert!(answer("  backups  \n"));
        for refused in ["yes\n", "y\n", "backup\n", "Backups\n", "\n"] {
            assert!(
                !answer(refused),
                "{refused:?} must not confirm the overwrite"
            );
        }
        assert!(!prompt_one_at_a_time(
            || {},
            || None,
            |a| target.is_confirmed_by(a)
        ));
    }

    /// `--hot-backup` reaches the module as `hot_backup` on either side, every
    /// built-in module takes it, and it is a configuration error on a module
    /// that cannot back up an online source — never silently ignored.
    #[test]
    fn hot_backup_flag_reaches_every_module_and_is_refused_by_one_that_cannot() {
        for role in ["source", "destination"] {
            let cli = parse(&[
                "rust-backup",
                "postgres",
                role,
                "--to",
                "coord:7835",
                "--channel",
                "c1",
                "--host",
                "db",
                "--user",
                "u",
                "--hot-backup",
            ]);
            let Cmd::Postgres(a) = cli.cmd else {
                panic!("expected postgres subcommand")
            };
            let (_, params, _) = resolve_target(&a, "postgres", a.role.into()).expect("resolve");
            assert_eq!(params.0["hot_backup"], true, "{role}");
            refuse_unsupported_hot_backup(&rb_postgres::module(), &params)
                .expect("postgres supports hot backup");
        }
        let hot = TargetParams(serde_json::json!({ "hot_backup": true }));
        for module in [
            rb_filesystem::module(),
            rb_mongodb::module(),
            rb_s3::module(),
        ] {
            refuse_unsupported_hot_backup(&module, &hot)
                .unwrap_or_else(|error| panic!("{}: {error}", module.name()));
        }
        let cold_only: Arc<dyn rb_core::BackupModule> = Arc::new(ColdOnly);
        let error = refuse_unsupported_hot_backup(&cold_only, &hot)
            .expect_err("a module without hot backup refuses it");
        assert_eq!(exit_code(&error), 2, "{error}");
        assert!(
            error.to_string().contains("--hot-backup is not supported"),
            "{error}"
        );
        let cold = TargetParams(serde_json::json!({ "hot_backup": false }));
        refuse_unsupported_hot_backup(&cold_only, &cold)
            .expect("an explicit false is not a request");
    }

    /// The atime opt-in is a filesystem *source* concern: it reaches the
    /// module as `allow_atime_updates`, it defaults to absent (so the module
    /// refuses an atime-moving read), and it can be turned back off from the
    /// CLI over a YAML `true` like every other bool.
    #[test]
    fn allow_atime_updates_flag_is_filesystem_source_only() {
        let cli = parse(&[
            "rust-backup",
            "filesystem",
            "source",
            "--to",
            "coord:7835",
            "--channel",
            "c1",
            "--root",
            "/srv/data",
            "--allow-atime-updates",
        ]);
        let Cmd::Filesystem(a) = cli.cmd else {
            panic!("expected filesystem subcommand")
        };
        let (_, params, _) = resolve_target(&a, "filesystem", Role::Source).expect("resolve");
        assert_eq!(params.0["allow_atime_updates"], true);
        let typed: rb_filesystem::FilesystemParams = params.deserialize().expect("typed params");
        assert!(typed.allow_atime_updates);

        // Absent unless asked for, and the module's default refuses.
        let cli = parse(&[
            "rust-backup",
            "filesystem",
            "source",
            "--to",
            "coord:7835",
            "--channel",
            "c1",
            "--root",
            "/srv/data",
        ]);
        let Cmd::Filesystem(a) = cli.cmd else {
            panic!("expected filesystem subcommand")
        };
        let (_, params, _) = resolve_target(&a, "filesystem", Role::Source).expect("resolve");
        assert!(params.0.get("allow_atime_updates").is_none());
        let typed: rb_filesystem::FilesystemParams = params.deserialize().expect("typed params");
        assert!(!typed.allow_atime_updates);

        // An explicit `false` is carried, so a YAML `true` can be overridden.
        let cli = parse(&[
            "rust-backup",
            "filesystem",
            "source",
            "--to",
            "coord:7835",
            "--channel",
            "c1",
            "--root",
            "/srv/data",
            "--allow-atime-updates=false",
        ]);
        let Cmd::Filesystem(a) = cli.cmd else {
            panic!("expected filesystem subcommand")
        };
        let (_, params, _) = resolve_target(&a, "filesystem", Role::Source).expect("resolve");
        assert_eq!(params.0["allow_atime_updates"], false);
    }

    /// The `plan` dry-run subcommand parses and carries module params only.
    #[test]
    fn plan_subcommand_parses() {
        let cli = parse(&["rust-backup", "plan", "filesystem", "--root", "/srv/data"]);
        let Cmd::Plan(a) = cli.cmd else {
            panic!("expected plan subcommand")
        };
        assert_eq!(a.module.name(), "filesystem");
        let overlay = a.params.overlay().expect("overlay");
        assert_eq!(overlay["root"], "/srv/data");
    }

    /// USAGE.md promises `RUST_BACKUP_<UPPER_SNAKE>` for every flag, and a unit
    /// file that sets one must actually get it. `RUST_BACKUP_YES` silently did
    /// nothing, so an unattended destination sat on the interactive prompt
    /// forever, and every credential flag had to travel through a
    /// world-readable `/proc/<pid>/cmdline`.
    ///
    /// Documented exceptions: `-P/--param` is repeatable, `--no-udp` is the
    /// negation of `--udp`, and `-v/--verbose` is listed with no env var.
    #[test]
    fn every_target_flag_carries_its_documented_env_var() {
        use clap::CommandFactory;
        const EXCEPTIONS: &[&str] = &["param", "no-udp", "verbose", "help", "version"];
        let command = Cli::command();
        let mut checked = 0;
        for name in ["postgres", "mongodb", "filesystem", "s3", "server", "run"] {
            let sub = command
                .find_subcommand(name)
                .unwrap_or_else(|| panic!("{name} subcommand"));
            for arg in sub.get_arguments() {
                let Some(long) = arg.get_long() else { continue };
                if EXCEPTIONS.contains(&long) {
                    continue;
                }
                let expected = format!("RUST_BACKUP_{}", long.replace('-', "_").to_uppercase());
                let actual = arg.get_env().and_then(|e| e.to_str());
                assert_eq!(
                    actual,
                    Some(expected.as_str()),
                    "{name} --{long} must read {expected}"
                );
                checked += 1;
            }
        }
        assert!(checked >= 30, "only {checked} flags inspected");
    }

    /// Boolean flags are configured from unit files and CI jobs as `=1`, `=yes`
    /// or `=off`; clap's default `bool` parser accepted only "true"/"false" and
    /// aborted the process on anything else.
    #[test]
    fn boolean_flags_accept_the_usual_env_spellings() {
        use clap::CommandFactory;
        const BOOL_FLAGS: &[(&str, &str)] = &[
            ("postgres", "yes"),
            ("postgres", "insecure"),
            ("postgres", "admin"),
            ("postgres", "overwrite"),
            ("postgres", "hot-backup"),
            ("postgres", "udp"),
            ("mongodb", "yes"),
            ("s3", "path-style"),
            ("filesystem", "follow-symlinks"),
            ("filesystem", "no-preserve-ownership"),
            ("filesystem", "preserve-xattr"),
            ("server", "udp"),
            ("run", "fail-fast"),
        ];
        use clap::builder::TypedValueParser;
        let command = Cli::command();
        // The shared parser really does accept every spelling…
        for value in [
            "1", "0", "y", "n", "yes", "no", "on", "off", "true", "false",
        ] {
            boolish()
                .parse_ref(&command, None, std::ffi::OsStr::new(value))
                .unwrap_or_else(|error| panic!("boolish must accept {value}: {error}"));
        }
        // …and every boolean flag that reads an env var uses it instead of
        // clap's strict bool parser (compared against a probe argument so the
        // check does not depend on how clap renders a parser).
        let strict = format!(
            "{:?}",
            clap::Arg::new("probe")
                .action(clap::ArgAction::SetTrue)
                .get_value_parser()
        );
        for (name, long) in BOOL_FLAGS {
            let sub = command
                .find_subcommand(name)
                .unwrap_or_else(|| panic!("{name} subcommand"));
            let arg = sub
                .get_arguments()
                .find(|arg| arg.get_long() == Some(long))
                .unwrap_or_else(|| panic!("{name} --{long}"));
            let parser = format!("{:?}", arg.get_value_parser());
            assert_ne!(
                parser, strict,
                "{name} --{long} keeps clap's strict bool parser, which rejects `=1`"
            );
        }
    }

    /// `--udp=false` and `--no-udp` both force relay-only, and the explicit
    /// negation wins over the env-supplied value.
    #[test]
    fn udp_is_a_tri_state_and_no_udp_wins() {
        let base = [
            "rust-backup",
            "filesystem",
            "source",
            "--to",
            "coord:7835",
            "--channel",
            "c1",
        ];
        let resolve = |extra: &[&str]| {
            let args: Vec<&str> = base.iter().copied().chain(extra.iter().copied()).collect();
            let Cmd::Filesystem(a) = parse(&args).cmd else {
                panic!("expected filesystem subcommand")
            };
            resolve_target(&a, "filesystem", Role::Source)
                .expect("resolve")
                .0
                .udp
        };
        assert!(resolve(&[]), "the direct path is attempted by default");
        assert!(resolve(&["--udp"]));
        assert!(!resolve(&["--udp=false"]));
        assert!(!resolve(&["--no-udp"]));
        assert!(!resolve(&["--udp=true", "--no-udp"]));
    }

    /// A digit-only password is a string, not an integer: coercing it made the
    /// module reject its own params with "invalid type: integer".
    #[test]
    fn param_escape_types_values_without_eating_numeric_strings() {
        use serde_json::Value;
        assert_eq!(parse_scalar("6000"), Value::Number(6000.into()));
        assert_eq!(parse_scalar("-1"), Value::Number((-1).into()));
        assert_eq!(parse_scalar("true"), Value::Bool(true));
        assert_eq!(parse_scalar("false"), Value::Bool(false));
        // Non-canonical integers keep the operator's exact text.
        for text in ["007", "+7", "1_000", "12345678901234567890123", " 7"] {
            assert_eq!(
                parse_scalar(text),
                Value::String(text.to_string()),
                "{text}"
            );
        }
        // Explicit quoting is the escape for a value that IS canonical.
        assert_eq!(
            parse_scalar("\"123456\""),
            Value::String("123456".to_string())
        );
        assert_eq!(parse_scalar("\"\""), Value::String(String::new()));
        assert_eq!(parse_scalar("\""), Value::String("\"".to_string()));

        let cli = parse(&[
            "rust-backup",
            "plan",
            "postgres",
            "-P",
            "password=\"123456\"",
            "-P",
            "database=007",
            "-P",
            "port=6000",
        ]);
        let Cmd::Plan(a) = cli.cmd else {
            panic!("expected plan subcommand")
        };
        let overlay = a.params.overlay().expect("overlay");
        assert_eq!(overlay["password"], "123456");
        assert_eq!(overlay["database"], "007");
        assert_eq!(overlay["port"], 6000);
    }

    /// Every registered module is reachable by name (I-MODULAR at the CLI).
    #[test]
    fn registry_exposes_all_modules() {
        let reg = build_registry();
        assert_eq!(
            reg.names(),
            vec!["filesystem", "mongodb", "postgres", "s3"],
            "module registry names"
        );
    }

    /// A module's own log lines (its warnings and errors included) must reach
    /// the operator without `RUST_LOG`: every registered module's crate is in
    /// the default filter.
    #[test]
    fn the_default_log_filter_covers_every_module_crate() {
        let filter = default_log_filter("info");
        for name in build_registry().names() {
            assert!(
                filter
                    .split(',')
                    .any(|directive| directive == format!("rb_{name}=info")),
                "module {name} is missing from the default log filter {filter:?}"
            );
        }
        assert!(filter.contains("rust_backup=info") && filter.contains("rb_core=info"));
        tracing_subscriber::EnvFilter::try_new(&filter).expect("the default filter parses");
    }
}
