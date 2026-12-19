//! Configuration model and layering.
//!
//! Three input sources, highest precedence first: CLI flags > environment
//! variables > YAML config file. The binary parses CLI+env via `clap` (which
//! reads env directly) and merges the YAML underneath. A single session may run
//! multiple targets (the `targets:` list).

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::error::{BackupError, Result};

/// Which side of a target this process runs.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    /// Read-only producer.
    Source,
    /// Read-write consumer (restore).
    Destination,
}

/// Transport / coordination-channel settings shared by all modules.
#[derive(Serialize, Deserialize, Clone)]
pub struct TransportConfig {
    /// Coordination server `host:port` (mirrors bore's `--to`).
    pub to: String,
    /// Channel id the source and destination rendezvous on.
    pub channel: String,
    /// Optional shared secret (HMAC auth, mirrors bore `--secret`).
    #[serde(default)]
    pub secret: Option<String>,
    /// Parallel relay/direct carriers.
    #[serde(default = "default_carriers")]
    pub carriers: u32,
    /// Attempt the direct UDP/QUIC path (falls back to relay).
    #[serde(default = "default_udp")]
    pub udp: bool,
    /// Skip TLS cert verification (testing only).
    #[serde(default)]
    pub insecure: bool,
    /// Optional aggregate payload cap in bytes/second. Zero means unlimited.
    #[serde(default)]
    pub max_rate: Option<u64>,
}

impl fmt::Debug for TransportConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportConfig")
            .field("to", &self.to)
            .field("channel", &self.channel)
            .field("secret", &self.secret.as_ref().map(|_| "[REDACTED]"))
            .field("carriers", &self.carriers)
            .field("udp", &self.udp)
            .field("insecure", &self.insecure)
            .field("max_rate", &self.max_rate)
            .finish()
    }
}

fn default_carriers() -> u32 {
    1
}
fn default_udp() -> bool {
    true
}

impl Default for TransportConfig {
    fn default() -> Self {
        TransportConfig {
            to: String::new(),
            channel: String::new(),
            secret: None,
            carriers: default_carriers(),
            udp: default_udp(),
            insecure: false,
            max_rate: None,
        }
    }
}

/// One target to back up or restore in a session.
#[derive(Serialize, Deserialize, Clone)]
pub struct TargetSpec {
    /// Module name ("postgres", …).
    pub module: String,
    /// Source or destination side.
    pub role: Role,
    /// Transport settings.
    #[serde(default)]
    pub transport: TransportConfig,
    /// Module-specific connection/params (opaque here; see each module).
    #[serde(default)]
    pub params: serde_json::Value,
    /// Auto-accept the plan (skip the interactive `yes` prompt) on the
    /// destination side. Source-side ignored. It never confirms an overwrite.
    #[serde(default)]
    pub auto_accept: bool,
    /// Destination with `overwrite`: the destination it will overwrite, named
    /// ahead of time (`host:port`, bucket, root — as the confirmation prompt
    /// shows it). Required for an overwrite without an operator at a terminal;
    /// a name that is not this destination's stops the run before it connects.
    #[serde(default)]
    pub confirm_overwrite: Option<String>,
}

impl fmt::Debug for TargetSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TargetSpec")
            .field("module", &self.module)
            .field("role", &self.role)
            .field("transport", &self.transport)
            .field("params", &"[REDACTED]")
            .field("auto_accept", &self.auto_accept)
            .field("confirm_overwrite", &self.confirm_overwrite)
            .finish()
    }
}

/// Coordination-server settings (for `rust-backup server`).
#[derive(Serialize, Deserialize, Clone)]
pub struct ServerConfig {
    /// Address to bind the control port on.
    #[serde(default = "default_bind")]
    pub bind_addr: String,
    /// Control port.
    #[serde(default = "default_control_port")]
    pub control_port: u16,
    /// Optional shared secret required of clients.
    #[serde(default)]
    pub secret: Option<String>,
    /// PEM certificate for TLS on the coordination control port.
    #[serde(default)]
    pub tls_cert: Option<String>,
    /// PEM private key for TLS on the coordination control port.
    #[serde(default)]
    pub tls_key: Option<String>,
    /// Max concurrent relayed connections.
    #[serde(default = "default_max_conns")]
    pub max_conns: usize,
    /// Enable the UDP/QUIC direct path brokering.
    #[serde(default = "default_udp")]
    pub udp: bool,
    /// Aggregate cap on relayed payload, in bytes/second, across every relayed
    /// stream and both directions (`--relay-max-rate`, given in decimal MB/s on
    /// the CLI). `None` or zero means unlimited. The direct path is never
    /// limited: it does not traverse the server.
    #[serde(default)]
    pub relay_max_rate: Option<u64>,
}

impl fmt::Debug for ServerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerConfig")
            .field("bind_addr", &self.bind_addr)
            .field("control_port", &self.control_port)
            .field("secret", &self.secret.as_ref().map(|_| "[REDACTED]"))
            .field("tls_cert", &self.tls_cert)
            .field("tls_key", &self.tls_key)
            .field("max_conns", &self.max_conns)
            .field("udp", &self.udp)
            .field("relay_max_rate", &self.relay_max_rate)
            .finish()
    }
}

fn default_bind() -> String {
    "0.0.0.0".to_string()
}
fn default_control_port() -> u16 {
    7835
}
fn default_max_conns() -> usize {
    256
}

impl Default for ServerConfig {
    fn default() -> Self {
        ServerConfig {
            bind_addr: default_bind(),
            control_port: default_control_port(),
            secret: None,
            tls_cert: None,
            tls_key: None,
            max_conns: default_max_conns(),
            udp: default_udp(),
            relay_max_rate: None,
        }
    }
}

/// Top-level session config (from a YAML file).
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct SessionConfig {
    /// Server settings (only used by `rust-backup server`).
    #[serde(default)]
    pub server: Option<ServerConfig>,
    /// Targets to run.
    #[serde(default)]
    pub targets: Vec<TargetSpec>,
    /// Maximum simultaneously running targets; one preserves deterministic order.
    #[serde(default = "default_parallel_targets")]
    pub parallel_targets: usize,
    /// Stop scheduling new targets as soon as one target fails.
    #[serde(default)]
    pub fail_fast: bool,
}

fn default_parallel_targets() -> usize {
    1
}

impl SessionConfig {
    /// Parse a session config from YAML text.
    ///
    /// Every key is checked against the setting it names (`canonical_keys`):
    /// one written with `-`, as the CLI flags are, is read as the `_` one, and
    /// one that names no setting is refused. Up to 1.9.0 both were ignored
    /// without a word — a destination given `dangerous-skip-verify: true`
    /// verified its restore as if the line were not there. The parameters of
    /// a target are checked against its module when the session starts
    /// ([`check_params`]).
    pub fn from_yaml(text: &str) -> Result<Self> {
        let typed: Self = serde_norway::from_str(text)
            .map_err(|e| BackupError::Config(format!("YAML parse: {e}")))?;
        let mut tree: serde_json::Value = serde_norway::from_str(text)
            .map_err(|e| BackupError::Config(format!("YAML parse: {e}")))?;
        if !canonical_keys(&mut tree)? {
            return Ok(typed);
        }
        serde_json::from_value(tree).map_err(|e| BackupError::Config(format!("YAML parse: {e}")))
    }

    /// Load a session config from a YAML file path.
    pub fn from_path(path: &str) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| BackupError::Config(format!("read {path}: {e}")))?;
        Self::from_yaml(&text)
    }
}

/// The fields of struct `T`, as its `Deserialize` names them.
///
/// Read from the derive itself, so the list cannot drift from the struct:
/// a deserializer that only asks `T` for its field names. Empty for a type
/// that is not a plain struct (a map, a flattened struct).
pub fn struct_fields<T: serde::de::DeserializeOwned>() -> &'static [&'static str] {
    use serde::de::Visitor;

    #[derive(Debug)]
    struct Stop;
    impl fmt::Display for Stop {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("field names read")
        }
    }
    impl std::error::Error for Stop {}
    impl serde::de::Error for Stop {
        fn custom<M: fmt::Display>(_: M) -> Self {
            Stop
        }
    }

    struct Names<'a>(&'a mut &'static [&'static str]);
    impl<'de> serde::Deserializer<'de> for Names<'_> {
        type Error = Stop;
        fn deserialize_any<V: Visitor<'de>>(self, _: V) -> std::result::Result<V::Value, Stop> {
            Err(Stop)
        }
        fn deserialize_struct<V: Visitor<'de>>(
            self,
            _: &'static str,
            fields: &'static [&'static str],
            _: V,
        ) -> std::result::Result<V::Value, Stop> {
            *self.0 = fields;
            Err(Stop)
        }
        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes
            byte_buf option unit unit_struct newtype_struct seq tuple tuple_struct map enum
            identifier ignored_any
        }
    }

    let mut fields: &'static [&'static str] = &[];
    let _ = T::deserialize(Names(&mut fields));
    fields
}

/// `key` as the setting is named: `-` read as `_`.
fn canonical_key(key: &str) -> String {
    key.replace('-', "_")
}

/// The keys of `map` read as their settings are named, checked against
/// `known` (`where_` names the map in an error). A key written with `-` is
/// renamed; one that is neither known nor — when `extensions` — an `x-`
/// extension holding YAML anchors is refused, as is a setting given twice.
/// Whether any key was renamed.
fn canonical_map(
    map: &mut serde_json::Map<String, serde_json::Value>,
    known: Option<&[&str]>,
    where_: &str,
    extensions: bool,
) -> Result<bool> {
    let mut renamed = false;
    let mut unknown = Vec::new();
    for key in map.keys().cloned().collect::<Vec<_>>() {
        if extensions && (key.starts_with("x-") || key.starts_with("x_")) {
            continue;
        }
        if key == "<<" {
            return Err(BackupError::Config(format!(
                "{where_}: YAML merge keys (`<<`) are not supported: write the settings out"
            )));
        }
        let name = canonical_key(&key);
        if known.is_some_and(|known| !known.contains(&name.as_str())) {
            unknown.push(key);
            continue;
        }
        if name != key {
            if map.contains_key(&name) {
                return Err(BackupError::Config(format!(
                    "{where_}: `{key}` and `{name}` are the same setting, given twice"
                )));
            }
            if let Some(value) = map.remove(&key) {
                map.insert(name, value);
            }
            renamed = true;
        }
    }
    match (unknown.is_empty(), known) {
        (false, Some(known)) => Err(unknown_keys(where_, &unknown, known)),
        _ => Ok(renamed),
    }
}

/// The error for keys that name no setting, each with the closest one.
fn unknown_keys(where_: &str, unknown: &[String], known: &[&str]) -> BackupError {
    let named: Vec<String> = unknown
        .iter()
        .map(|key| match closest(&canonical_key(key), known) {
            Some(near) => format!("`{key}` (did you mean `{near}`?)"),
            None => format!("`{key}`"),
        })
        .collect();
    BackupError::Config(format!(
        "{where_}: unknown setting{} {} — nothing is ignored, so the run does not start; the \
         settings are: {}",
        if unknown.len() == 1 { "" } else { "s" },
        named.join(", "),
        known.join(", ")
    ))
}

/// The known name nearest to `key`, if it is near enough to be a typo.
fn closest<'a>(key: &str, known: &[&'a str]) -> Option<&'a str> {
    known
        .iter()
        .map(|name| (edit_distance(key, name), *name))
        .filter(|(distance, name)| *distance <= (name.len() / 3).max(2))
        .min_by_key(|(distance, _)| *distance)
        .map(|(_, name)| name)
}

/// Levenshtein distance, in characters.
fn edit_distance(a: &str, b: &str) -> usize {
    let b: Vec<char> = b.chars().collect();
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, ca) in a.chars().enumerate() {
        let mut diagonal = row[0];
        row[0] = i + 1;
        for (j, cb) in b.iter().enumerate() {
            let above = row[j + 1];
            row[j + 1] = (above + 1)
                .min(row[j] + 1)
                .min(diagonal + usize::from(ca != *cb));
            diagonal = above;
        }
    }
    row[b.len()]
}

/// A session file's keys read as their settings are named, at every level
/// whose settings are known here: the file, `server:`, each target and its
/// `transport:`. A target's `params:` are only renamed; its module checks
/// them ([`check_params`]). Whether any key was renamed.
fn canonical_keys(tree: &mut serde_json::Value) -> Result<bool> {
    let Some(top) = tree.as_object_mut() else {
        return Ok(false);
    };
    let mut renamed = canonical_map(
        top,
        Some(struct_fields::<SessionConfig>()),
        "session file",
        true,
    )?;
    if let Some(server) = top.get_mut("server").and_then(|v| v.as_object_mut()) {
        renamed |= canonical_map(
            server,
            Some(struct_fields::<ServerConfig>()),
            "server",
            false,
        )?;
    }
    let targets = top
        .get_mut("targets")
        .and_then(|v| v.as_array_mut())
        .map(|targets| targets.iter_mut());
    for (i, target) in targets.into_iter().flatten().enumerate() {
        let Some(target) = target.as_object_mut() else {
            continue;
        };
        let where_ = format!("target {i}");
        renamed |= canonical_map(target, Some(struct_fields::<TargetSpec>()), &where_, false)?;
        if let Some(transport) = target.get_mut("transport").and_then(|v| v.as_object_mut()) {
            renamed |= canonical_map(
                transport,
                Some(struct_fields::<TransportConfig>()),
                &format!("{where_} transport"),
                false,
            )?;
        }
        if let Some(params) = target.get_mut("params").and_then(|v| v.as_object_mut()) {
            renamed |= canonical_map(params, None, &format!("{where_} params"), false)?;
        }
    }
    Ok(renamed)
}

/// A target's module parameters, checked against the ones `module` reads
/// (`known`, from [`crate::BackupModule::param_names`]; empty: not checked).
/// A key written with `-` must have been renamed already (a session file is
/// when it is read; a `-P` escape by the CLI).
pub fn check_params(module: &str, known: &[&str], params: &serde_json::Value) -> Result<()> {
    let Some(params) = params.as_object() else {
        return Ok(());
    };
    if known.is_empty() {
        return Ok(());
    }
    let unknown: Vec<String> = params
        .keys()
        .filter(|key| !known.contains(&key.as_str()))
        .cloned()
        .collect();
    if unknown.is_empty() {
        Ok(())
    } else {
        Err(unknown_keys(
            &format!("{module} parameters"),
            &unknown,
            known,
        ))
    }
}

#[cfg(test)]
mod key_tests {
    use super::*;

    #[test]
    fn struct_fields_are_read_from_the_derive() {
        assert_eq!(
            struct_fields::<SessionConfig>(),
            ["server", "targets", "parallel_targets", "fail_fast"]
        );
        assert!(struct_fields::<TargetSpec>().contains(&"auto_accept"));
        assert!(struct_fields::<TransportConfig>().contains(&"max_rate"));
        assert!(struct_fields::<serde_json::Value>().is_empty());
    }

    const SESSION: &str = r#"
parallel-targets: 2
fail-fast: true
x-defaults: &transport
  to: "coord:7835"
  channel: c
targets:
  - module: s3
    role: destination
    auto-accept: true
    transport: { to: "coord:7835", channel: c, max-rate: 1000 }
    params:
      bucket: b
      dangerous-skip-verify: true
"#;

    /// The user's 1.9.0 session: `dangerous-skip-verify: true` was ignored
    /// and the restore verified. Every key written with `-` is now the
    /// setting it names.
    #[test]
    fn keys_written_with_a_dash_are_the_settings_they_name() {
        let config = SessionConfig::from_yaml(SESSION).unwrap();
        assert_eq!(config.parallel_targets, 2);
        assert!(config.fail_fast);
        let target = &config.targets[0];
        assert!(target.auto_accept);
        assert_eq!(target.transport.max_rate, Some(1000));
        assert_eq!(target.params["dangerous_skip_verify"], true);
        assert!(target.params.get("dangerous-skip-verify").is_none());
    }

    #[test]
    fn a_key_that_names_no_setting_is_refused_with_the_nearest() {
        for (yaml, expected) in [
            (
                SESSION.replace("fail-fast", "fail-fsat"),
                "session file: unknown setting `fail-fsat` (did you mean `fail_fast`?)",
            ),
            (
                SESSION.replace("auto-accept", "autoaccept"),
                "target 0: unknown setting `autoaccept` (did you mean `auto_accept`?)",
            ),
            (
                SESSION.replace("max-rate", "maxrate"),
                "target 0 transport: unknown setting `maxrate` (did you mean `max_rate`?)",
            ),
            (
                SESSION.replace(
                    "    auto-accept: true
",
                    "    <<: *transport
",
                ),
                "target 0: YAML merge keys (`<<`) are not supported",
            ),
            (
                SESSION.replace(
                    "fail-fast: true",
                    "fail-fast: true
fail_fast: true",
                ),
                "session file: `fail-fast` and `fail_fast` are the same setting, given twice",
            ),
        ] {
            let error = SessionConfig::from_yaml(&yaml).unwrap_err();
            assert!(matches!(error, BackupError::Config(_)), "{error:?}");
            assert!(error.to_string().contains(expected), "{error}");
        }
    }

    #[test]
    fn params_are_checked_against_the_module() {
        let known = ["bucket", "overwrite", "dangerous_skip_verify"];
        let given = serde_json::json!({ "bucket": "b", "dangerous_skip_verify": true });
        check_params("s3", &known, &given).unwrap();
        let typo = serde_json::json!({ "bucket": "b", "dangerous_skip_verfy": true, "zzz": 1 });
        let error = check_params("s3", &known, &typo).unwrap_err().to_string();
        assert!(
            error.contains(
                "s3 parameters: unknown settings `dangerous_skip_verfy` (did you mean \
                 `dangerous_skip_verify`?), `zzz`"
            ),
            "{error}"
        );
        // A module that does not name its parameters is not checked.
        check_params("other", &[], &typo).unwrap();
    }
}

#[cfg(test)]
mod example_tests {
    use super::SessionConfig;

    #[test]
    fn shipped_session_examples_parse_and_can_rendezvous() {
        let examples = [
            ("session.yml", include_str!("../../../examples/session.yml")),
            (
                "filesystem-session.yml",
                include_str!("../../../examples/filesystem-session.yml"),
            ),
            (
                "postgres-session.yml",
                include_str!("../../../examples/postgres-session.yml"),
            ),
            (
                "mongodb-session.yml",
                include_str!("../../../examples/mongodb-session.yml"),
            ),
            (
                "s3-session.yml",
                include_str!("../../../examples/s3-session.yml"),
            ),
        ];

        for (name, yaml) in examples {
            let config = SessionConfig::from_yaml(yaml)
                .unwrap_or_else(|error| panic!("{name} must parse: {error}"));
            assert!(!config.targets.is_empty(), "{name} must contain targets");
            assert!(
                config.parallel_targets >= 2,
                "{name} must run rendezvous peers concurrently"
            );
        }
    }
}
