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
    pub fn from_yaml(text: &str) -> Result<Self> {
        serde_norway::from_str(text).map_err(|e| BackupError::Config(format!("YAML parse: {e}")))
    }

    /// Load a session config from a YAML file path.
    pub fn from_path(path: &str) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| BackupError::Config(format!("read {path}: {e}")))?;
        Self::from_yaml(&text)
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
