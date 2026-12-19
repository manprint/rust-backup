# Modules

Each backup module is its own crate implementing `rb_core::BackupModule`. A module
supplies: a connection-params struct, a plan-payload struct (the module-specific part
of `BackupPlan.payload`), a `Source` (read-only analyze + stream out), and a
`Destination` (validate + stream in).

| Module | Crate | Versions | Driver | Status |
|--------|-------|----------|--------|--------|
| postgres | `rb-postgres` | 10+ | `tokio-postgres` (pure Rust) | complete; live matrix 10–19 + cross-major pairs green — limits in [POSTGRES.md](POSTGRES.md) |
| mongodb | `rb-mongodb` | 4..=9 | `mongodb` (pure Rust) | complete; live matrix 4–9 + cross-major pairs green — limits in [MONGODB.md](MONGODB.md) |
| filesystem | `rb-filesystem` | POSIX | `std` + `nix` | complete; privileged metadata, netns and ENOSPC e2e green — limits in [FILESYSTEM.md](FILESYSTEM.md) |
| s3 | `rb-s3` | AWS S3 / MinIO | `aws-sdk-s3` | complete; MinIO matrix green, real AWS credential-gated — limits in [S3.md](S3.md) |

## Adding a new module (I-MODULAR)

1. `cargo new --lib crates/rb-<name>`, depend on `rb-core`.
2. Define `Params` (serde) + `<Name>Plan` payload (serde).
3. `impl Source` (`analyze`, `stream_out`, `fingerprint`) — **read-only**. The
   runner measures `fingerprint` before the run and again after it, on every
   exit path: success, failure, and a pipeline that panicked (the source run is
   wrapped in `catch_unwind`). It must therefore stand on its own and not
   depend on anything `stream_out` left behind.
4. `impl Destination` (`validate`, `stream_in`). A check that protects what the
   destination already holds is a `Preflight::guard`, which a best-effort
   restore (`--dangerous-skip-verify`) never goes past. To support best effort,
   return the ledger from `best_effort()`, record each failure the restore can
   survive in it and go on, never remove what was written, and finish in
   `finish_unverified` what `verify` would have finished. The default
   `best_effort() = None` restores and verifies as always, so a module that
   does not support best effort must not accept `dangerous_skip_verify` among
   its params.
5. `impl BackupModule` + `pub fn module() -> Arc<dyn BackupModule>`.
6. Register it in the binary's module registry.
7. Add unit tests + an `e2e/` script. No change to `rb-core` is needed.

See `docs/plans/RUST_BACKUP_PLAN.md` for the per-module phase breakdown and the exact
catalogs/APIs each module introspects.
