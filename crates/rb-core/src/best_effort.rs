//! Best-effort restore: `--dangerous-skip-verify`.
//!
//! A destination opened with `dangerous_skip_verify` trades every guarantee of
//! the restore for its completion:
//!
//! * nothing is read back: [`crate::module::Destination::verify`] never runs,
//!   and both peers report the copy as NOT VERIFIED;
//! * a failure the run can survive — a statement the server refuses, an object
//!   it will not store, a file it cannot write, a preflight check that did not
//!   pass — is recorded here and the restore goes on with the next step;
//! * nothing is ever removed to undo the run: no database, collection, object
//!   or partial file it wrote. Only `--overwrite` deletes, and only what it
//!   always deleted, before the first payload byte.
//!
//! What it does not change: the source. The flag is the destination's alone,
//! the source stays read-only and audited exactly as in any other run, and the
//! preflight checks that protect what the destination already holds
//! ([`crate::plan::Preflight::guard`]) still refuse the plan.
//!
//! Each failure is logged as an `ERROR` line when it happens and listed again
//! in the report printed when the run ends ([`Failures::log_report`]). The run
//! ends with exit code 0 when it reached its end, whatever the report holds; it
//! fails only when it cannot go on at all — the channel to the source is lost,
//! the operator interrupts it.

use std::fmt::Display;
use std::sync::{Arc, Mutex};

use crate::error::Result;

/// Failures kept for the end-of-run report. The rest are counted; each of
/// them was logged in its own `ERROR` line when it happened.
pub const REPORTED_FAILURES: usize = 1_000;

/// Failures one verification report carries to the source peer.
pub const PEER_FAILURES: usize = 100;

/// Longest failure line kept: enough for a path, a key or a statement and why.
const MAX_FAILURE_BYTES: usize = 2 * 1024;

/// The failures of one best-effort restore, shared by the module that hits
/// them and the session that reports them. Cloning shares the ledger.
#[derive(Clone, Debug, Default)]
pub struct Failures(Arc<Mutex<Ledger>>);

#[derive(Debug, Default)]
struct Ledger {
    total: u64,
    listed: Vec<String>,
}

impl Failures {
    /// An empty ledger.
    pub fn new() -> Self {
        Self::default()
    }

    /// Record that `what` failed with `error`, and say so at once in an
    /// `ERROR` line. The run goes on: that is the caller's promise.
    pub fn record(&self, what: impl Display, error: impl Display) {
        let line = bounded(&crate::plan::printable(&format!("{what}: {error}")));
        tracing::error!("best-effort restore (--dangerous-skip-verify), going on: {line}");
        let mut ledger = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        ledger.total = ledger.total.saturating_add(1);
        if ledger.listed.len() < REPORTED_FAILURES {
            ledger.listed.push(line);
        }
    }

    /// Record `error` with its whole cause chain: a driver's own message is
    /// often only in the cause (`db error: ERROR: …`).
    pub fn record_error(&self, what: impl Display, error: &(dyn std::error::Error + 'static)) {
        self.record(what, chain(error));
    }

    /// `result`'s value, or `None` once its error is recorded as `what`.
    pub fn tolerate<T>(&self, what: impl Display, result: Result<T>) -> Option<T> {
        match result {
            Ok(value) => Some(value),
            Err(error) => {
                self.record_error(what, &error);
                None
            }
        }
    }

    /// Failures recorded so far.
    pub fn total(&self) -> u64 {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .total
    }

    /// Failures recorded since `mark` (an earlier [`Failures::total`]): their
    /// number, and the first [`PEER_FAILURES`] of them that the report still
    /// lists.
    pub fn since(&self, mark: u64) -> (u64, Vec<String>) {
        let ledger = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let count = ledger.total.saturating_sub(mark);
        let first = usize::try_from(mark).unwrap_or(usize::MAX);
        let lines = ledger
            .listed
            .iter()
            .skip(first)
            .take(PEER_FAILURES)
            .cloned()
            .collect();
        (count, lines)
    }

    /// The end-of-run report: every failure the run went on past, one line
    /// each (the first [`REPORTED_FAILURES`] of them), or that there were
    /// none. `finished` says whether the run reached its end.
    pub fn render_report(&self, finished: bool) -> String {
        let ledger = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut out = String::new();
        let rule = "==========================================================================";
        out.push_str(rule);
        out.push('\n');
        out.push_str(if finished {
            "  BEST-EFFORT RESTORE REPORT (--dangerous-skip-verify): run completed, NOT VERIFIED\n"
        } else {
            "  BEST-EFFORT RESTORE REPORT (--dangerous-skip-verify): run STOPPED, NOT VERIFIED\n"
        });
        out.push_str(rule);
        out.push('\n');
        if ledger.total == 0 {
            out.push_str(
                "  no failure was recorded while restoring. Nothing was read back: the copy is\n  \
                 complete as far as the restore could tell, but it is not verified.\n",
            );
        } else {
            out.push_str(&format!(
                "  {} failure(s) recorded; the restore went on past each of them, and kept\n  \
                 everything it wrote. What failed:\n",
                ledger.total
            ));
            for (index, line) in ledger.listed.iter().enumerate() {
                out.push_str(&format!("  {:>4}. {line}\n", index + 1));
            }
            let unlisted = ledger.total.saturating_sub(ledger.listed.len() as u64);
            if unlisted > 0 {
                out.push_str(&format!(
                    "  … and {unlisted} more, each in its own ERROR line above\n"
                ));
            }
        }
        out.push_str(rule);
        out
    }

    /// Print [`Failures::render_report`]: as a warning when the run completed
    /// without a failure, as an error otherwise.
    pub fn log_report(&self, finished: bool) {
        let report = self.render_report(finished);
        if finished && self.total() == 0 {
            tracing::warn!("\n{report}");
        } else {
            tracing::error!("\n{report}");
        }
    }
}

/// `error` and every cause below it, `: `-separated.
pub fn chain(error: &(dyn std::error::Error + 'static)) -> String {
    let mut out = error.to_string();
    let mut cause = error.source();
    while let Some(next) = cause {
        let text = next.to_string();
        if !out.contains(&text) {
            out.push_str(": ");
            out.push_str(&text);
        }
        cause = next.source();
    }
    out
}

/// `line`, cut to [`MAX_FAILURE_BYTES`] at a character boundary.
fn bounded(line: &str) -> String {
    if line.len() <= MAX_FAILURE_BYTES {
        return line.to_string();
    }
    let mut end = MAX_FAILURE_BYTES;
    while !line.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &line[..end])
}

/// For a module holding an optional ledger: `result`'s value; or, in a
/// best-effort run, `None` once its error is recorded as `what`; or the error
/// itself in any other run.
pub fn tolerate<T>(
    best_effort: Option<&Failures>,
    what: impl FnOnce() -> String,
    result: Result<T>,
) -> Result<Option<T>> {
    match (result, best_effort) {
        (Ok(value), _) => Ok(Some(value)),
        (Err(error), Some(failures)) => {
            failures.record_error(what(), &error);
            Ok(None)
        }
        (Err(error), None) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{BackupError, Phase};

    #[test]
    fn failures_are_counted_listed_and_reported_since_a_mark() {
        let failures = Failures::new();
        failures.record("object \"a\"", "access denied");
        let mark = failures.total();
        failures.record("object \"b\"", "access denied");
        failures.record("table public.t", "duplicate key");
        assert_eq!(failures.total(), 3);
        let (count, lines) = failures.since(mark);
        assert_eq!(count, 2);
        assert_eq!(
            lines,
            vec![
                "object \"b\": access denied".to_string(),
                "table public.t: duplicate key".to_string()
            ]
        );
        let report = failures.render_report(true);
        assert!(report.contains("run completed, NOT VERIFIED"), "{report}");
        assert!(report.contains("3 failure(s) recorded"), "{report}");
        assert!(
            report.contains("   1. object \"a\": access denied"),
            "{report}"
        );
        assert!(
            report.contains("   3. table public.t: duplicate key"),
            "{report}"
        );
        assert!(failures.render_report(false).contains("run STOPPED"));
    }

    #[test]
    fn a_clean_best_effort_run_still_says_it_is_not_verified() {
        let report = Failures::new().render_report(true);
        assert!(report.contains("no failure was recorded"), "{report}");
        assert!(report.contains("not verified"), "{report}");
    }

    #[test]
    fn the_report_lists_a_bounded_number_and_counts_the_rest() {
        let failures = Failures::new();
        for index in 0..REPORTED_FAILURES + 7 {
            failures.record(format!("item {index}"), "refused");
        }
        let report = failures.render_report(true);
        assert!(report.contains("… and 7 more"), "{report}");
        let (count, lines) = failures.since(0);
        assert_eq!(count, (REPORTED_FAILURES + 7) as u64);
        assert_eq!(lines.len(), PEER_FAILURES);
    }

    #[test]
    fn a_failure_line_is_printable_and_bounded() {
        let failures = Failures::new();
        failures.record("key \u{1b}[31mred", "x".repeat(10 * 1024));
        let (_, lines) = failures.since(0);
        assert!(!lines[0].contains('\u{1b}'), "{:?}", lines[0]);
        assert!(lines[0].len() <= MAX_FAILURE_BYTES + '…'.len_utf8());
    }

    #[test]
    fn tolerate_records_only_in_a_best_effort_run() {
        let failures = Failures::new();
        let failed = || -> Result<u32> { Err(BackupError::phase(Phase::Apply, "refused")) };
        assert_eq!(
            tolerate(Some(&failures), || "step".to_string(), failed()).unwrap(),
            None
        );
        assert_eq!(failures.total(), 1);
        assert!(tolerate(None, || "step".to_string(), failed()).is_err());
        assert_eq!(
            tolerate(None, || "step".to_string(), Ok(5)).unwrap(),
            Some(5)
        );
        assert_eq!(failures.tolerate("step", Ok(6)), Some(6));
    }

    #[test]
    fn the_chain_names_every_cause_once() {
        let error = BackupError::phase_src(
            Phase::Apply,
            "apply DDL: CREATE TABLE t ()",
            anyhow::anyhow!("relation \"t\" already exists"),
        );
        assert_eq!(
            chain(&error),
            "[Apply] apply DDL: CREATE TABLE t (): relation \"t\" already exists"
        );
    }
}
