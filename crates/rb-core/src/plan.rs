//! The backup plan: a complete, self-describing artifact produced by the source
//! and consumed by the destination.
//!
//! INVARIANT (self-contained): the plan MUST carry everything the destination
//! needs to (a) validate it can perform the restore and (b) interpret the
//! subsequent byte stream — without any further round-trip to the source. The
//! module-specific details live in [`BackupPlan::payload`] (opaque to the core).

use serde::{Deserialize, Serialize};

/// Wire/format version of the plan structure. Bump on breaking changes; the
/// destination rejects a plan whose `format_version` it does not understand.
pub const PLAN_FORMAT_VERSION: u16 = 1;

/// Format version of a plan that is one segment of a segmented run
/// ([`BackupPlan::segment`]). A build that predates segmented runs knows only
/// [`PLAN_FORMAT_VERSION`] and refuses such a plan at once: it would otherwise
/// restore the first segment, certify it, and stop — a partial copy that looks
/// complete. A run that fits one plan keeps [`PLAN_FORMAT_VERSION`], so it
/// still restores on an older destination.
pub const SEGMENTED_PLAN_FORMAT_VERSION: u16 = 2;

/// Format version of a plan that is one segment of a *progressive* segmented
/// run (1.7.0): the source cuts its segments while it is still listing itself,
/// so a segment does not know how many follow it. Every segment but the last
/// has `count == 0` and no run totals; the last says it is
/// ([`PlanSegment::last`]) and carries the count and the totals. A build that
/// predates progressive runs refuses such a plan at its preflight, before it
/// writes anything: it would otherwise wait for a segment count it never gets.
pub const PROGRESSIVE_PLAN_FORMAT_VERSION: u16 = 3;

/// The most segments one run may have: at [`crate::module::SEGMENT_ITEMS`]
/// items each, five hundred million items. The destination keeps one small
/// report per segment until the run ends.
pub const MAX_RUN_SEGMENTS: u32 = 10_000;

/// The longest run id a segment may carry.
pub const MAX_RUN_ID_BYTES: usize = 128;

/// Where a plan stands in a segmented run.
///
/// A source too large for one plan ([`crate::channel::MAX_PLAN_ITEMS`]) is cut
/// into consecutive segments, each a complete, self-contained plan for one
/// contiguous part of the source, sent one after the other over the same
/// channel. The destination restores and verifies each before the next is
/// sent; the source audits each segment before and after, and the whole run
/// once more after the last one.
///
/// Two shapes. A run laid out up front ([`SEGMENTED_PLAN_FORMAT_VERSION`])
/// knows its count and totals from its first segment. A progressive run
/// ([`PROGRESSIVE_PLAN_FORMAT_VERSION`]) is cut while the source is still
/// being listed: `count`, `run_items` and `run_bytes` are `0` until the last
/// segment, which sets [`PlanSegment::last`] and carries all three.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct PlanSegment {
    /// The same for every segment of one run, and different from another
    /// run's: the destination refuses a segment of some other run.
    pub run_id: String,
    /// 0-based position of this segment.
    pub index: u32,
    /// How many segments the run has; `0` on a progressive run's segments
    /// before the last.
    pub count: u32,
    /// Plan items of the whole run, as the source counted them when it cut the
    /// segments (progress only; each segment is checked on its own); `0` on a
    /// progressive run's segments before the last.
    pub run_items: u64,
    /// Payload bytes of the whole run, likewise.
    pub run_bytes: u64,
    /// A progressive run's last segment. Never set in a run laid out up front,
    /// whose `count` says where it ends; omitted from the wire when unset, so
    /// such a segment serializes as it always did.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub last: bool,
}

impl PlanSegment {
    /// Whether this segment belongs to a progressive run.
    pub fn is_progressive(&self) -> bool {
        self.last || self.count == 0
    }

    /// The plan format a segment of this shape travels in.
    pub fn format_version(&self) -> u16 {
        if self.is_progressive() {
            PROGRESSIVE_PLAN_FORMAT_VERSION
        } else {
            SEGMENTED_PLAN_FORMAT_VERSION
        }
    }

    /// Whether this is the run's last segment.
    pub fn is_last(&self) -> bool {
        self.last || (self.count != 0 && self.index.saturating_add(1) == self.count)
    }

    /// Whether `next` is the segment that follows this one in the same run.
    ///
    /// In a run laid out up front every segment repeats the count and totals.
    /// In a progressive run every segment but the last has none, and only the
    /// last may carry them.
    pub fn is_followed_by(&self, next: &PlanSegment) -> bool {
        if self.is_last()
            || next.run_id != self.run_id
            || Some(next.index) != self.index.checked_add(1)
        {
            return false;
        }
        if self.is_progressive() {
            next.is_progressive() && (next.last || (next.run_items == 0 && next.run_bytes == 0))
        } else {
            !next.is_progressive()
                && next.count == self.count
                && next.run_items == self.run_items
                && next.run_bytes == self.run_bytes
        }
    }

    /// `k/N`, 1-based, for the operator; `k/?` while a progressive run does
    /// not know its count yet.
    pub fn position(&self) -> String {
        position(self.index, self.count)
    }

    /// The position of the segment after this one.
    pub fn next_position(&self) -> String {
        position(self.index.saturating_add(1), self.count)
    }
}

/// `k/N` for 0-based segment `index` of `count`, `k/?` when `count` is `0`.
pub fn position(index: u32, count: u32) -> String {
    if count == 0 {
        format!("{}/?", u64::from(index) + 1)
    } else {
        format!("{}/{count}", u64::from(index) + 1)
    }
}

/// Backup operation mode. Extensible: new modes (incremental, snapshot, PITR…)
/// are added here without breaking existing ones.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum BackupMode {
    /// Full 1:1 copy — destination becomes byte/logical-equivalent to source.
    Copy1to1,
    /// Full copy of a source that stays online (`--hot-backup`). The source
    /// is NOT audited for immutability: its live state moves on while it is
    /// read. What the copy is consistent with is the module's: PostgreSQL reads
    /// one snapshot per database; MongoDB, S3 and the filesystem copy every
    /// item as it is when it is read, and an item found changed or removed by
    /// then is skipped ([`crate::channel::ChunkSink::skip_item`]) rather than
    /// failing the run. The destination is verified against what the source
    /// sent. It restores such a plan only when its own operator accepted it too
    /// ([`crate::module::Destination::accepts_hot_backup`]). A build that
    /// predates this variant cannot decode the plan and refuses it.
    HotSnapshot,
}

/// One ordered unit of work in the plan (a table, a collection, a file, an
/// object…). The `meta` field carries module-specific detail.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct PlanItem {
    /// Stable id used to tag chunks on the wire.
    pub id: u32,
    /// Restore ordering (lower applies first; e.g. roles before grants).
    pub ordinal: u32,
    /// Module-defined kind ("table", "collection", "file", "object", "role"…).
    pub kind: String,
    /// Human-readable name shown in the plan display.
    pub name: String,
    /// Best-effort size estimate in bytes (for progress + preflight).
    pub estimated_bytes: u64,
    /// Module-specific item detail (column types, file mode/uid/gid, etc.).
    #[serde(default)]
    pub meta: serde_json::Value,
}

/// Integrity expectations for the streamed payload.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct IntegritySpec {
    /// Hash algorithm. Currently always `"blake3"`.
    pub algorithm: String,
    /// Whether each item is independently hashed/verified.
    pub per_item: bool,
}

impl Default for IntegritySpec {
    fn default() -> Self {
        IntegritySpec {
            algorithm: "blake3".to_string(),
            per_item: true,
        }
    }
}

/// The complete backup plan. Produced by [`crate::module::Source::analyze`],
/// shown to the user, validated by [`crate::module::Destination::validate`].
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct BackupPlan {
    /// Plan structure version. See [`PLAN_FORMAT_VERSION`].
    pub format_version: u16,
    /// Module that produced this plan ("postgres", "mongodb", …).
    pub module: String,
    /// Operation mode.
    pub mode: BackupMode,
    /// RFC3339 creation timestamp (set by the caller; core does not read a clock).
    pub created_at: String,
    /// Human-readable one-paragraph summary of what will be copied.
    pub source_summary: String,
    /// Ordered restore units.
    pub items: Vec<PlanItem>,
    /// Total estimated payload size across all items.
    pub estimated_bytes: u64,
    /// Integrity expectations.
    pub integrity: IntegritySpec,
    /// Module-specific descriptor — opaque to the core; everything the
    /// destination module needs to perform the restore (DDL, role defs, ACLs,
    /// index specs, fs metadata, bucket policy…).
    pub payload: serde_json::Value,
    /// Set when the plan is one segment of a segmented run (and then
    /// `format_version` is [`SEGMENTED_PLAN_FORMAT_VERSION`]); absent from the
    /// wire otherwise, so a single plan encodes exactly as before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub segment: Option<PlanSegment>,
}

impl BackupPlan {
    /// Render a human-readable summary listing every item (`plan` dry-run).
    pub fn render(&self) -> String {
        self.render_items(usize::MAX)
    }

    /// As [`Self::render`], listing at most [`RENDER_SUMMARY_ITEMS`] items.
    ///
    /// For the run log and the accept prompt: at the item ceiling the full
    /// listing is 200 000 lines on each peer, which buries the preflight
    /// checks and the prompt it is printed above.
    pub fn render_summary(&self) -> String {
        self.render_items(RENDER_SUMMARY_ITEMS)
    }

    fn render_items(&self, limit: usize) -> String {
        let mut out = String::new();
        out.push_str(&format!(
            "Backup plan  module={}  mode={:?}  created={}\n",
            printable(&self.module),
            self.mode,
            printable(&self.created_at)
        ));
        out.push_str(&format!("  {}\n", printable(&self.source_summary)));
        match &self.segment {
            Some(segment) if segment.is_progressive() && !segment.last => {
                out.push_str(&format!(
                    "  segment {} of one run, cut while the source is still being listed\n",
                    segment.position(),
                ));
            }
            Some(segment) => {
                out.push_str(&format!(
                    "  segment {} of one run: {} item(s), about {} in the whole run\n",
                    segment.position(),
                    segment.run_items,
                    human_bytes(segment.run_bytes)
                ));
            }
            None => {}
        }
        out.push_str(&format!(
            "  items: {}   estimated: {}   integrity: {}\n",
            self.items.len(),
            human_bytes(self.estimated_bytes),
            printable(&self.integrity.algorithm),
        ));
        for it in self.items.iter().take(limit) {
            out.push_str(&format!(
                "    [{:>3}] {:<10} {:<40} {}\n",
                it.id,
                printable(&it.kind),
                printable(&it.name),
                human_bytes(it.estimated_bytes)
            ));
        }
        if self.items.len() > limit {
            out.push_str(&format!(
                "    … and {} more item(s); `rust-backup plan` lists them all\n",
                self.items.len() - limit
            ));
        }
        out
    }
}

/// Items listed by [`BackupPlan::render_summary`].
pub const RENDER_SUMMARY_ITEMS: usize = 50;

/// `text` with control characters escaped.
///
/// Plan text is the peer's, and item names are whatever the source backend
/// holds: a file called `x\nRESTORE VERIFIED` must not print a line of its own
/// in the log an operator reads, nor drive the terminal with escape sequences.
pub(crate) fn printable(text: &str) -> std::borrow::Cow<'_, str> {
    if text.chars().any(char::is_control) {
        text.chars()
            .flat_map(|c| {
                if c.is_control() {
                    c.escape_default().collect::<Vec<_>>()
                } else {
                    vec![c]
                }
            })
            .collect::<String>()
            .into()
    } else {
        text.into()
    }
}

impl PlanItem {
    /// Whether this item must emit an [`crate::channel::ChunkEvent::ItemEnd`].
    ///
    /// Most plan items carry data. Modules with metadata-only entries (for
    /// example filesystem directories and symlinks) opt out with
    /// `meta: {"expects_data": false}`. Keeping this convention in the opaque
    /// metadata avoids a plan-format compatibility break while making the core
    /// completion check unambiguous.
    pub fn expects_data(&self) -> bool {
        self.meta
            .get("expects_data")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(true)
    }
}

/// One preflight check result on the destination side.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct PreflightCheck {
    pub name: String,
    pub passed: bool,
    pub detail: String,
    /// The check protects what the destination already holds, or a part of
    /// the backend no restore may write ([`Preflight::guard`]): even a
    /// best-effort restore (`--dangerous-skip-verify`) stops when it fails.
    #[serde(default)]
    pub guard: bool,
}

/// Aggregate destination preflight result. The transfer only proceeds when
/// `ok == true`.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Preflight {
    pub ok: bool,
    pub checks: Vec<PreflightCheck>,
    /// Destination free space if known (bytes).
    pub available_bytes: Option<u64>,
}

impl Preflight {
    /// A passing preflight with no recorded checks.
    pub fn pass() -> Self {
        Preflight {
            ok: true,
            checks: Vec::new(),
            available_bytes: None,
        }
    }

    /// Add a check and fold its result into `ok`.
    pub fn check(
        mut self,
        name: impl Into<String>,
        passed: bool,
        detail: impl Into<String>,
    ) -> Self {
        self.ok &= passed;
        self.checks.push(PreflightCheck {
            name: name.into(),
            passed,
            detail: detail.into(),
            guard: false,
        });
        self
    }

    /// Add a check that guards the destination: what it already holds — a
    /// database, a collection, an object, a file that `--overwrite` alone may
    /// replace — or a part of the backend no restore may write. Folded into
    /// `ok` like any check; unlike the others, a best-effort restore
    /// (`--dangerous-skip-verify`) does not go past it when it fails.
    pub fn guard(
        mut self,
        name: impl Into<String>,
        passed: bool,
        detail: impl Into<String>,
    ) -> Self {
        self.ok &= passed;
        self.checks.push(PreflightCheck {
            name: name.into(),
            passed,
            detail: detail.into(),
            guard: true,
        });
        self
    }

    /// The failed checks a best-effort restore goes past, when every failed
    /// check is one it may go past; `None` when a guard failed
    /// ([`Preflight::guard`]).
    pub fn overridable_failures(&self) -> Option<Vec<&PreflightCheck>> {
        let failed: Vec<&PreflightCheck> =
            self.checks.iter().filter(|check| !check.passed).collect();
        if failed.iter().any(|check| check.guard) {
            None
        } else {
            Some(failed)
        }
    }
}

/// Render at most a few entries of a fault list plus the total, so a preflight
/// or verification line stays readable for a plan at the item ceiling.
pub fn summarize(entries: &[String]) -> String {
    const SHOWN: usize = 5;
    if entries.len() <= SHOWN {
        return entries.join(", ");
    }
    format!(
        "{}, and {} more",
        entries[..SHOWN].join(", "),
        entries.len() - SHOWN
    )
}

/// Format a byte count compactly (KiB/MiB/GiB).
pub fn human_bytes(n: u64) -> String {
    const U: &[&str] = &["B", "KiB", "MiB", "GiB", "TiB"];
    let mut f = n as f64;
    let mut i = 0;
    while f >= 1024.0 && i < U.len() - 1 {
        f /= 1024.0;
        i += 1;
    }
    if i == 0 {
        format!("{n} B")
    } else {
        format!("{f:.2} {}", U[i])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan_of(names: &[String]) -> BackupPlan {
        BackupPlan {
            format_version: PLAN_FORMAT_VERSION,
            module: "filesystem".into(),
            mode: BackupMode::Copy1to1,
            created_at: "now".into(),
            source_summary: "tree".into(),
            items: names
                .iter()
                .enumerate()
                .map(|(id, name)| PlanItem {
                    id: id as u32,
                    ordinal: id as u32,
                    kind: "file".into(),
                    name: name.clone(),
                    estimated_bytes: 1,
                    meta: serde_json::Value::Null,
                })
                .collect(),
            estimated_bytes: names.len() as u64,
            integrity: IntegritySpec::default(),
            payload: serde_json::Value::Null,
            segment: None,
        }
    }

    #[test]
    fn the_logged_plan_is_bounded_and_the_dry_run_is_not() {
        let names: Vec<String> = (0..RENDER_SUMMARY_ITEMS + 7)
            .map(|i| format!("f{i}"))
            .collect();
        let plan = plan_of(&names);
        let summary = plan.render_summary();
        assert_eq!(summary.lines().count(), 3 + RENDER_SUMMARY_ITEMS + 1);
        assert!(summary.contains("and 7 more item(s)"), "{summary}");
        assert_eq!(plan.render().lines().count(), 3 + names.len());
    }

    #[test]
    fn a_plan_name_cannot_forge_a_log_line() {
        let plan = plan_of(&["x\nRESTORE VERIFIED\u{1b}[2J".to_string()]);
        let rendered = plan.render();
        assert_eq!(rendered.lines().count(), 4, "{rendered}");
        assert!(
            rendered.contains("x\\nRESTORE VERIFIED\\u{1b}[2J"),
            "{rendered}"
        );
    }

    /// Fault lists stay readable for a plan at the item ceiling.
    #[test]
    fn fault_summaries_are_bounded() {
        let many: Vec<String> = (0..100).map(|i| format!("k{i}")).collect();
        let rendered = summarize(&many);
        assert!(rendered.contains("and 95 more"), "{rendered}");
        assert_eq!(summarize(&many[..2]), "k0, k1");
        assert_eq!(summarize(&[]), "");
    }
}
