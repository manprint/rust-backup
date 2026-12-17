//! Where a transfer's time went, so a slow run names its own bottleneck.
//!
//! The source sends under backpressure: a chunk write waits until the
//! destination has room for it (I-BANDWIDTH), and `--max-rate` makes it wait
//! on purpose. Whatever else it spent in the transfer, it spent reading the
//! source backend. The destination likewise either waits for the next chunk to
//! arrive or writes what arrived into its backend. Each side logs its split
//! once per plan — once per segment of a segmented run — and the largest share
//! is the bottleneck: the progress line's rate alone cannot say which side is
//! slow, and two targets that slow down together look identical in it.

use std::time::{Duration, Instant};

use tracing::info;

use crate::progress::human_duration;

/// The source's transfer time, accumulated by the session's paced sink.
#[derive(Debug, Clone)]
pub(crate) struct SourceClock {
    started: Instant,
    /// Inside a chunk write: the channel had no room (destination or network).
    channel: Duration,
    /// Held back by `--max-rate`.
    rate: Duration,
}

impl SourceClock {
    pub(crate) fn start() -> Self {
        Self {
            started: Instant::now(),
            channel: Duration::ZERO,
            rate: Duration::ZERO,
        }
    }

    pub(crate) fn channel(&mut self, waited: Duration) {
        self.channel = self.channel.saturating_add(waited);
    }

    pub(crate) fn rate(&mut self, waited: Duration) {
        self.rate = self.rate.saturating_add(waited);
    }

    pub(crate) fn split(&self) -> SourceSplit {
        self.split_at(Instant::now())
    }

    fn split_at(&self, now: Instant) -> SourceSplit {
        let total = now.saturating_duration_since(self.started);
        let channel = self.channel.min(total);
        let rate = self.rate.min(total.saturating_sub(channel));
        SourceSplit {
            total,
            reading: total.saturating_sub(channel).saturating_sub(rate),
            channel,
            rate,
        }
    }
}

/// How a source's transfer time divides.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SourceSplit {
    pub(crate) total: Duration,
    /// Reading the source backend (and everything else the module does
    /// between two chunk writes).
    pub(crate) reading: Duration,
    /// Waiting for the destination and the network to take a chunk.
    pub(crate) channel: Duration,
    /// Waiting on `--max-rate`.
    pub(crate) rate: Duration,
}

impl SourceSplit {
    /// The largest share, named for the log.
    pub(crate) fn bound(&self) -> &'static str {
        if self.rate > self.reading && self.rate > self.channel {
            "max-rate"
        } else if self.channel > self.reading {
            "destination and network"
        } else {
            "source reads"
        }
    }

    pub(crate) fn line(&self) -> String {
        format!(
            "transfer time {}: reading the source {} ({}%), waiting for the destination and the \
             network {} ({}%), held back by --max-rate {} ({}%)",
            span(self.total),
            span(self.reading),
            share(self.reading, self.total),
            span(self.channel),
            share(self.channel, self.total),
            span(self.rate),
            share(self.rate, self.total),
        )
    }

    pub(crate) fn log(&self, segment: Option<String>) {
        info!(
            segment,
            bound_by = self.bound(),
            reading_source_secs = self.reading.as_secs(),
            waiting_destination_secs = self.channel.as_secs(),
            max_rate_secs = self.rate.as_secs(),
            "{}",
            self.line()
        );
    }
}

/// The destination's restore time, accumulated by the session's clocked
/// chunk source around the module's `stream_in`.
#[derive(Debug, Clone)]
pub(crate) struct DestinationClock {
    started: Instant,
    /// The module asked for its first chunk.
    first: Option<Instant>,
    /// The stream's end (or its failure) reached the module.
    ended: Option<Instant>,
    /// Inside `next()`, waiting for a chunk to arrive.
    waiting: Duration,
}

impl DestinationClock {
    pub(crate) fn start() -> Self {
        Self {
            started: Instant::now(),
            first: None,
            ended: None,
            waiting: Duration::ZERO,
        }
    }

    /// One `next()` call ran from `from` to `to`; `ended` when it returned the
    /// end of the stream or an error.
    pub(crate) fn waited(&mut self, from: Instant, to: Instant, ended: bool) {
        self.first.get_or_insert(from);
        if self.ended.is_none() {
            self.waiting = self
                .waiting
                .saturating_add(to.saturating_duration_since(from));
            if ended {
                self.ended = Some(to);
            }
        }
    }

    pub(crate) fn split(&self) -> DestinationSplit {
        self.split_at(Instant::now())
    }

    fn split_at(&self, now: Instant) -> DestinationSplit {
        let first = self.first.unwrap_or(now).max(self.started);
        let ended = self.ended.unwrap_or(now).max(first);
        let receiving = ended.saturating_duration_since(first);
        let waiting = self.waiting.min(receiving);
        DestinationSplit {
            preparing: first.saturating_duration_since(self.started),
            receiving,
            waiting,
            writing: receiving.saturating_sub(waiting),
            finishing: now.saturating_duration_since(ended),
        }
    }
}

/// How a destination's restore time divides.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DestinationSplit {
    /// Before the module asked for its first chunk (structure, listings).
    pub(crate) preparing: Duration,
    /// From the first chunk asked for to the end of the stream.
    pub(crate) receiving: Duration,
    /// Of `receiving`: waiting for the source and the network.
    pub(crate) waiting: Duration,
    /// Of `receiving`: writing into the destination backend.
    pub(crate) writing: Duration,
    /// After the last byte (indexes, constraints, writes still in flight).
    pub(crate) finishing: Duration,
}

impl DestinationSplit {
    pub(crate) fn total(&self) -> Duration {
        self.preparing
            .saturating_add(self.receiving)
            .saturating_add(self.finishing)
    }

    /// The larger share of the receiving window, named for the log.
    pub(crate) fn bound(&self) -> &'static str {
        if self.waiting > self.writing {
            "source and network"
        } else {
            "destination writes"
        }
    }

    pub(crate) fn line(&self) -> String {
        format!(
            "restore time {}: preparing {}, receiving {} (waiting for the source and the network \
             {} ({}%), writing to the destination {} ({}%)), finishing after the last byte {}",
            span(self.total()),
            span(self.preparing),
            span(self.receiving),
            span(self.waiting),
            share(self.waiting, self.receiving),
            span(self.writing),
            share(self.writing, self.receiving),
            span(self.finishing),
        )
    }

    pub(crate) fn log(&self, segment: Option<String>) {
        info!(
            segment,
            bound_by = self.bound(),
            preparing_secs = self.preparing.as_secs(),
            waiting_source_secs = self.waiting.as_secs(),
            writing_secs = self.writing.as_secs(),
            finishing_secs = self.finishing.as_secs(),
            "{}",
            self.line()
        );
    }
}

fn span(duration: Duration) -> String {
    human_duration(duration.as_secs_f64())
}

/// `part` as a whole percentage of `total`; 0 of nothing.
fn share(part: Duration, total: Duration) -> u64 {
    if total.is_zero() {
        return 0;
    }
    ((part.as_secs_f64() / total.as_secs_f64()) * 100.0).round() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: Duration = Duration::from_secs(1);

    #[test]
    fn the_source_split_adds_up_and_names_the_largest_share() {
        let mut clock = SourceClock::start();
        let started = clock.started;
        clock.channel(60 * S);
        clock.rate(10 * S);
        let split = clock.split_at(started + 100 * S);
        assert_eq!(split.total, 100 * S);
        assert_eq!(split.reading, 30 * S);
        assert_eq!(split.channel, 60 * S);
        assert_eq!(split.rate, 10 * S);
        assert_eq!(split.bound(), "destination and network");
        assert!(split.line().contains("(60%)"), "{}", split.line());

        let mut capped = SourceClock::start();
        capped.rate(70 * S);
        let split = capped.split_at(capped.started + 100 * S);
        assert_eq!(split.bound(), "max-rate");

        let reading = SourceClock::start();
        let split = reading.split_at(reading.started + 100 * S);
        assert_eq!(split.reading, 100 * S);
        assert_eq!(split.bound(), "source reads");
    }

    /// Waits measured with a coarser clock than the total never make a share
    /// negative or the parts exceed the whole.
    #[test]
    fn the_source_split_never_exceeds_its_total() {
        let mut clock = SourceClock::start();
        clock.channel(80 * S);
        clock.rate(80 * S);
        let split = clock.split_at(clock.started + 100 * S);
        assert_eq!(split.channel + split.rate + split.reading, split.total);
        assert_eq!(split.reading, Duration::ZERO);
    }

    #[test]
    fn the_destination_split_separates_preparing_receiving_and_finishing() {
        let mut clock = DestinationClock::start();
        let t0 = clock.started;
        // 5 s of structure before the first chunk is asked for.
        clock.waited(t0 + 5 * S, t0 + 8 * S, false);
        clock.waited(t0 + 10 * S, t0 + 20 * S, false);
        clock.waited(t0 + 30 * S, t0 + 35 * S, true);
        // Asked again after the end: not receiving any more.
        clock.waited(t0 + 36 * S, t0 + 40 * S, true);
        let split = clock.split_at(t0 + 95 * S);
        assert_eq!(split.preparing, 5 * S);
        assert_eq!(split.receiving, 30 * S);
        assert_eq!(split.waiting, 18 * S);
        assert_eq!(split.writing, 12 * S);
        assert_eq!(split.finishing, 60 * S);
        assert_eq!(split.total(), 95 * S);
        assert_eq!(split.bound(), "source and network");
        assert!(split.line().contains("(60%)"), "{}", split.line());
    }

    #[test]
    fn a_destination_that_never_read_has_only_preparation() {
        let clock = DestinationClock::start();
        let split = clock.split_at(clock.started + 7 * S);
        assert_eq!(split.preparing, 7 * S);
        assert_eq!(split.receiving, Duration::ZERO);
        assert_eq!(split.finishing, Duration::ZERO);
        assert_eq!(split.bound(), "destination writes");
    }
}
