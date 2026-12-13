//! Global relay rate limit for the coordination server (`--relay-max-rate`).
//!
//! One [`RelayRateLimiter`] is shared by every relayed substream the server
//! splices, in both directions and across every channel, so the server never
//! relays more than the configured aggregate rate. The direct UDP/QUIC path
//! never traverses the server and is therefore never limited.
//!
//! The limit is applied by throttling *reads* ([`Throttled`]): a relay that may
//! not read leaves bytes in the yamux receive window, the window closes, the
//! sending peer's writes stall and, on the source, so do its backend reads
//! (I-BANDWIDTH). Nothing is buffered ahead of the limit.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{ready, Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::{sleep, Instant, Sleep};

/// Bytes per megabyte: the relay limit is expressed in decimal MB (10^6 B).
pub const BYTES_PER_MB: u64 = 1_000_000;

/// Largest single wait-then-read grant: once the bucket runs dry a reader sleeps
/// until this many bytes (or the whole burst, if smaller) are available, so a
/// throttled relay wakes for useful chunks instead of for every few bytes.
const MIN_GRANT: f64 = 16.0 * 1024.0;

/// Shortest sleep while throttled; below the timer's useful resolution.
const MIN_WAIT: Duration = Duration::from_millis(1);

/// Aggregate token bucket shared by every relayed substream.
///
/// Tokens are bytes. The bucket refills at `rate` bytes/s up to `burst`
/// (a tenth of a second of traffic, at least one byte). A read may proceed
/// whenever at least one token is available and is capped at the tokens on
/// hand; its actual size is charged afterwards. Concurrent readers may briefly
/// overdraw the bucket, which then goes negative and is repaid before anyone
/// reads again, so the long-run rate is exact.
#[derive(Debug)]
pub struct RelayRateLimiter {
    rate: f64,
    burst: f64,
    bucket: Mutex<Bucket>,
}

#[derive(Debug)]
struct Bucket {
    tokens: f64,
    last: Instant,
}

impl RelayRateLimiter {
    /// A limiter for `rate` bytes/second, or `None` when `rate` is zero
    /// (unlimited).
    pub fn new(rate: u64) -> Option<Arc<Self>> {
        if rate == 0 {
            return None;
        }
        let rate = rate as f64;
        let burst = (rate / 10.0).max(1.0);
        Some(Arc::new(Self {
            rate,
            burst,
            bucket: Mutex::new(Bucket {
                tokens: burst,
                last: Instant::now(),
            }),
        }))
    }

    /// The configured rate in bytes/second.
    pub fn rate(&self) -> u64 {
        self.rate as u64
    }

    fn bucket(&self) -> std::sync::MutexGuard<'_, Bucket> {
        // The critical sections below cannot panic; a poisoned lock still holds
        // a consistent bucket.
        self.bucket.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// How many of `want` bytes may be read now, or how long to wait first.
    fn allowance(&self, want: usize) -> Result<usize, Duration> {
        let mut bucket = self.bucket();
        let now = Instant::now();
        let elapsed = now.saturating_duration_since(bucket.last).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * self.rate).min(self.burst);
        bucket.last = now;
        if bucket.tokens >= 1.0 {
            // `tokens <= burst`, finite and >= 1: the cast cannot truncate to 0.
            Ok((bucket.tokens as usize).clamp(1, want.max(1)))
        } else {
            let target = MIN_GRANT.min(self.burst);
            let wait = Duration::from_secs_f64((target - bucket.tokens) / self.rate);
            Err(wait.max(MIN_WAIT))
        }
    }

    /// Charge `bytes` actually read.
    fn consume(&self, bytes: usize) {
        if bytes > 0 {
            self.bucket().tokens -= bytes as f64;
        }
    }
}

/// A stream whose reads are paced by an optional shared [`RelayRateLimiter`].
/// Writes pass straight through. Without a limiter it is a transparent wrapper.
pub struct Throttled<S> {
    inner: S,
    limiter: Option<Arc<RelayRateLimiter>>,
    sleep: Option<Pin<Box<Sleep>>>,
}

impl<S> Throttled<S> {
    /// Wrap `inner`, pacing its reads with `limiter` (if any).
    pub fn new(inner: S, limiter: Option<Arc<RelayRateLimiter>>) -> Self {
        Self {
            inner,
            limiter,
            sleep: None,
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Throttled<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let Some(limiter) = this.limiter.as_ref() else {
            return Pin::new(&mut this.inner).poll_read(cx, buf);
        };
        if buf.remaining() == 0 {
            return Pin::new(&mut this.inner).poll_read(cx, buf);
        }
        loop {
            if let Some(timer) = this.sleep.as_mut() {
                ready!(timer.as_mut().poll(cx));
                this.sleep = None;
            }
            match limiter.allowance(buf.remaining()) {
                Ok(allow) => {
                    // Read into the initialized prefix of the caller's buffer,
                    // capped at the grant (no `unsafe`, no extra copy).
                    let n = {
                        let slice = buf.initialize_unfilled_to(allow);
                        let mut limited = ReadBuf::new(slice);
                        ready!(Pin::new(&mut this.inner).poll_read(cx, &mut limited))?;
                        limited.filled().len()
                    };
                    buf.advance(n);
                    limiter.consume(n);
                    return Poll::Ready(Ok(()));
                }
                Err(wait) => this.sleep = Some(Box::pin(sleep(wait))),
            }
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Throttled<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{duplex, AsyncReadExt, AsyncWriteExt};

    #[test]
    fn zero_rate_is_unlimited() {
        assert!(RelayRateLimiter::new(0).is_none());
        assert_eq!(
            RelayRateLimiter::new(5 * BYTES_PER_MB).map(|l| l.rate()),
            Some(5_000_000)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn allowance_is_capped_by_burst_then_waits() {
        let limiter = RelayRateLimiter::new(1_000_000).expect("limited");
        // Starts full: a tenth of a second of traffic.
        assert_eq!(limiter.allowance(1 << 20), Ok(100_000));
        assert_eq!(limiter.allowance(10), Ok(10));
        limiter.consume(100_000);
        let wait = limiter.allowance(1).expect_err("bucket is empty");
        // Waits for a 16 KiB grant at 1 MB/s.
        assert!(wait >= Duration::from_millis(16) && wait <= Duration::from_millis(17));
        tokio::time::advance(Duration::from_secs(1)).await;
        // Refill never exceeds the burst.
        assert_eq!(limiter.allowance(1 << 20), Ok(100_000));
    }

    #[tokio::test(start_paused = true)]
    async fn overdraft_is_repaid_before_the_next_read() {
        let limiter = RelayRateLimiter::new(1_000).expect("limited");
        limiter.consume(1_100); // 100 tokens on hand, 1 000 overdrawn
        let wait = limiter.allowance(1).expect_err("in debt");
        assert!(wait >= Duration::from_millis(1_000), "wait {wait:?}");
    }

    /// Drain `total` bytes through a throttled reader and return the elapsed
    /// (virtual) time.
    async fn timed_transfer(limiter: Option<Arc<RelayRateLimiter>>, total: usize) -> Duration {
        let (mut tx, rx) = duplex(64 * 1024);
        let writer = tokio::spawn(async move {
            let chunk = vec![7u8; 32 * 1024];
            let mut left = total;
            while left > 0 {
                let n = left.min(chunk.len());
                tx.write_all(&chunk[..n]).await.expect("write");
                left -= n;
            }
        });
        let mut reader = Throttled::new(rx, limiter);
        let start = Instant::now();
        let mut buf = vec![0u8; 64 * 1024];
        let mut got = 0usize;
        while got < total {
            let n = reader.read(&mut buf).await.expect("read");
            assert!(n > 0, "unexpected EOF");
            assert!(buf[..n].iter().all(|b| *b == 7), "byte corrupted");
            got += n;
        }
        writer.await.expect("writer");
        assert_eq!(got, total);
        start.elapsed()
    }

    #[tokio::test(start_paused = true)]
    async fn throttled_read_paces_to_the_rate() {
        let limiter = RelayRateLimiter::new(2_000_000);
        // 10 MB at 2 MB/s, minus the initial 0.2 MB burst: ~4.9 s.
        let elapsed = timed_transfer(limiter, 10_000_000).await;
        assert!(
            elapsed >= Duration::from_millis(4_800) && elapsed <= Duration::from_millis(5_200),
            "elapsed {elapsed:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn without_a_limiter_reads_are_untouched() {
        let elapsed = timed_transfer(None, 10_000_000).await;
        assert_eq!(elapsed, Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn the_limit_is_shared_across_streams() {
        let limiter = RelayRateLimiter::new(2_000_000);
        let start = Instant::now();
        let a = tokio::spawn(timed_transfer(limiter.clone(), 5_000_000));
        let b = tokio::spawn(timed_transfer(limiter.clone(), 5_000_000));
        a.await.expect("a");
        b.await.expect("b");
        // 10 MB in total at an aggregate 2 MB/s: ~4.9 s, not ~2.4 s.
        let elapsed = start.elapsed();
        assert!(
            elapsed >= Duration::from_millis(4_800) && elapsed <= Duration::from_millis(5_300),
            "elapsed {elapsed:?}"
        );
    }
}
