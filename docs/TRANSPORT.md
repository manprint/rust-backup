# Transport contract

The coordination server accepts TCP control connections and multiplexes them with
yamux. Provider and consumer rendezvous on a channel id; the payload stream then
carries `Plan`, acknowledgement, ordered data frames, `StreamEnd`, `Done`, and a
final `VerificationAck`/`CompleteAckAck`/`VerificationComplete` handshake. After
validating the received stream, the destination reopens its persisted backend,
verifies the restorable catalog/metadata, rereads every data item, and reproduces
the source BLAKE3 commitments. Only then does it send the evidence-bearing
`VerificationAck`.
The source verifies its own full post-run fingerprint and sends
`CompleteAckAck`; the destination answers `VerificationComplete`. The source
then closes its side and the destination reads that close and closes in turn.
This explicit four-step exchange works consistently across relay and direct
QUIC streams and prevents a peer from treating an unobserved semantic
acknowledgement as success.

The destination is certified once it holds `CompleteAckAck`: its own read-back
proof and the source's audit acknowledgement are both in hand. The close that
follows only lets the source learn the verdict and leave, so a source close the
destination never sees — a connection error or a timeout instead of EOF — is
logged as a warning and does not fail, or roll back, the restore. The source,
for its part, does not exit the moment its close is queued: it waits up to
`CLOSE_LINGER` (10 s) for the destination's close, which proves its own
arrived. Exiting at once let a process end before QUIC sent its stream FIN and
`CONNECTION_CLOSE` (or before a lost packet was sent again); the destination
then saw only its 10 s QUIC idle timeout. Normally the wait is one round trip;
a 1.3.2 or older destination, which does not close in turn, ends it when its
process exits. The old
evidence-free `CompleteAck` can be decoded for a precise compatibility error but
is rejected as unsuccessful.

## Control-plane bounds

Every control frame is null-delimited JSON bounded by `MAX_FRAME_LENGTH`
(8 KiB, bore parity). The bound is enforced while *reading*, so a peer that
streams bytes without ever sending the delimiter is refused instead of growing
the server's buffer without limit; it also covers the worst frame the server
itself emits, a full IPv6 candidate set forwarded as `UdpPunch`.

Frames a peer owes immediately have a deadline: the first `Register`/`Connect`,
the authentication challenge and its answer all use a bounded read
(`HANDSHAKE_TIMEOUT`). Long-lived loops — the shared control loop and the client
keepalive — deliberately stay untimed and rely on the heartbeat plus the
recv-deadline reaper instead. A relayed substream owes its readiness byte within
`STREAM_READY_TIMEOUT`; that read holds a `--max-conns` permit, so it must never
block indefinitely.

`--max-conns` is applied in two places, and both matter. The accept loop takes a
permit **before** `accept()`, so at most that many client connections exist at
once and the excess waits in the kernel backlog — without it, any peer that
could reach the port got a task, a yamux session, and after `Register` a
registry entry that outlived the handshake. Each relayed substream then takes a
permit of its own for the length of its splice. A pairing uses two client
connections, so the flag permits `--max-conns / 2` concurrent transfers.

`--relay-max-rate <MB/s>` (`RUST_BACKUP_RELAY_MAX_RATE`, decimal MB, `0` =
unlimited) caps the payload the server relays. One token bucket
(`rb_transport::ratelimit::RelayRateLimiter`) is shared by every spliced
substream, every channel and both directions, so the cap is the server's total
relay throughput. It throttles *reads* (`Throttled`): the bytes stay in the
yamux window and the sending peer stalls, so nothing is buffered (I-BANDWIDTH).
Only the splice is paced — readiness markers and control substreams
(heartbeats, UDP brokering) are not, so liveness never depends on the limit. The
direct UDP/QUIC path never traverses the server and is never limited.

A server started with `--udp=false` brokers no direct path at all: both peers'
control loops get a closed matchmaker and answer `UdpUnavailable` at once, so
every channel rides the relay (and its rate limit) regardless of the clients'
`udp` setting, with no wait for the 10 s broker timeout.

A channel pairs exactly **one** source with **one** destination. The channel id
is claimed atomically, so two sources that register at the same moment cannot
both believe they own it and the loser can never evict the winner. A second
destination on a live channel is refused with an explicit reason rather than
having its relayed substreams interleaved with the first one's on the same
source. Both slots are released as soon as the owning control connection ends,
so a retry takes the channel over normally.

The client's control TCP socket is tuned exactly like the server's accepted
socket (`tune_tcp`: nodelay plus keepalive) because that single connection
carries the whole multiplexed relay data plane. The TLS handshake on it is
bounded by the same network deadline as the TCP connect.

`https://host:port` selects TLS for the control connection. The server enables it
only when both `--tls-cert` and `--tls-key` are provided. Normal certificate
validation is the default; `--insecure` is test-only. The optional shared secret
authenticates peers after the first control message and is independent of TLS.

With UDP enabled the peers exchange sanitized candidates and attempt direct QUIC;
any failure during direct setup falls back to the TCP relay. Every direct bidi
stream starts with an explicit readiness byte; QUIC does not expose a stream to
the acceptor until the opener writes, so omitting it deadlocks plan exchange.
Heartbeats reap dead rendezvous state. A source whose registration was reaped
(its control stream closed by the coordinator) stops waiting for the
destination's stream at once and fails with `the coordination server no longer
has this source registered`: no destination can reach it any more. Module work
that is long and synchronous (a whole-tree walk or hash) must run off the async
workers (`spawn_blocking`), or it starves the heartbeat task and the
coordinator reaps a live source. A provider accepting a sibling carrier skips
connections whose QUIC handshake fails; the consumer's losing primary
candidates arrive that way and are not the sibling.
`--no-udp` forces the relay, which is the CI baseline.

A source is normally started first and left waiting, so it keeps its side of
the direct setup standing for as long as the destination takes to arrive: it
repeats its candidate offer every 4 s (each repeat pushes the coordinator's
10 s broker deadline, which bounds a side's *silence*, not its wait) and
gathers the candidates afresh every fifth repeat so the reflexive mapping is
still true when the destination pairs. The negotiation runs in the task that
owns the control stream; the first `accept_stream` waits for its outcome, or
for the destination to open on the relay, whichever comes first — a
relay-only destination is never kept waiting. Against a coordinator that
predates this, the offer expires after 10 s and such a source runs over the
relay, as it always did.

Both ends of a direct connection prove they hold the channel token without
sending it: each sends an HMAC, keyed by the token, over its role and keying
material exported from that QUIC session. The certificate of a direct
connection is not verified, so the token itself must never cross it — an
on-path host that terminated the handshake would have collected it and could
then have dialled the other peer. A proof is worthless on any other session and
cannot be echoed back as the other role's. Peers on either side of this change
do not authenticate each other's direct connection and fall back to the relay.

STUN answers are accepted only from the server that was asked, with the
transaction id that was sent, and within a bounded wait; anything else is
ignored and the peer simply has no reflexive candidate. The default STUN
servers are public ones (Google, Cloudflare): a host that must not contact them
runs with `--no-udp` or names its own in `RUST_BACKUP_STUN_SERVERS`
(comma-separated `host:port`).

The coordination server answers a peer that asks for UDP while it has none (or
after its matchmaker closed) with `UdpUnavailable` at once, so the peer falls
back to the relay without waiting out the candidate timeout. Coordinator
addresses may be IPv6 literals in brackets (`[::1]:7835`).

Current UDP support includes STUN reflexive candidates, authenticated
connectivity checks, a bounded learned-address cache (128 entries, advisory:
it reorders probes and never changes candidate membership or relay fallback) and
authenticated sibling QUIC carriers. The mapping class is classified from real
observations and shared with the peer, but punch pacing and the check window do
not yet adapt to it: `adaptive_nat::plan_for` is implemented and unit-tested and
nothing consumes it, which is precisely what plan row F6.2 leaves open. Pure NAT-plan classification with symmetric-port prediction,
PCP/UPnP mapping and the full privileged NAT outcome matrix remain future work —
plan V3 rows F6.2, F6.5 and F6.7, scheduled for v0.2 and deliberately outside
the v0.1 QA exit criteria, so a NAT-traversal gap is not a regression. What is
not optional is the fallback: direct-path failure during setup must never break
the relay path.

Loss of an already active QUIC byte stream fails the current transfer closed; it
does not migrate a delivered prefix to relay. Transparent migration would need
sequence acknowledgements and replay, and would contradict v0.1's rule against
resuming a half-applied restore. The source is still audited for immutability and
the destination removes its active partial item.
# Carrier contract

The source requests a carrier count in the plan exchange; the destination replies
with the safe count it will open. Both peers use the negotiated minimum before
opening any data stream, and each open/accept is bounded by the plan-exchange
timeout. Filesystem permits up to 32 carriers. PostgreSQL, MongoDB and S3
currently negotiate to one because their restore sinks are respectively a COPY
connection, a batch accumulator and an ordered multipart loop.

Both peers log the agreed count once negotiation settles
(`negotiated data plane carriers=N separate_data_streams=…`). Requesting
`--carriers 4` is therefore not the same as observing four: a downgrade is
legitimate — a module cap, or the peer's own channel — and without the logged
count neither an operator nor a test can tell a four-carrier run from one that
quietly fell back to a single stream. `e2e/relay_smoke.sh` asserts the requested
count at 1 and 4, and `e2e/s3_minio_test.sh` asks for four and asserts the
module cap brings it back to one.

Current peers also negotiate `separate_data_streams=true`: the plan, abort and
completion exchange stays on a dedicated control stream even when the negotiated
carrier count is one. This avoids concurrently polling split halves of one yamux
stream, which could stall a payload writer. The root cause was in yamux 0.13: the
read half sent its window updates through the same command-channel handle the
write half was parked on, and that handle keeps one waker, so the wake-up of the
half polled first was lost (libp2p/rust-yamux#232). yamux 0.14.1, which the
workspace requires, gives each half its own handle; the control stream, whose
read and write halves live in two tasks, relies on that. The field defaults to
false when absent, so either side can still interoperate with the legacy
multiplexed layout.

On that control stream the destination also reports its progress to the waiting
source. The source offers `peer_progress=true` in `Plan`, the destination echoes
it in `PlanAck` (only with `separate_data_streams`), and from then until its
verdict the destination sends `PeerProgress { stage, line }` every 2 seconds —
its own rendered progress line (`finalize: …`, `verify: …`). The source shows it
after its own `waiting:` line and reads past it for the verdict. The frames are
written by one task that owns the control stream's write half and hands it back
between two frames, before `Abort` or `VerificationAck` is written, so the
verdict never interleaves with a progress frame; the reads stay on the other
half (one direction, one task). A peer missing the field never receives one:
an older source would read the unknown frame as a protocol error.

The same frames keep the wait for the `PlanAck` alive while the destination's
operator decides at a prompt. The source offers `decision_progress=true` in
`Plan` (1.3.2+); a destination that sees it sends `PeerProgress` every 2 seconds
from the moment it asks its operator (stage `confirm`) until it writes the
`PlanAck`, and each frame restarts the source's `RUST_BACKUP_PLAN_TIMEOUT` budget
— an operator takes as long as they take, a dead destination still times out.
Without the field (an older source) the destination sends nothing before the
`PlanAck`. Either way the destination reads the control stream while it waits
on the operator: the source sends nothing before the `PlanAck`, so its `Abort`
or the stream closing ends the prompt with the reason (`the source stopped
waiting while the plan awaited the operator's decision`) instead of leaving it
open on a run that is already over. The read half and the write half (the
progress task) live in two tasks, one direction each, and are joined back for
the `PlanAck`.

For a negotiated transfer, `item_id % carriers` selects exactly one carrier.
Every data carrier identifies itself with a setup frame because relay accept
order is not identity. The destination pulls items only in plan order from their
assigned carrier; it never exposes interleaved items to a module, and it never
stripes one item. A control-plane abort interrupts rate-limit waits and blocked
chunk writes, so a destination failure stops source work without waiting for an
item boundary. Every spawned control watcher is joined or explicitly cancelled.

## Coordination reconnect decision

There is no transparent control-plane reconnect in v0.1. A coordination loss
before the plan exchange fails in `Connect`; a loss after exchange aborts the
current transfer with its phase-tagged error. The data plane never resumes a
half-applied restore. The unused reconnect scaffold was removed rather than
leaving an implied, untested recovery guarantee.
