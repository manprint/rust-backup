//! Phase 1.3 e2e: the full client direct-path wiring activates over loopback.
//!
//! Both peers gather candidates, offer them on the transport control stream, the
//! server broker exchanges them, and a direct QUIC connection is established —
//! then carries data through the `DataChannel` API. This exercises the REAL
//! `connect_source`/`connect_destination` direct path (not `set_direct` directly).
#![cfg(feature = "udp")]

use rb_core::channel::DataChannel;
use rb_core::config::{ServerConfig, TransportConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral")
        .local_addr()
        .expect("local_addr")
        .port()
}

/// Bring both peers up — the destination `destination_delay` after the source —
/// and require the stream between them to ride the direct path, or the relay
/// when the destination does not negotiate one.
async fn round_trip(channel: &str, destination_delay: std::time::Duration, destination_udp: bool) {
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");

    let server_cfg = ServerConfig {
        bind_addr: "127.0.0.1".to_string(),
        control_port: port,
        secret: None,
        tls_cert: None,
        tls_key: None,
        max_conns: 256,
        udp: true,
        relay_max_rate: None,
    };
    tokio::spawn(async move {
        let _ = rb_transport::run_server(&server_cfg).await;
    });
    tokio::time::sleep(tokio::time::Duration::from_millis(150)).await;

    let mk = || TransportConfig {
        to: addr.clone(),
        channel: channel.to_string(),
        secret: None,
        carriers: 1,
        udp: true,
        insecure: true,
        max_rate: None,
    };
    let src_cfg = mk();
    let dst_cfg = TransportConfig {
        udp: destination_udp,
        ..mk()
    };

    let payload: &[u8] = b"end-to-end-direct-quic";
    let source = tokio::spawn(async move {
        let channel = rb_transport::connect_source(&src_cfg)
            .await
            .expect("source connect");
        let mut s = channel.accept_stream().await.expect("accept");
        let mut buf = vec![0u8; payload.len()];
        s.read_exact(&mut buf).await.expect("read");
        (buf, channel.is_direct().await)
    });

    tokio::time::sleep(destination_delay).await;
    let dest_channel = rb_transport::connect_destination(&dst_cfg)
        .await
        .expect("dest connect");
    assert_eq!(
        dest_channel.is_direct().await,
        destination_udp,
        "destination path (direct = {destination_udp})"
    );
    let mut out = dest_channel.open_stream().await.expect("open");
    out.write_all(payload).await.expect("write");
    out.flush().await.expect("flush");

    let (got, source_direct) = tokio::time::timeout(std::time::Duration::from_secs(10), source)
        .await
        .expect("direct exchange timed out")
        .expect("source join");
    assert_eq!(
        source_direct, destination_udp,
        "source path (direct = {destination_udp})"
    );
    assert_eq!(got.as_slice(), payload, "payload must round-trip");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn direct_path_activates_over_loopback() {
    round_trip("direct-e2e", std::time::Duration::ZERO, true).await;
}

/// The source is normally started first and left waiting. It used to give up
/// on the direct path after the 10 s broker window, so any destination arriving
/// later was served through the relay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_that_waited_past_the_broker_window_still_goes_direct() {
    round_trip("direct-e2e-late", std::time::Duration::from_secs(13), true).await;
}

/// A destination that does not negotiate a direct path opens on the relay
/// straight away; the source, still negotiating, must take that stream instead
/// of holding out for a direct path that is not coming.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_only_destination_is_served_while_the_source_still_negotiates() {
    round_trip("direct-e2e-relay", std::time::Duration::from_secs(1), false).await;
}

/// `--relay-max-rate` caps only what the server relays: a stream that rides the
/// direct path never traverses the server and must not be slowed by it. 4 MB
/// under a 0.1 MB/s relay cap would take ~40 s on the relay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_relay_rate_limit_does_not_touch_the_direct_path() {
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let server_cfg = ServerConfig {
        bind_addr: "127.0.0.1".to_string(),
        control_port: port,
        secret: None,
        tls_cert: None,
        tls_key: None,
        max_conns: 256,
        udp: true,
        relay_max_rate: Some(100_000),
    };
    tokio::spawn(async move {
        let _ = rb_transport::run_server(&server_cfg).await;
    });
    tokio::time::sleep(tokio::time::Duration::from_millis(150)).await;

    let cfg = TransportConfig {
        to: addr,
        channel: "direct-e2e-rate".to_string(),
        secret: None,
        carriers: 1,
        udp: true,
        insecure: true,
        max_rate: None,
    };
    let src_cfg = cfg.clone();
    const TOTAL: usize = 4_000_000;
    let source = tokio::spawn(async move {
        let channel = rb_transport::connect_source(&src_cfg)
            .await
            .expect("source connect");
        let mut s = channel.accept_stream().await.expect("accept");
        let mut buf = Vec::with_capacity(TOTAL);
        s.read_to_end(&mut buf).await.expect("read");
        (buf.len(), channel.is_direct().await)
    });

    let dest_channel = rb_transport::connect_destination(&cfg)
        .await
        .expect("dest connect");
    assert!(dest_channel.is_direct().await, "test needs the direct path");
    let started = std::time::Instant::now();
    let mut out = dest_channel.open_stream().await.expect("open");
    out.write_all(&vec![9u8; TOTAL]).await.expect("write");
    out.shutdown().await.expect("shutdown");

    let (got, source_direct) = tokio::time::timeout(std::time::Duration::from_secs(15), source)
        .await
        .expect("the direct path must not be paced by --relay-max-rate")
        .expect("source join");
    assert!(source_direct, "source must be on the direct path");
    assert_eq!(got, TOTAL);
    assert!(
        started.elapsed() < std::time::Duration::from_secs(15),
        "direct transfer took {:?}",
        started.elapsed()
    );
}

/// A server started with `--udp=false` brokers no direct path: peers that both
/// ask for UDP are told `UdpUnavailable` at once and ride the relay — so the
/// relay rate limit applies to them. Before 1.5.1 the server flag was ignored
/// and such peers went direct, bypassing `--relay-max-rate`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_without_udp_forces_the_relay_even_for_udp_clients() {
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let server_cfg = ServerConfig {
        bind_addr: "127.0.0.1".to_string(),
        control_port: port,
        secret: None,
        tls_cert: None,
        tls_key: None,
        max_conns: 256,
        udp: false,
        relay_max_rate: Some(1_000_000),
    };
    tokio::spawn(async move {
        let _ = rb_transport::run_server(&server_cfg).await;
    });
    tokio::time::sleep(tokio::time::Duration::from_millis(150)).await;

    let cfg = TransportConfig {
        to: addr,
        channel: "server-no-udp".to_string(),
        secret: None,
        carriers: 1,
        udp: true,
        insecure: true,
        max_rate: None,
    };
    let src_cfg = cfg.clone();
    const TOTAL: usize = 2_000_000;
    let source = tokio::spawn(async move {
        let channel = rb_transport::connect_source(&src_cfg)
            .await
            .expect("source connect");
        let mut s = channel.accept_stream().await.expect("accept");
        let mut buf = Vec::with_capacity(TOTAL);
        s.read_to_end(&mut buf).await.expect("read");
        (buf.len(), channel.is_direct().await)
    });

    let paired = std::time::Instant::now();
    let dest_channel = rb_transport::connect_destination(&cfg)
        .await
        .expect("dest connect");
    assert!(
        !dest_channel.is_direct().await,
        "a --udp=false server must not broker a direct path"
    );
    // Told at once, not after the 10 s broker timeout.
    assert!(
        paired.elapsed() < std::time::Duration::from_secs(5),
        "relay fallback took {:?}",
        paired.elapsed()
    );
    let started = std::time::Instant::now();
    let mut out = dest_channel.open_stream().await.expect("open");
    out.write_all(&vec![3u8; TOTAL]).await.expect("write");
    out.shutdown().await.expect("shutdown");
    let (got, source_direct) = tokio::time::timeout(std::time::Duration::from_secs(20), source)
        .await
        .expect("relay transfer timed out")
        .expect("source join");
    assert!(!source_direct, "source must be on the relay");
    assert_eq!(got, TOTAL);
    // 2 MB through the 1 MB/s relay cap: the limit applies.
    assert!(
        started.elapsed() >= std::time::Duration::from_millis(1_700),
        "2 MB at 1 MB/s finished in {:?}",
        started.elapsed()
    );
}
