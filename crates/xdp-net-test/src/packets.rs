use std::{
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use super::packet::{self, Pattern, Verifier};
use anyhow::{Context, Result, ensure};
use xdp_net::{MAX_PACKET_SIZE, PacketSocket, QueueConfig, XdpMode};

const TIMEOUT: Duration = Duration::from_secs(5);
const STRESS_PACKETS: usize = 10_000;
const RING_SIZE: usize = 16;
const POOL_SIZE: usize = 32;
const WINDOW: usize = RING_SIZE / 2;

/// Verify raw AF_XDP backpressure and exact duplex traffic on a dedicated veth pair.
pub fn run(left_name: &str, right_name: &str) -> Result<()> {
    ensure!(left_name != right_name, "TX and RX interfaces must differ");

    let config = QueueConfig {
        rx_descriptors: RING_SIZE as u16,
        tx_descriptors: RING_SIZE as u16,
        rx_frames: POOL_SIZE as u32,
        tx_frames: POOL_SIZE as u32,
    };
    let mut left = PacketSocket::open_with_config(left_name, 0, XdpMode::Generic, config)?;
    let mut right = PacketSocket::open_with_config(right_name, 0, XdpMode::Generic, config)?;
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("system clock precedes UNIX epoch")?
        .as_nanos()
        ^ (u128::from(std::process::id()) << 96);
    println!(
        "Testing {left_name} <-> {right_name}: generic XDP, AF_XDP copy mode; \
         rings={RING_SIZE}, RX/TX pools={POOL_SIZE} each"
    );

    exercise_backpressure(&mut left, &mut right, nonce)?;
    run_duplex(&mut left, &mut right, nonce, STRESS_PACKETS)?;
    check_recovered(&left)?;
    check_recovered(&right)?;
    println!(
        "PASS: all expected frames verified, all TX buffers reclaimed, RX ownership conserved"
    );
    Ok(())
}

fn exercise_backpressure(
    left: &mut PacketSocket,
    right: &mut PacketSocket,
    nonce: u128,
) -> Result<()> {
    let to_right = Pattern {
        nonce,
        phase: 1,
        direction: 0,
    };
    let to_left = Pattern {
        direction: 1,
        ..to_right
    };
    let mut packet = [0; MAX_PACKET_SIZE];
    for sequence in 0..POOL_SIZE {
        let length = to_right.write(sequence, &mut packet);
        ensure!(
            left.try_send(&packet[..length])?,
            "TX pool exhausted too early"
        );
        let length = to_left.write(sequence, &mut packet);
        ensure!(
            right.try_send(&packet[..length])?,
            "TX pool exhausted too early"
        );
    }
    ensure!(
        !left.try_send(&packet[..60])? && !right.try_send(&packet[..60])?,
        "TX pool did not apply bounded backpressure"
    );
    left.progress()?;
    right.progress()?;
    for socket in [&*left, &*right] {
        let counts = socket.frame_counts();
        ensure!(
            counts.tx_pending > 0,
            "test did not exercise a full TX ring"
        );
        ensure!(
            counts.tx_free == 0,
            "TX frames became free before consuming completions"
        );
    }

    let started = Instant::now();
    // Keep progressing the rings but intentionally retain every received frame.
    while left.frame_counts().rx_ready != POOL_SIZE
        || right.frame_counts().rx_ready != POOL_SIZE
        || left.counters().tx_completed != POOL_SIZE as u64
        || right.counters().tx_completed != POOL_SIZE as u64
    {
        ensure!(
            started.elapsed() < TIMEOUT,
            "backpressure timeout: left={:?}, right={:?}",
            left.frame_counts(),
            right.frame_counts()
        );
        left.progress()?;
        right.progress()?;
        thread::yield_now();
    }
    for socket in [&*left, &*right] {
        let counts = socket.frame_counts();
        ensure!(
            counts.rx_kernel == 0 && counts.rx_refill == 0,
            "retained RX frames were prematurely recycled: {counts:?}"
        );
    }
    thread::sleep(Duration::from_millis(5));
    left.progress()?;
    right.progress()?;
    let mut at_left = Verifier::new(to_left, POOL_SIZE);
    let mut at_right = Verifier::new(to_right, POOL_SIZE);
    drain(left, &mut at_left)?;
    drain(right, &mut at_right)?;
    ensure!(
        at_left.received() == POOL_SIZE && at_right.received() == POOL_SIZE,
        "paused receiver lost frames"
    );
    left.progress()?;
    right.progress()?;
    check_recovered(left)?;
    check_recovered(right)?;
    println!(
        "Pressure: TX pool exhaustion, full TX rings, and {POOL_SIZE} retained RX frames \
         per endpoint verified; both endpoints recovered"
    );
    Ok(())
}

fn run_duplex(
    left: &mut PacketSocket,
    right: &mut PacketSocket,
    nonce: u128,
    count: usize,
) -> Result<()> {
    let to_right = Pattern {
        nonce,
        phase: 2,
        direction: 0,
    };
    let to_left = Pattern {
        direction: 1,
        ..to_right
    };
    let mut at_left = Verifier::new(to_left, count);
    let mut at_right = Verifier::new(to_right, count);
    let (mut sent_left, mut sent_right) = (0, 0);
    let mut packet = [0; MAX_PACKET_SIZE];
    let completed_left = left.counters().tx_completed;
    let completed_right = right.counters().tx_completed;
    let started = Instant::now();
    loop {
        ensure!(
            started.elapsed() < TIMEOUT * 2,
            "duplex timeout: sent=({sent_left},{sent_right}), \
             received=({},{}), left={:?}, right={:?}",
            at_left.received(),
            at_right.received(),
            left.frame_counts(),
            right.frame_counts()
        );
        left.progress()?;
        right.progress()?;
        drain(left, &mut at_left)?;
        drain(right, &mut at_right)?;
        while sent_left < count && sent_left - at_right.received() < WINDOW {
            let length = to_right.write(sent_left, &mut packet);
            if !left.try_send(&packet[..length])? {
                break;
            }
            sent_left += 1;
        }
        while sent_right < count && sent_right - at_left.received() < WINDOW {
            let length = to_left.write(sent_right, &mut packet);
            if !right.try_send(&packet[..length])? {
                break;
            }
            sent_right += 1;
        }
        if at_left.received() == count
            && at_right.received() == count
            && left.counters().tx_completed - completed_left == count as u64
            && right.counters().tx_completed - completed_right == count as u64
        {
            break;
        }
        thread::yield_now();
    }
    left.progress()?;
    right.progress()?;
    println!(
        "Duplex: {count} exact frames per direction; sizes={:?}, per-size counts={:?}/{:?} ({:?})",
        packet::SIZES,
        at_left.per_size(),
        at_right.per_size(),
        started.elapsed()
    );
    Ok(())
}

fn drain(socket: &mut PacketSocket, verifier: &mut Verifier) -> Result<()> {
    while let Some(frame) = socket.receive()? {
        verifier.record(frame.bytes())?;
    }
    Ok(())
}

pub(crate) fn check_ownership(socket: &PacketSocket) -> Result<()> {
    let counts = socket.frame_counts();
    let config = socket.config();
    ensure!(
        counts.tx_free == config.tx_frames as usize
            && counts.tx_pending == 0
            && counts.tx_in_flight == 0
            && counts.rx_refill + counts.rx_kernel == config.rx_frames as usize
            && counts.rx_ready == 0
            && counts.rx_borrowed == 0,
        "frame ownership was not recovered: {counts:?}"
    );
    let counters = socket.counters();
    ensure!(
        counters.tx_queued == counters.tx_submitted
            && counters.tx_submitted == counters.tx_completed,
        "TX accounting mismatch: {counters:?}"
    );
    Ok(())
}

pub(crate) fn check_recovered(socket: &PacketSocket) -> Result<()> {
    check_ownership(socket)?;
    let stats = socket.kernel_statistics()?;
    ensure!(
        stats.rx_dropped() == 0
            && stats.rx_ring_full() == 0
            && stats.rx_invalid_descs() == 0
            && stats.tx_invalid_descs() == 0,
        "unexpected kernel drops/invalid descriptors: {stats:?}"
    );
    Ok(())
}
