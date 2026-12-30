//! Single-producer ARP-reply distribution over bounded lock-free SPSC rings.

use std::sync::{
    Arc,
    atomic::{Ordering, fence},
};

use crate::runtime::Signal;
use anyhow::{Result, bail, ensure};
use rtrb::{Consumer, Producer, RingBuffer};
use smoltcp::wire::{ArpOperation, ArpPacket, ArpRepr, EthernetFrame, EthernetProtocol};

/// RX queue expected to receive wire ARP. Does not configure NIC steering.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ArpQueue {
    /// Queue zero in a group, or the only configured queue.
    #[default]
    First,
    /// Highest configured RX queue ID, regardless of worker order.
    Last,
    /// Explicit RX queue ID, not a position in the worker list.
    Index(u32),
}

/// Maximum pending Ethernet/IPv4 ARP replies per consumer.
pub const ARP_INBOX_CAPACITY: usize = 16;
pub(crate) const ARP_FRAME_SIZE: usize = 42;

/// Per-queue ARP reply sharing counters, not counts of neighbor cache updates.
#[derive(Clone, Copy, Debug, Default)]
pub struct ArpStats {
    /// Reply copies successfully placed in other workers' inboxes.
    pub forwarded: u64,
    /// Forwarded replies removed from this worker's inbox.
    pub received: u64,
    /// Copies dropped because a destination inbox was full.
    pub overflow: u64,
    /// Failures caused by a required fan-out peer disconnecting.
    pub disconnected: u64,
    /// Wire ARP frames received outside the configured producer queue.
    pub unexpected_queue: u64,
}

struct Destination {
    queue: u32,
    ring: Producer<[u8; ARP_FRAME_SIZE]>,
    wake: Arc<Signal>,
}

enum Endpoint {
    Producer(Vec<Destination>),
    Consumer(Consumer<[u8; ARP_FRAME_SIZE]>, Arc<Signal>),
}

/// One queue's reply producers or one other queue's bounded reply consumer.
///
/// All devices must use the same Ethernet/IP identity. Pass each endpoint into
/// its owning thread and attach it before polling. Network ARP must arrive on
/// the configured producer. Full inboxes drop only that destination's copy and increment
/// [`ArpStats::overflow`]. Unexpected-queue ARP and missing required peers are
/// errors; callers must stop the worker group.
pub struct ArpFanout {
    queue: u32,
    producer: u32,
    endpoint: Endpoint,
    stats: ArpStats,
}

impl ArpFanout {
    /// Create endpoints in the supplied order; distinct queue IDs must include zero.
    pub fn new(queues: &[u32]) -> Result<Vec<Self>> {
        Self::with_producer(queues, 0)
    }

    /// Create ordered endpoints with one explicit producer, using actual queue IDs.
    pub fn with_producer(queues: &[u32], producer_id: u32) -> Result<Vec<Self>> {
        ensure!(queues.len() >= 2, "ARP fan-out needs at least two queues");
        let producer = queues
            .iter()
            .position(|&q| q == producer_id)
            .ok_or_else(|| anyhow::anyhow!("ARP fan-out requires queue {producer_id}"))?;
        for (index, queue) in queues.iter().enumerate() {
            ensure!(
                !queues[..index].contains(queue),
                "duplicate ARP queue {queue}"
            );
        }
        let mut producers = Vec::with_capacity(queues.len() - 1);
        let mut endpoints = Vec::with_capacity(queues.len());
        for &queue in queues {
            let endpoint = if queue == producer_id {
                Endpoint::Producer(Vec::new())
            } else {
                let (producer, consumer) = RingBuffer::new(ARP_INBOX_CAPACITY);
                let wake = Arc::new(Signal::default());
                producers.push(Destination {
                    queue,
                    ring: producer,
                    wake: wake.clone(),
                });
                Endpoint::Consumer(consumer, wake)
            };
            endpoints.push(Self {
                queue,
                producer: producer_id,
                endpoint,
                stats: ArpStats::default(),
            });
        }
        endpoints[producer].endpoint = Endpoint::Producer(producers);
        Ok(endpoints)
    }

    /// Return the interface queue that owns this endpoint.
    pub fn queue(&self) -> u32 {
        self.queue
    }

    /// Return a snapshot of this endpoint's fan-out counters.
    pub fn stats(&self) -> ArpStats {
        self.stats
    }

    pub(crate) fn receiver_wake(&self) -> Option<Arc<Signal>> {
        match &self.endpoint {
            Endpoint::Producer(_) => None,
            Endpoint::Consumer(_, wake) => Some(wake.clone()),
        }
    }

    pub(crate) fn forward(&mut self, bytes: &[u8]) -> Result<()> {
        let Ok(frame) = EthernetFrame::new_checked(bytes) else {
            return Ok(());
        };
        if frame.ethertype() != EthernetProtocol::Arp {
            return Ok(());
        }
        let Endpoint::Producer(peers) = &mut self.endpoint else {
            self.stats.unexpected_queue += 1;
            bail!(
                "network ARP on queue {}: expected queue {}",
                self.queue,
                self.producer
            );
        };
        let Ok(packet) = ArpPacket::new_checked(frame.payload()) else {
            return Ok(());
        };
        if !matches!(
            ArpRepr::parse(&packet),
            Ok(ArpRepr::EthernetIpv4 {
                operation: ArpOperation::Reply,
                ..
            })
        ) {
            return Ok(());
        }
        // Strip Ethernet padding; never copy UMEM ownership or unchecked lengths.
        let mut copy = [0; ARP_FRAME_SIZE];
        copy.copy_from_slice(&bytes[..ARP_FRAME_SIZE]);
        for peer in peers {
            if peer.ring.is_abandoned() {
                self.stats.disconnected += 1;
                bail!(
                    "ARP queue {} -> queue {}: disconnected",
                    self.queue,
                    peer.queue
                );
            }
            match peer.ring.push(copy) {
                Ok(()) => {
                    self.stats.forwarded += 1;
                    peer.wake.notify();
                }
                Err(rtrb::PushError::Full(_)) => {
                    self.stats.overflow += 1;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn receive(&mut self) -> Result<Option<[u8; ARP_FRAME_SIZE]>> {
        let Endpoint::Consumer(inbox, _) = &mut self.endpoint else {
            return Ok(None);
        };
        // Check before popping so a final queued reply is drained before disconnect.
        let abandoned = inbox.is_abandoned();
        if abandoned {
            // Acquire the producer's release drop observed by rtrb's refcount check.
            fence(Ordering::Acquire);
        }
        match inbox.pop() {
            Ok(frame) => {
                self.stats.received += 1;
                Ok(Some(frame))
            }
            Err(rtrb::PopError::Empty) if abandoned => {
                self.stats.disconnected += 1;
                bail!(
                    "ARP queue {}: queue {} disconnected",
                    self.queue,
                    self.producer
                );
            }
            Err(rtrb::PopError::Empty) => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use smoltcp::{
        iface::{Config, Interface, SocketSet},
        phy::{Device, Loopback, Medium, RxToken, TxToken},
        socket::tcp,
        time::Instant,
        wire::{EthernetAddress, IpCidr, Ipv4Address},
    };

    fn reply() -> [u8; ARP_FRAME_SIZE] {
        let mut bytes = [0; ARP_FRAME_SIZE];
        let mut frame = EthernetFrame::new_unchecked(&mut bytes[..]);
        frame.set_dst_addr(EthernetAddress([2, 0, 0, 0, 0, 2]));
        frame.set_src_addr(EthernetAddress([2, 0, 0, 0, 0, 1]));
        frame.set_ethertype(EthernetProtocol::Arp);
        ArpRepr::EthernetIpv4 {
            operation: ArpOperation::Reply,
            source_hardware_addr: frame.src_addr(),
            source_protocol_addr: Ipv4Address::new(192, 0, 2, 1),
            target_hardware_addr: frame.dst_addr(),
            target_protocol_addr: Ipv4Address::new(192, 0, 2, 2),
        }
        .emit(&mut ArpPacket::new_unchecked(frame.payload_mut()));
        bytes
    }

    #[test]
    fn nonzero_producer_wakes_queue_zero_and_other_consumers() -> Result<()> {
        assert!(ArpFanout::with_producer(&[0, 7, 2], 1).is_err());
        let mut endpoints = ArpFanout::with_producer(&[0, 7, 2], 7)?;
        endpoints[1].forward(&reply())?;
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        for i in [0, 2] {
            assert!(
                endpoints[i]
                    .receiver_wake()
                    .unwrap()
                    .poll(&mut cx)
                    .is_ready()
            );
            assert_eq!(endpoints[i].receive()?, Some(reply()));
        }
        let error = endpoints[0].forward(&reply()).unwrap_err();
        assert!(error.to_string().contains("expected queue 7"));
        Ok(())
    }

    #[test]
    fn replies_reach_each_consumer_in_order_without_refanout() -> Result<()> {
        let mut endpoints = ArpFanout::new(&[7, 0, 2])?;
        let mut second = endpoints.pop().unwrap();
        let mut first = endpoints.pop().unwrap();
        let mut other = endpoints.pop().unwrap();
        let mut request = reply();
        request[21] = 1;
        first.forward(&request)?;
        first.forward(&reply()[..30])?;
        assert!(other.receive()?.is_none());
        for sequence in 0..ARP_INBOX_CAPACITY {
            let mut frame = reply();
            frame[31] = sequence as u8 + 1;
            first.forward(&frame)?;
        }
        for sequence in 0..ARP_INBOX_CAPACITY {
            let mut frame = reply();
            frame[31] = sequence as u8 + 1;
            assert_eq!(other.receive()?, Some(frame));
            assert_eq!(second.receive()?, Some(frame));
        }
        assert!(other.receive()?.is_none());
        assert!(second.receive()?.is_none());
        assert!(first.receive()?.is_none());
        assert_eq!(first.stats().forwarded, (ARP_INBOX_CAPACITY * 2) as u64);
        assert_eq!(other.stats().forwarded, 0);
        assert_eq!(second.stats().forwarded, 0);
        Ok(())
    }

    #[test]
    fn forwarded_reply_wakes_a_late_waiter_on_each_queue() -> Result<()> {
        let mut endpoints = ArpFanout::new(&[7, 0, 2])?;
        endpoints[1].forward(&reply())?;
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        for index in [0, 2] {
            let wake = endpoints[index].receiver_wake().unwrap();
            assert!(wake.poll(&mut cx).is_ready());
            assert!(wake.poll(&mut cx).is_pending());
        }
        Ok(())
    }

    #[test]
    fn overflow_drops_only_full_destinations_and_recovers_after_drain() -> Result<()> {
        let mut endpoints = ArpFanout::new(&[0, 1, 2])?;
        let mut fast = endpoints.pop().unwrap();
        let mut slow = endpoints.pop().unwrap();
        let mut producer = endpoints.pop().unwrap();
        for sequence in 0..ARP_INBOX_CAPACITY {
            let mut frame = reply();
            frame[31] = sequence as u8 + 1;
            producer.forward(&frame)?;
            assert_eq!(fast.receive()?, Some(frame));
        }
        let mut dropped = reply();
        dropped[31] = 99;
        producer.forward(&dropped)?;
        assert_eq!(producer.stats().overflow, 1);
        assert_eq!(fast.receive()?, Some(dropped));
        assert_eq!(
            producer.stats().forwarded,
            (ARP_INBOX_CAPACITY * 2 + 1) as u64
        );
        for sequence in 0..ARP_INBOX_CAPACITY {
            let mut frame = reply();
            frame[31] = sequence as u8 + 1;
            assert_eq!(slow.receive()?, Some(frame));
        }
        assert!(slow.receive()?.is_none());
        producer.forward(&dropped)?;
        assert_eq!(slow.receive()?, Some(dropped));
        assert_eq!(fast.receive()?, Some(dropped));
        assert_eq!(producer.stats().overflow, 1);
        Ok(())
    }

    #[test]
    fn disconnect_is_fatal_even_when_the_inbox_was_full() -> Result<()> {
        let mut endpoints = ArpFanout::new(&[0, 1])?;
        let other = endpoints.pop().unwrap();
        let mut first = endpoints.pop().unwrap();
        for _ in 0..ARP_INBOX_CAPACITY {
            first.forward(&reply())?;
        }
        drop(other);
        assert!(format!("{:#}", first.forward(&reply()).unwrap_err()).contains("disconnected"));
        assert_eq!(first.stats().disconnected, 1);
        assert_eq!(first.stats().overflow, 0);
        Ok(())
    }

    #[test]
    fn producer_disconnect_drains_queued_replies_before_error() -> Result<()> {
        let mut endpoints = ArpFanout::new(&[0, 1])?;
        let mut consumer = endpoints.pop().unwrap();
        endpoints[0].forward(&reply())?;
        drop(endpoints);
        assert_eq!(consumer.receive()?, Some(reply()));
        assert!(format!("{:#}", consumer.receive().unwrap_err()).contains("queue 0 disconnected"));
        assert_eq!(consumer.stats().received, 1);
        assert_eq!(consumer.stats().disconnected, 1);
        Ok(())
    }

    #[test]
    fn configuration_requires_unique_queues_including_zero() {
        for queues in [&[0][..], &[2, 7], &[0, 2, 2]] {
            assert!(ArpFanout::new(queues).is_err(), "accepted {queues:?}");
        }
    }

    #[test]
    fn nonzero_queue_rejects_network_arp_only() -> Result<()> {
        let mut endpoints = ArpFanout::new(&[0, 7])?;
        let mut consumer = endpoints.pop().unwrap();
        let mut request = reply();
        request[21] = 1;
        for frame in [request, reply()] {
            let error = consumer.forward(&frame).unwrap_err();
            assert!(format!("{error:#}").contains("network ARP on queue 7: expected queue 0"));
        }
        let mut other = reply();
        other[12..14].copy_from_slice(&[0x88, 0xb5]);
        consumer.forward(&other)?;
        assert_eq!(consumer.stats().unexpected_queue, 2);
        assert!(consumer.receive()?.is_none());
        Ok(())
    }

    #[test]
    fn copied_reply_uses_normal_neighbor_learning_and_expiry() -> Result<()> {
        let mut endpoints = ArpFanout::new(&[0, 1])?;
        let mut other = endpoints.pop().unwrap();
        endpoints[0].forward(&reply())?;
        let mut copy = other.receive()?.unwrap();
        // A structurally valid copy must still pass the stack's destination check.
        copy[0] = 4;
        let mut device = Loopback::new(Medium::Ethernet);
        let mut interface = Interface::new(
            Config::new(EthernetAddress([2, 0, 0, 0, 0, 2]).into()),
            &mut device,
            Instant::ZERO,
        );
        interface.update_ip_addrs(|addresses| {
            addresses
                .push(IpCidr::new(Ipv4Address::new(192, 0, 2, 2).into(), 24))
                .unwrap();
        });
        let mut sockets = SocketSet::new(vec![]);
        device
            .transmit(Instant::ZERO)
            .unwrap()
            .consume(copy.len(), |buffer| buffer.copy_from_slice(&copy));
        interface.poll_ingress_single(Instant::ZERO, &mut device, &mut sockets);
        for (millis, refresh, expected) in [
            (0, false, EthernetProtocol::Arp),
            (1, true, EthernetProtocol::Ipv4),
            (120_000, false, EthernetProtocol::Arp),
            (120_001, true, EthernetProtocol::Ipv4),
        ] {
            let now = Instant::from_millis(millis);
            if refresh {
                endpoints[0].forward(&reply())?;
                let copy = other.receive()?.unwrap();
                device
                    .transmit(now)
                    .unwrap()
                    .consume(copy.len(), |buffer| buffer.copy_from_slice(&copy));
                interface.poll_ingress_single(now, &mut device, &mut sockets);
            }
            let mut socket = tcp::Socket::new(
                tcp::SocketBuffer::new(vec![0; 128]),
                tcp::SocketBuffer::new(vec![0; 128]),
            );
            socket
                .connect(
                    interface.context(),
                    (Ipv4Address::new(192, 0, 2, 1), 8001),
                    50000,
                )
                .unwrap();
            let handle = sockets.add(socket);
            interface.poll_maintenance(now);
            interface.poll_egress(now, &mut device, &mut sockets);
            let (rx, _) = device.receive(now).expect("outbound SYN or ARP request");
            rx.consume(|bytes| {
                assert_eq!(
                    EthernetFrame::new_checked(bytes).unwrap().ethertype(),
                    expected
                );
            });
            sockets.remove(handle);
        }
        Ok(())
    }
}
