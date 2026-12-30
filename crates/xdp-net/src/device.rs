use anyhow::Result;
use smoltcp::{
    phy::{Device, DeviceCapabilities, Medium, RxToken, TxToken},
    time::Instant,
};

use crate::{
    MAX_PACKET_SIZE, POLL_BATCH, PacketSocket, QueueConfig, ReceivedFrame, TransmitFrame, XdpMode,
    arp::{ARP_FRAME_SIZE, ArpFanout, ArpStats},
};

/// A smoltcp Ethernet device. The owner must call [`Self::progress`] around polling.
///
/// Ingress returns a paired, pre-reserved TX token. If TX capacity is exhausted,
/// the received packet remains queued instead of being consumed without a reply.
pub struct XdpDevice {
    socket: PacketSocket,
    queue_id: u32,
    error: Option<anyhow::Error>,
    fanout: Option<ArpFanout>,
    copied_this_round: usize,
    #[cfg(feature = "test-util")]
    arp_copies_paused: bool,
}

impl XdpDevice {
    /// Open a generic-XDP/copy-mode device on a dedicated interface, queue zero.
    pub fn open(interface: &str) -> Result<Self> {
        Self::open_on_queue(interface, 0, XdpMode::Generic)
    }

    /// Open an explicit queue and XDP mode on a dedicated interface, in copy mode.
    pub fn open_on_queue(interface: &str, queue_id: u32, mode: XdpMode) -> Result<Self> {
        Self::open_with_config(interface, queue_id, mode, QueueConfig::default())
    }

    /// Open a dedicated queue with explicit descriptor counts and frame pools.
    pub fn open_with_config(
        interface: &str,
        queue_id: u32,
        mode: XdpMode,
        config: QueueConfig,
    ) -> Result<Self> {
        Ok(Self {
            socket: PacketSocket::open_with_config(interface, queue_id, mode, config)?,
            queue_id,
            error: None,
            fanout: None,
            copied_this_round: 0,
            #[cfg(feature = "test-util")]
            arp_copies_paused: false,
        })
    }

    /// Attach the matching queue's ARP endpoint before constructing its reactor.
    pub fn with_arp_fanout(mut self, fanout: ArpFanout) -> Result<Self> {
        anyhow::ensure!(self.fanout.is_none(), "ARP endpoint already attached");
        anyhow::ensure!(
            self.queue_id == fanout.queue(),
            "ARP endpoint does not match device queue"
        );
        self.fanout = Some(fanout);
        Ok(self)
    }

    /// Return this device's queue-local ARP fan-out counters.
    pub fn arp_stats(&self) -> ArpStats {
        self.fanout
            .as_ref()
            .map(ArpFanout::stats)
            .unwrap_or_default()
    }

    pub(crate) fn shares_arp(&self) -> bool {
        self.fanout.is_some()
    }

    pub(crate) fn arp_wake(&self) -> Option<std::sync::Arc<crate::runtime::Signal>> {
        self.fanout.as_ref().and_then(ArpFanout::receiver_wake)
    }

    pub(crate) fn queue_id(&self) -> u32 {
        self.queue_id
    }

    pub(crate) fn interface_identity(&self) -> crate::interface::InterfaceIdentity {
        self.socket.interface_identity()
    }

    #[cfg(feature = "test-util")]
    pub(crate) fn set_arp_copies_paused(&mut self, paused: bool) {
        self.arp_copies_paused = paused;
    }

    #[cfg(feature = "test-util")]
    pub(crate) fn disconnect_arp_endpoint(&mut self) {
        self.fanout.take();
    }

    /// Drive queues and surface any error encountered by smoltcp's infallible traits.
    pub fn progress(&mut self) -> Result<()> {
        self.copied_this_round = 0;
        if let Some(error) = self.error.take() {
            return Err(error);
        }
        self.socket.progress()
    }

    /// Read packet ownership and I/O statistics.
    pub fn packet_socket(&self) -> &PacketSocket {
        &self.socket
    }
}

impl Device for XdpDevice {
    type RxToken<'a> = DeviceRxToken<'a>;
    type TxToken<'a> = TransmitFrame<'a>;

    fn receive(&mut self, _timestamp: Instant) -> Option<(Self::RxToken<'_>, Self::TxToken<'_>)> {
        #[cfg(feature = "test-util")]
        let copies_paused = self.arp_copies_paused;
        #[cfg(not(feature = "test-util"))]
        let copies_paused = false;
        if !copies_paused
            && self.copied_this_round < POLL_BATCH / 2
            && let Some(fanout) = &mut self.fanout
        {
            // Reserve TX first, preserving the same paired-token backpressure as RX.
            if self.socket.frame_counts().tx_free == 0 {
                return None;
            }
            match fanout.receive() {
                Ok(Some(copy)) => {
                    self.copied_this_round += 1;
                    return match self.socket.transmit() {
                        Ok(Some(tx)) => Some((DeviceRxToken::Arp(copy), tx)),
                        Ok(None) => unreachable!("checked queue-local TX capacity"),
                        Err(error) => {
                            self.error = Some(error);
                            None
                        }
                    };
                }
                Ok(None) => {}
                Err(error) => {
                    self.error = Some(error);
                    return None;
                }
            }
        }
        match self.socket.receive_pair() {
            Ok(Some((rx, tx))) => {
                if let Some(fanout) = &mut self.fanout
                    && let Err(error) = fanout.forward(rx.bytes())
                {
                    self.error = Some(error);
                    return None;
                }
                Some((DeviceRxToken::Packet(rx), tx))
            }
            Ok(None) => None,
            Err(error) => {
                self.error = Some(error);
                None
            }
        }
    }

    fn transmit(&mut self, _timestamp: Instant) -> Option<Self::TxToken<'_>> {
        match self.socket.transmit() {
            Ok(token) => token,
            Err(error) => {
                self.error = Some(error);
                None
            }
        }
    }

    fn capabilities(&self) -> DeviceCapabilities {
        let mut caps = DeviceCapabilities::default();
        caps.medium = Medium::Ethernet;
        caps.max_transmission_unit = MAX_PACKET_SIZE;
        caps.max_burst_size = Some(self.socket.config().tx_frames as usize);
        caps
    }
}

/// A queue-owned UMEM frame or a bounded, internally copied ARP reply.
pub enum DeviceRxToken<'a> {
    Packet(ReceivedFrame<'a>),
    Arp([u8; ARP_FRAME_SIZE]),
}

impl RxToken for DeviceRxToken<'_> {
    fn consume<R, F>(self, receive: F) -> R
    where
        F: FnOnce(&[u8]) -> R,
    {
        match self {
            Self::Packet(frame) => receive(frame.bytes()),
            Self::Arp(frame) => receive(&frame),
        }
    }
}

impl RxToken for ReceivedFrame<'_> {
    fn consume<R, F>(self, receive: F) -> R
    where
        F: FnOnce(&[u8]) -> R,
    {
        receive(self.bytes())
    }
}

impl TxToken for TransmitFrame<'_> {
    fn consume<R, F>(self, length: usize, fill: F) -> R
    where
        F: FnOnce(&mut [u8]) -> R,
    {
        self.write(length, fill)
    }
}
