use anyhow::Result;
use smoltcp::{
    phy::{Device, DeviceCapabilities, Medium, RxToken, TxToken},
    time::Instant,
};

use crate::{MAX_PACKET_SIZE, POOL_SIZE, PacketSocket, ReceivedFrame, TransmitFrame};

/// A smoltcp Ethernet device. The owner must call [`Self::progress`] around polling.
///
/// Ingress returns a paired, pre-reserved TX token. If TX capacity is exhausted,
/// the received packet remains queued instead of being consumed without a reply.
pub struct XdpDevice {
    socket: PacketSocket,
    error: Option<anyhow::Error>,
}

impl XdpDevice {
    /// Open a generic-XDP/copy-mode device on a dedicated interface, queue zero.
    pub fn open(interface: &str) -> Result<Self> {
        Ok(Self {
            socket: PacketSocket::open(interface)?,
            error: None,
        })
    }

    /// Drive queues and surface any error encountered by smoltcp's infallible traits.
    pub fn progress(&mut self) -> Result<()> {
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
    type RxToken<'a> = ReceivedFrame<'a>;
    type TxToken<'a> = TransmitFrame<'a>;

    fn receive(&mut self, _timestamp: Instant) -> Option<(Self::RxToken<'_>, Self::TxToken<'_>)> {
        match self.socket.receive_pair() {
            Ok(tokens) => tokens,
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
        caps.max_burst_size = Some(POOL_SIZE);
        caps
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
