use crate::interface::{InterfaceIdentity, InterfaceQuery};
use crate::protocol::{Protocol, Tcp};
use std::{io, marker::PhantomData, net::SocketAddrV4, sync::Arc};

mod linux;

/// Protocol-specific IPv4 reply placement using full-tuple Toeplitz and a low-bit RETA index.
///
/// This is an opt-in deployment contract, not a hardware steering installer.
/// Validate actual reply placement with a peer before deployment. No overriding
/// flow rules or RSS contexts may change the predicted queue, and the settings
/// must stay stable while connections and retained port ownership are live.
#[derive(Clone, Debug)]
pub struct RssConfig<P: Protocol = Tcp> {
    key: Arc<[u8]>,
    indirection: Arc<[u32]>,
    windows: Arc<[u32; 96]>,
    source: Option<Arc<InterfaceQuery>>,
    protocol: PhantomData<P>,
}

impl<P: Protocol> RssConfig<P> {
    /// Read the interface's default RSS context with read-only Linux ethtool ioctls.
    ///
    /// Requires Toeplitz, no input transformation, all four IPv4 tuple fields
    /// for this policy's transport protocol (TCP or UDP),
    /// a key of at least 16 bytes, and a nonempty power-of-two indirection table.
    /// Missing information is an error, never a guessed key or default table.
    /// The NIC must use the low hash bits to index this table. Query results do
    /// not prove actual queue placement; verify that separately with a peer.
    /// A retained query socket keeps rechecks in the creation network namespace;
    /// its namespace and interface index must match the AF_XDP device.
    pub fn query(interface: &str) -> io::Result<Self> {
        linux::query(interface)
    }

    /// Supply externally verified full-tuple Toeplitz parameters.
    ///
    /// For deployments configured outside this library, including deterministic
    /// test steering. The caller must establish that inbound packets follow
    /// `table[hash & (table.len() - 1)]`. This constructor validates shape, not
    /// hardware agreement. Prefer [`Self::query`] when Linux exposes the settings.
    pub fn from_verified_parameters(
        key: impl Into<Vec<u8>>,
        indirection: impl Into<Vec<u32>>,
    ) -> io::Result<Self> {
        let key = key.into();
        let indirection = indirection.into();
        if !(16..=4096).contains(&key.len())
            || !indirection.len().is_power_of_two()
            || indirection.len() > 65536
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "RSS requires a 16..=4096-byte key and a power-of-two table of 1..=65536 entries",
            ));
        }
        let mut windows = [0; 96];
        let mut window = u32::from_be_bytes(key[..4].try_into().expect("validated key length"));
        for (bit, slot) in windows.iter_mut().enumerate() {
            *slot = window;
            let next = bit + 32;
            window = (window << 1) | u32::from((key[next / 8] >> (7 - next % 8)) & 1);
        }
        Ok(Self {
            key: key.into(),
            indirection: indirection.into(),
            windows: Arc::new(windows),
            source: None,
            protocol: PhantomData,
        })
    }

    /// Predict the queue of remote-to-local packets for this transport protocol.
    pub fn reply_queue(&self, local: SocketAddrV4, remote: SocketAddrV4) -> u32 {
        self.selector(local, remote).queue(local.port())
    }

    #[cfg(any(feature = "tokio", test))]
    pub(crate) fn validate_queues(&self, queues: &[u32]) -> io::Result<()> {
        if queues.is_empty()
            || queues.iter().any(|queue| !self.indirection.contains(queue))
            || self.indirection.iter().any(|queue| !queues.contains(queue))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "RSS table and configured worker queues must cover exactly the same queue IDs",
            ));
        }
        Ok(())
    }

    #[cfg(feature = "tokio")]
    pub(crate) fn validate_interface(&self, interface: &str, queues: &[u32]) -> io::Result<()> {
        self.validate_queues(queues)?;
        let identity = InterfaceQuery::open(interface)?.identity;
        for queue in queues {
            self.validate_worker(identity, *queue)?;
        }
        Ok(())
    }

    pub(crate) fn validate_worker(
        &self,
        identity: InterfaceIdentity,
        queue: u32,
    ) -> io::Result<()> {
        if !self.indirection.contains(&queue) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("queue {queue} is unreachable through the RSS table"),
            ));
        }
        if let Some(source) = &self.source
            && source.identity != identity
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "RSS configuration belongs to another network namespace or interface",
            ));
        }
        self.check_unchanged()
    }

    pub(crate) fn check_unchanged(&self) -> io::Result<()> {
        if let Some(source) = &self.source {
            let current = linux::read::<P>(source)?;
            if current.key != self.key || current.indirection != self.indirection {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    format!(
                        "interface identity or RSS settings changed; refusing a new {} socket",
                        P::NAME
                    ),
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn selector(
        &self,
        local: SocketAddrV4,
        remote: SocketAddrV4,
    ) -> PortSelector<'_, P> {
        let mut tuple = [0; 10];
        tuple[..4].copy_from_slice(&remote.ip().octets());
        tuple[4..8].copy_from_slice(&local.ip().octets());
        tuple[8..].copy_from_slice(&remote.port().to_be_bytes());
        let mut base = 0;
        for (index, byte) in tuple.iter().enumerate() {
            for bit in 0..8 {
                if byte & (0x80 >> bit) != 0 {
                    base ^= self.windows[index * 8 + bit];
                }
            }
        }
        PortSelector { config: self, base }
    }
}

pub(crate) struct PortSelector<'a, P: Protocol> {
    config: &'a RssConfig<P>,
    base: u32,
}

impl<P: Protocol> PortSelector<'_, P> {
    fn hash(&self, port: u16) -> u32 {
        let mut hash = self.base;
        for bit in 0..16 {
            if port & (0x8000 >> bit) != 0 {
                hash ^= self.config.windows[80 + bit];
            }
        }
        hash
    }

    pub(crate) fn queue(&self, port: u16) -> u32 {
        self.config.indirection[self.hash(port) as usize & (self.config.indirection.len() - 1)]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tcp::RssConfig;

    fn reference_config() -> RssConfig {
        // Microsoft's published RSS verification key and vectors, not NIC defaults.
        let key = [
            0x6d, 0x5a, 0x56, 0xda, 0x25, 0x5b, 0x0e, 0xc2, 0x41, 0x67, 0x25, 0x3d, 0x43, 0xa3,
            0x8f, 0xb0, 0xd0, 0xca, 0x2b, 0xcb, 0xae, 0x7b, 0x30, 0xb4, 0x77, 0xcb, 0x2d, 0xa3,
            0x80, 0x30, 0xf2, 0x0c, 0x6a, 0x42, 0xb7, 0x3b, 0xbe, 0xac, 0x01, 0xfa,
        ];
        RssConfig::from_verified_parameters(key.to_vec(), vec![7, 2, 7, 0]).unwrap()
    }

    #[test]
    fn published_hash_vectors_use_reply_order_and_actual_table_entries() {
        // https://learn.microsoft.com/en-us/windows-hardware/drivers/network/verifying-the-rss-hash-calculation
        for (local, remote, expected) in [
            ("161.142.100.80:1766", "66.9.149.187:2794", 0x51ccc178),
            ("65.69.140.83:4739", "199.92.111.2:14230", 0xc626b0ea),
            ("12.22.207.184:38024", "24.19.198.95:12898", 0x5c2b394a),
        ] {
            let config = reference_config();
            let local: SocketAddrV4 = local.parse().unwrap();
            let remote = remote.parse().unwrap();
            assert_eq!(config.selector(local, remote).hash(local.port()), expected);
            assert_eq!(
                config.reply_queue(local, remote),
                config.indirection[expected as usize & 3]
            );
        }
        reference_config().validate_queues(&[7, 0, 2]).unwrap();
    }

    #[test]
    fn malformed_and_unreachable_configurations_fail() {
        for (key, table) in [
            (vec![1; 15], vec![0, 1]),
            (vec![1; 16], vec![]),
            (vec![1; 16], vec![0, 1, 2]),
        ] {
            assert!(RssConfig::from_verified_parameters(key, table).is_err());
        }

        let config = reference_config();
        assert!(config.validate_queues(&[0, 7]).is_err());
        assert!(config.validate_queues(&[0, 7, 2, 1]).is_err());
        assert!(
            config
                .validate_worker(InterfaceQuery::open("lo").unwrap().identity, 1)
                .is_err()
        );
    }

    #[test]
    fn queried_policy_rejects_another_namespace_or_interface_before_reading_rss() {
        let source = Arc::new(InterfaceQuery::open("lo").unwrap());
        let mut config = reference_config();
        config.source = Some(source.clone());
        for identity in [
            InterfaceIdentity {
                namespace_inode: source.identity.namespace_inode + 1,
                ..source.identity
            },
            InterfaceIdentity {
                index: source.identity.index + 1,
                ..source.identity
            },
        ] {
            assert_eq!(
                config.validate_worker(identity, 7).unwrap_err().kind(),
                io::ErrorKind::InvalidInput,
            );
        }
    }
}
