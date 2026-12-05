use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet},
    io,
    marker::PhantomData,
    rc::Rc,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use crate::protocol::{Protocol, Tcp};

pub(crate) const FIRST_EPHEMERAL: u16 = 49152;
// Match smoltcp's TCP CLOSE_DELAY while sockets are reaped before TIME_WAIT ends.
pub(crate) const REUSE_DELAY: Duration = Duration::from_secs(10);

/// Shared protocol-local port ownership for one interface and local IPv4 address.
///
/// Clone this registry into each reactor in the group. Outbound connections
/// exclusively reserve a local port, even for different remote endpoints.
/// Listeners may share a port across distinct queue IDs, but not with connects.
/// The registry coordinates reservations, not receive steering or kernel sockets.
///
/// TCP retains close-time port holds; UDP leases are released without a hold.
/// Keep the TCP registry alive across reactor replacement to preserve holds.
/// A short mutex protects allocation/release only, never packet processing.
#[derive(Clone)]
pub struct PortRegistry<P: Protocol = Tcp> {
    inner: Arc<Mutex<Registry>>,
    protocol: PhantomData<P>,
}

impl<P: Protocol> Default for PortRegistry<P> {
    fn default() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Registry::default())),
            protocol: PhantomData,
        }
    }
}

struct Registry {
    reservations: BTreeMap<u16, Reservation>,
    next_port: u16,
}

impl Default for Registry {
    fn default() -> Self {
        Self {
            reservations: BTreeMap::new(),
            next_port: FIRST_EPHEMERAL,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Listener,
    Outbound,
}

struct Reservation {
    kind: Kind,
    owners: BTreeSet<u32>,
    reuse_after: Option<Instant>,
}

pub(crate) struct PortLease<P: Protocol = Tcp> {
    registry: PortRegistry<P>,
    port: u16,
    queue: u32,
    reuse_after: Cell<Option<Instant>>,
}

impl<P: Protocol> PortRegistry<P> {
    pub(crate) fn listen(&self, queue: u32, port: u16) -> io::Result<Rc<PortLease<P>>> {
        let mut registry = self.inner.lock().expect("port registry mutex poisoned");
        registry.expire(port, Instant::now());
        if let Some(reservation) = registry.reservations.get_mut(&port) {
            if reservation.kind != Kind::Listener
                || reservation.owners.is_empty()
                || !reservation.owners.insert(queue)
            {
                return Err(io::Error::new(
                    io::ErrorKind::AddrInUse,
                    format!("{} port {port} is already reserved", P::NAME),
                ));
            }
        } else {
            registry.reservations.insert(
                port,
                Reservation {
                    kind: Kind::Listener,
                    owners: BTreeSet::from([queue]),
                    reuse_after: None,
                },
            );
        }
        Ok(self.lease(queue, port))
    }

    pub(crate) fn connect(&self, queue: u32) -> io::Result<Rc<PortLease<P>>> {
        self.connect_matching(queue, |_| true)
    }

    pub(crate) fn connect_matching(
        &self,
        queue: u32,
        mut eligible: impl FnMut(u16) -> bool,
    ) -> io::Result<Rc<PortLease<P>>> {
        let mut registry = self.inner.lock().expect("port registry mutex poisoned");
        let now = Instant::now();
        for _ in FIRST_EPHEMERAL..=u16::MAX {
            let port = registry.next_port;
            registry.next_port = port.checked_add(1).unwrap_or(FIRST_EPHEMERAL);
            if !eligible(port) {
                continue;
            }
            registry.expire(port, now);
            if let std::collections::btree_map::Entry::Vacant(entry) =
                registry.reservations.entry(port)
            {
                entry.insert(Reservation {
                    kind: Kind::Outbound,
                    owners: BTreeSet::from([queue]),
                    reuse_after: None,
                });
                return Ok(self.lease(queue, port));
            }
        }
        Err(io::Error::new(
            io::ErrorKind::AddrNotAvailable,
            format!(
                "no eligible ephemeral {} port available for queue {queue}",
                P::NAME
            ),
        ))
    }

    fn lease(&self, queue: u32, port: u16) -> Rc<PortLease<P>> {
        Rc::new(PortLease {
            registry: self.clone(),
            port,
            queue,
            reuse_after: Cell::new(None),
        })
    }
}

impl Registry {
    fn expire(&mut self, port: u16, now: Instant) {
        if self.reservations.get(&port).is_some_and(|reservation| {
            reservation.owners.is_empty()
                && reservation.reuse_after.is_none_or(|until| until <= now)
        }) {
            self.reservations.remove(&port);
        }
    }
}

impl<P: Protocol> PortLease<P> {
    pub(crate) fn port(&self) -> u16 {
        self.port
    }

    pub(crate) fn hold_until(&self, until: Instant) {
        self.reuse_after.set(Some(
            self.reuse_after.get().map_or(until, |old| old.max(until)),
        ));
    }
}

impl<P: Protocol> Drop for PortLease<P> {
    fn drop(&mut self) {
        let mut registry = self
            .registry
            .inner
            .lock()
            .expect("port registry mutex poisoned");
        let reservation = registry
            .reservations
            .get_mut(&self.port)
            .expect("live port lease must retain its reservation");
        assert!(reservation.owners.remove(&self.queue));
        reservation.reuse_after = reservation.reuse_after.max(self.reuse_after.get());
        registry.expire(self.port, Instant::now());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tcp::PortRegistry;
    use std::{sync::Barrier, thread};

    #[test]
    fn simultaneous_workers_reserve_distinct_ports() {
        let ports = PortRegistry::default();
        let barrier = Barrier::new(3);
        thread::scope(|scope| {
            let workers: Vec<_> = [7, 0, 2]
                .into_iter()
                .map(|queue| {
                    let (ports, barrier) = (&ports, &barrier);
                    scope.spawn(move || {
                        let lease = ports.connect(queue).unwrap();
                        barrier.wait();
                        lease.port()
                    })
                })
                .collect();
            let assigned: BTreeSet<_> = workers
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .collect();
            assert_eq!(assigned.len(), 3);
        });
        assert!(ports.inner.lock().unwrap().reservations.is_empty());
    }

    #[test]
    fn listeners_share_across_queues_but_exclude_outbound_and_duplicate_binds() {
        let ports = PortRegistry::default();
        let first = ports.listen(7, FIRST_EPHEMERAL).unwrap();
        let second = ports.listen(0, FIRST_EPHEMERAL).unwrap();
        assert_eq!(
            ports.listen(7, FIRST_EPHEMERAL).err().unwrap().kind(),
            io::ErrorKind::AddrInUse
        );
        let outbound = ports.connect(2).unwrap();
        assert_eq!(outbound.port(), FIRST_EPHEMERAL + 1);
        assert_eq!(
            ports.listen(0, outbound.port()).err().unwrap().kind(),
            io::ErrorKind::AddrInUse
        );
        drop(first);
        drop(second);
        let accepted = outbound.clone();
        drop(outbound);
        assert!(ports.listen(7, accepted.port()).is_err());
        let port = accepted.port();
        drop(accepted);
        ports.listen(7, port).unwrap();
    }

    #[test]
    fn exhaustion_and_cancelled_reservations_release_capacity() {
        let ports = PortRegistry::default();
        let mut leases: Vec<_> = (FIRST_EPHEMERAL..=u16::MAX)
            .map(|_| ports.connect(0).unwrap())
            .collect();
        assert_eq!(
            ports.connect(2).err().unwrap().kind(),
            io::ErrorKind::AddrNotAvailable
        );
        let released = leases.pop().unwrap();
        let port = released.port();
        drop(released);
        assert_eq!(ports.connect(2).unwrap().port(), port);
    }

    #[test]
    fn eligible_ports_still_exclude_listeners_and_other_connections() {
        let ports = PortRegistry::default();
        let listener = ports.listen(0, FIRST_EPHEMERAL).unwrap();
        let first = ports
            .connect_matching(7, |port| port <= FIRST_EPHEMERAL + 1)
            .unwrap();
        assert_eq!(first.port(), FIRST_EPHEMERAL + 1);
        assert_eq!(
            ports
                .connect_matching(2, |port| port <= FIRST_EPHEMERAL + 1)
                .err()
                .unwrap()
                .kind(),
            io::ErrorKind::AddrNotAvailable
        );
        drop(listener);
        assert_eq!(
            ports
                .connect_matching(2, |port| port <= FIRST_EPHEMERAL + 1)
                .unwrap()
                .port(),
            FIRST_EPHEMERAL,
        );
    }

    #[test]
    fn last_lease_preserves_longest_hold_down_until_expiry() {
        let ports = PortRegistry::default();
        let first = ports.listen(0, FIRST_EPHEMERAL).unwrap();
        let accepted = first.clone();
        let second = ports.listen(7, FIRST_EPHEMERAL).unwrap();
        let until = Instant::now() + REUSE_DELAY;
        first.hold_until(until);
        second.hold_until(until + REUSE_DELAY);
        drop(first);
        drop(second);
        assert!(ports.listen(0, FIRST_EPHEMERAL).is_err());
        drop(accepted);
        assert!(ports.listen(2, FIRST_EPHEMERAL).is_err());
        {
            let mut registry = ports.inner.lock().unwrap();
            registry.expire(FIRST_EPHEMERAL, until);
            assert!(registry.reservations.contains_key(&FIRST_EPHEMERAL));
            registry.expire(FIRST_EPHEMERAL, until + REUSE_DELAY);
        }
        ports.listen(2, FIRST_EPHEMERAL).unwrap();
    }
}
