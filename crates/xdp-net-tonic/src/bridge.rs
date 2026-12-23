//! Standard tonic transport on an external Tokio runtime. Start
//! [`xdp_net::bridge::XdpBridge::run`] on each network worker first.
//! Unlike the worker-local API, these adapters use bounded copying relays.

mod connector;
mod incoming;
mod io;
#[cfg(feature = "bridge-tls")]
pub mod tls;

pub use connector::BridgeConnector;
pub use incoming::BridgeIncoming;
pub use io::BridgeIo;
#[cfg(feature = "bridge-tls")]
pub use tls::BridgeTransport;
