use anyhow::Result;
use support::{Backend, Mode, Scenario};
use xdp_net_test as support;

macro_rules! network_case {
    ($name:ident, $body:expr) => {
        #[test]
        fn $name() -> Result<()> {
            $body
        }
    };
}

mod raw {
    use super::*;
    network_case!(single_frame, support::raw(false));
    network_case!(duplex_stress, support::raw(true));
}

mod harness {
    use super::*;
    network_case!(panic_cleanup, support::panic_cleanup());
}

mod http {
    use super::*;
    network_case!(
        keep_alive_large_body_and_backpressure,
        support::http1_keep_alive()
    );
    network_case!(concurrent_requests, support::http1_concurrent());
}

macro_rules! echo_cases {
    ($backend:expr) => {
        network_case!(
            dynamic_arp_and_icmp,
            support::echo_case($backend, Scenario::Arp)
        );
        network_case!(exact_echo, support::echo_case($backend, Scenario::Exact));
        network_case!(
            sequential_connections,
            support::echo_case($backend, Scenario::Sequential)
        );
        network_case!(
            concurrent_clients,
            support::echo_case($backend, Scenario::Concurrent)
        );
        network_case!(
            paused_reader_flow_control,
            support::echo_case($backend, Scenario::Paused)
        );
        network_case!(
            reset_and_reconnect,
            support::echo_case($backend, Scenario::Reset)
        );
        network_case!(active_open, support::active_open($backend, false));
        network_case!(
            client_egress_delay,
            support::echo_case($backend, Scenario::Delay)
        );
        network_case!(
            ack_loss_retransmission,
            support::echo_case($backend, Scenario::AckLoss)
        );
        network_case!(
            connection_timeout,
            support::diagnostic($backend, Mode::Timeout)
        );
    };
}

mod sync_tcp {
    use super::*;
    echo_cases!(Backend::Sync);
}

mod async_tcp {
    use super::*;
    echo_cases!(Backend::Async);
    network_case!(
        write_half_close_preserves_read_side,
        support::active_open(Backend::Async, true)
    );
    network_case!(
        cancelled_connects,
        support::diagnostic(Backend::Async, Mode::Cancel)
    );
    network_case!(cancelled_read, support::cancelled_read());
    network_case!(
        shutdown_wakes_pending_accept,
        support::diagnostic(Backend::Async, Mode::Shutdown)
    );
    network_case!(
        ingress_flood_fairness,
        support::echo_case(Backend::Async, Scenario::Flood)
    );
}
