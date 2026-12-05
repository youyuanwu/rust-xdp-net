pub trait Protocol: Clone {
    const NAME: &'static str;
    const FLOW_TYPE: u32;
}

#[derive(Clone, Debug)]
pub struct Tcp;

impl Protocol for Tcp {
    const NAME: &'static str = "TCP";
    const FLOW_TYPE: u32 = 1;
}

#[derive(Clone, Debug)]
pub struct Udp;

impl Protocol for Udp {
    const NAME: &'static str = "UDP";
    const FLOW_TYPE: u32 = 2;
}
