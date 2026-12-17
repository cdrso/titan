use std::{net::SocketAddrV4, num::NonZeroU32};
use titan_node::{Endpoint, NodeDescriptor, RateMbps, RouteDescriptor, Topic, WindowSize};

pub fn id(value: u32) -> NonZeroU32 {
    NonZeroU32::new(value).unwrap()
}

pub fn node(n: u8) -> NodeDescriptor {
    NodeDescriptor {
        id: id(n.into()),
        addr: Endpoint::try_from(SocketAddrV4::new([192, 0, 2, n].into(), 9100)).unwrap(),
        egress_mbps: RateMbps::try_from(500).unwrap(),
    }
}

pub fn prices() -> RouteDescriptor {
    RouteDescriptor {
        id: id(7),
        topic: Topic::try_from("market.prices".to_owned()).unwrap(),
        schema: id(41),
        revision: id(1),
        source: id(1),
        destination: id(2),
        publisher: id(101),
        readers: vec![id(201), id(202)],
        window: WindowSize::try_from(1024).unwrap(),
        rate_mbps: RateMbps::try_from(400).unwrap(),
    }
}

pub fn trades() -> RouteDescriptor {
    RouteDescriptor {
        id: id(8),
        topic: Topic::try_from("market.trades".to_owned()).unwrap(),
        schema: id(42),
        publisher: id(102),
        readers: vec![id(203)],
        rate_mbps: RateMbps::try_from(50).unwrap(),
        ..prices()
    }
}
