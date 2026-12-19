use std::{net::SocketAddrV4, num::NonZeroU32};
use titan_lab::{EventRate, MessageSpec, PayloadLen, Schedule};
use titan_node::{
    ClientId, Endpoint, NodeDescriptor, RateMbps, RouteDescriptor, Topic, Topology, WindowSize,
};

pub fn id(value: u32) -> NonZeroU32 {
    NonZeroU32::new(value).unwrap()
}

pub fn topology() -> Topology {
    topology_with_price_readers(vec![id(201), id(202)])
}

pub fn topology_with_price_readers(readers: Vec<ClientId>) -> Topology {
    let nodes = [1, 2].map(|n| NodeDescriptor {
        id: id(n.into()),
        addr: Endpoint::try_from(SocketAddrV4::new([192, 0, 2, n].into(), 9100)).unwrap(),
        egress_mbps: RateMbps::try_from(500).unwrap(),
    });
    let prices = RouteDescriptor {
        id: id(7),
        topic: Topic::try_from("market.prices".to_owned()).unwrap(),
        schema: id(41),
        revision: id(1),
        source: id(1),
        destination: id(2),
        publisher: id(101),
        readers,
        window: WindowSize::try_from(1024).unwrap(),
        rate_mbps: RateMbps::try_from(400).unwrap(),
    };
    let trades = RouteDescriptor {
        id: id(8),
        topic: Topic::try_from("market.trades".to_owned()).unwrap(),
        schema: id(42),
        publisher: id(102),
        readers: vec![id(203)],
        rate_mbps: RateMbps::try_from(50).unwrap(),
        ..prices
    };
    Topology::new(nodes.into(), vec![prices, trades]).unwrap()
}

pub fn message(route: u32, bytes: usize) -> MessageSpec {
    MessageSpec {
        route_id: id(route),
        payload_len: PayloadLen::try_from(bytes).unwrap(),
    }
}

pub fn schedule(pattern: &[MessageSpec], count: u32) -> Schedule<'_> {
    Schedule::new(
        pattern,
        1_000_000_000,
        EventRate::try_from(count).unwrap(),
        NonZeroU32::MIN,
    )
    .unwrap()
}
