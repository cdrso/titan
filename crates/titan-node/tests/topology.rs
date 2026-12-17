use std::{net::SocketAddrV4, num::NonZeroU32};
use titan_node::{
    Endpoint, NodeDescriptor, RateMbps, RouteDescriptor, Topic, Topology, TopologyError, WindowSize,
};

fn id(value: u32) -> NonZeroU32 {
    NonZeroU32::new(value).unwrap()
}

const MANIFEST: &str = include_str!("../../../lab.toml");

fn node(n: u8) -> NodeDescriptor {
    NodeDescriptor {
        id: id(n.into()),
        addr: Endpoint::try_from(SocketAddrV4::new([192, 0, 2, n].into(), 9100)).unwrap(),
        egress_mbps: RateMbps::try_from(500).unwrap(),
    }
}

fn route() -> RouteDescriptor {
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

#[test]
fn endpoint_checks_the_address_and_port_without_a_topology() {
    for input in ["1.0.0.1:1", "127.0.0.1:9100", "223.0.0.1:65535"] {
        let addr = input.parse::<SocketAddrV4>().unwrap();
        assert_eq!(Endpoint::try_from(addr).unwrap().get(), addr);
    }
    for input in [
        "0.1.2.3:9100",
        "224.0.0.1:9100",
        "240.0.0.1:9100",
        "127.0.0.1:0",
    ] {
        let addr = input.parse::<SocketAddrV4>().unwrap();
        assert_eq!(
            Endpoint::try_from(addr),
            Err(TopologyError::InvalidEndpoint(addr))
        );
    }
}

#[test]
fn node_deserialization_rejects_an_invalid_endpoint() {
    let input = r#"
        id = 1
        addr = "192.0.2.1:0"
        egress_mbps = 500
    "#;
    assert!(toml::from_str::<NodeDescriptor>(input).is_err());
}

#[test]
fn construction_checks_all_nodes() {
    let mut third = node(3);
    third.id = id(2);
    assert_eq!(
        Topology::new(vec![node(1), node(2), third], vec![route()]).unwrap_err(),
        TopologyError::DuplicateNodeId(id(2))
    );

    let mut third = node(3);
    let addr = node(1).addr;
    third.addr = addr;
    assert_eq!(
        Topology::new(vec![node(1), node(2), third], vec![route()]).unwrap_err(),
        TopologyError::DuplicateEndpoint(addr)
    );
}

#[test]
fn construction_checks_route_references_without_a_separate_validation_call() {
    let mut prices = route();
    prices.destination = id(3);
    assert_eq!(
        Topology::new(vec![node(1), node(2)], vec![prices]).unwrap_err(),
        TopologyError::UnknownNode {
            route: id(7),
            node: id(3)
        }
    );
}

#[test]
fn topology_can_describe_multiple_peers_and_simulation_windows() {
    let mut prices = route();
    prices.destination = id(3);
    prices.window = WindowSize::try_from(4).unwrap();
    let topology = Topology::new(vec![node(1), node(2), node(3)], vec![prices]).unwrap();
    assert_eq!(topology.nodes().len(), 3);
    assert_eq!(topology.routes()[0].destination, id(3));

    let input = MANIFEST.replace("window = 1024", "window = 8").replacen(
        "destination = 2",
        "destination = 3",
        1,
    ) + r#"
[[node]]
id = 3
addr = "192.0.2.3:9100"
egress_mbps = 500
"#;
    let topology: Topology = toml::from_str(&input).unwrap();
    assert_eq!(topology.nodes().len(), 3);
    assert_eq!(topology.route("market.prices").unwrap().window.get(), 8);
}

#[test]
fn malformed_manifest_fields_fail_at_deserialization() {
    for (from, to) in [
        ("format_version = 1", "format_version = 2"),
        ("format_version = 1", "format = 1"),
        ("format_version = 1", "format_version = 1\nextra = 1"),
        ("id = 1", "id = 1\nextra = 1"),
        ("id = 1", "id = 0"),
        ("192.0.2.1:9100", "0.0.0.0:9100"),
        ("192.0.2.1:9100", "224.0.0.1:9100"),
        ("192.0.2.1:9100", "255.255.255.255:9100"),
        ("192.0.2.1:9100", "192.0.2.1:0"),
        ("id = 7", "id = 7\nextra = 1"),
        ("id = 7", "id = 7\nid = 7"),
        ("id = 7", "id = 0"),
        ("revision = 1", ""),
        ("market.prices", "Market"),
        ("window = 1024", "window = 96"),
        ("rate_mbps = 400", "rate_mbps = 0"),
        ("egress_mbps = 500", "egress_mbps = 100001"),
    ] {
        let input = MANIFEST.replacen(from, to, 1);
        assert!(
            toml::from_str::<Topology>(&input).is_err(),
            "{from} -> {to}"
        );
    }
}

#[test]
fn inconsistent_routes_fail_at_construction() {
    for (from, to) in [
        ("source = 1", "source = 3"),
        ("destination = 2", "destination = 1"),
        ("id = 8", "id = 7"),
        ("market.trades", "market.prices"),
        ("publisher = 102", "publisher = 101"),
        ("publisher = 102", "publisher = 201"),
        ("[201, 202]", "[]"),
        ("[201, 202]", "[201, 201]"),
        ("[203]", "[202]"),
    ] {
        let input = MANIFEST.replacen(from, to, 1);
        assert!(
            toml::from_str::<Topology>(&input).is_err(),
            "{from} -> {to}"
        );
    }
}

#[test]
fn topology_sorts_reader_ids_from_the_manifest() {
    let input = MANIFEST.replace("[201, 202]", "[202, 201]");
    let topology: Topology = toml::from_str(&input).unwrap();
    let prices = topology.route("market.prices").unwrap();
    assert_eq!(prices.readers, [id(201), id(202)]);
}

#[test]
fn topology_leaves_reader_count_limits_to_deployment() {
    let mut prices = route();
    prices.readers = (201..=209).map(id).collect();
    let topology = Topology::new(vec![node(1), node(2)], vec![prices]).unwrap();
    assert_eq!(topology.routes()[0].readers.len(), 9);
}

#[test]
fn topology_leaves_aggregate_bandwidth_checks_to_deployment() {
    // Both routes originate on node 1. Together they request 550 of its 500 Mb/s.
    let input = MANIFEST.replace("rate_mbps = 400", "rate_mbps = 500");
    let topology: Topology = toml::from_str(&input).unwrap();
    assert_eq!(
        topology.route("market.prices").unwrap().rate_mbps.get(),
        500
    );
}

#[test]
fn topic_selects_the_right_route_and_readers_on_shared_nodes() {
    let topology: Topology = toml::from_str(MANIFEST).unwrap();
    assert_eq!(topology.nodes().len(), 2);
    assert_eq!(topology.routes().len(), 2);
    let trades = topology.route("market.trades").unwrap();
    assert_eq!(trades.id, id(8));
    assert_eq!(trades.readers, [id(203)]);

    let prices = topology.route("market.prices").unwrap();
    assert_eq!(prices.id, id(7));
    assert_eq!(prices.readers, [id(201), id(202)]);
    assert!(topology.route("market").is_none());
    assert!(topology.route("Market.prices").is_none());
}

#[test]
fn topic_requires_one_to_63_allowed_ascii_bytes() {
    for name in ["x", "market.prices_2-a", &"a".repeat(63)] {
        assert_eq!(Topic::try_from(name.to_owned()).unwrap().as_str(), name);
    }
    for name in ["", "Market", "a b", "a/b", "é", &"a".repeat(64)] {
        assert!(Topic::try_from(name.to_owned()).is_err(), "{name:?}");
    }
}

#[test]
fn rate_accepts_only_the_inclusive_mbps_range() {
    for rate in [1, 100_000] {
        assert_eq!(RateMbps::try_from(rate).unwrap().get(), rate);
    }
    for rate in [0, 100_001, u32::MAX] {
        assert!(RateMbps::try_from(rate).is_err(), "{rate}");
    }
}

#[test]
fn ring_indexing_requires_a_nonzero_power_of_two() {
    for size in [0, 3, 63, 96, 4095] {
        assert!(WindowSize::try_from(size).is_err(), "{size}");
    }
    for size in [4, 8, 64, 1024, 4096] {
        let window = WindowSize::try_from(size).unwrap();
        assert_eq!(window.get(), size);
        assert_eq!((size + 1) & window.mask(), 1);
    }
}
