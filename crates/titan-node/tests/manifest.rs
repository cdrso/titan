mod common;

use common::{node, prices, trades};
use titan_node::{NodeDescriptor, Topology};

const MANIFEST: &str = include_str!("../../../lab.toml");

#[test]
fn given_the_lab_manifest_when_parsing_then_both_routes_are_loaded() {
    let input = MANIFEST;

    let topology: Topology = toml::from_str(input).unwrap();

    assert_eq!(topology.nodes().len(), 2);
    assert_eq!(topology.routes().len(), 2);
    assert_eq!(topology.route("market.prices").unwrap().id.get(), 7);
    assert_eq!(topology.route("market.trades").unwrap().id.get(), 8);
}

#[test]
fn given_unsorted_readers_when_exporting_a_topology_then_the_manifest_matches_the_lab_fixture() {
    let mut prices = prices();
    prices.readers.reverse();
    let topology = Topology::new(vec![node(1), node(2)], vec![prices, trades()]).unwrap();
    let expected: toml::Table = toml::from_str(MANIFEST).unwrap();

    let manifest = toml::Table::try_from(&topology).unwrap();

    assert_eq!(manifest, expected);
}

#[test]
fn given_a_valid_topology_when_round_tripping_then_the_manifest_is_preserved() {
    let empty = Topology::new(vec![], vec![]).unwrap();
    let populated = Topology::new(vec![node(1), node(2)], vec![prices(), trades()]).unwrap();
    for topology in [empty, populated] {
        let manifest = toml::Table::try_from(&topology).unwrap();

        let restored: Topology = manifest.try_into().unwrap();

        assert_eq!(
            toml::Table::try_from(&restored).unwrap(),
            toml::Table::try_from(&topology).unwrap()
        );
    }
}

#[test]
fn given_a_zero_port_when_parsing_a_node_then_the_endpoint_is_rejected() {
    let input = r#"
        id = 1
        addr = "192.0.2.1:0"
        egress_mbps = 500
    "#;

    let result = toml::from_str::<NodeDescriptor>(input);

    assert!(result.is_err());
}

#[test]
fn given_invalid_manifest_fields_when_parsing_then_the_manifest_is_rejected() {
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
        assert_ne!(input, MANIFEST, "missing fixture field {from}");

        let result = toml::from_str::<Topology>(&input);

        assert!(result.is_err(), "accepted {from} -> {to}");
    }
}

#[test]
fn given_unsorted_readers_when_parsing_then_reader_ids_are_sorted() {
    let input = MANIFEST.replace("[201, 202]", "[202, 201]");
    assert_ne!(input, MANIFEST);

    let topology: Topology = toml::from_str(&input).unwrap();

    let readers = &topology.route("market.prices").unwrap().readers;
    assert_eq!(readers[0].get(), 201);
    assert_eq!(readers[1].get(), 202);
}

#[test]
fn given_a_duplicate_topic_when_parsing_then_topology_validation_runs() {
    let input = MANIFEST.replace("market.trades", "market.prices");

    let error = toml::from_str::<Topology>(&input).unwrap_err();

    assert!(error.message().contains("duplicate topic"));
}
