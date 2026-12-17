mod common;

use common::{id, node, prices, trades};
use titan_node::{RateMbps, Topology, TopologyError, WindowSize};

#[test]
fn given_a_duplicate_node_id_when_building_then_the_id_is_rejected() {
    let mut third = node(3);
    third.id = id(2);

    let error = Topology::new(vec![node(1), node(2), third], vec![prices()]).unwrap_err();

    assert_eq!(error, TopologyError::DuplicateNodeId(id(2)));
}

#[test]
fn given_a_shared_endpoint_when_building_then_the_endpoint_is_rejected() {
    let mut third = node(3);
    third.addr = node(1).addr;

    let error = Topology::new(vec![node(1), node(2), third], vec![prices()]).unwrap_err();

    assert_eq!(error, TopologyError::DuplicateEndpoint(node(1).addr));
}

#[test]
fn given_an_unknown_source_or_destination_when_building_then_the_missing_node_is_reported() {
    for (source, destination) in [(3, 2), (1, 3)] {
        let mut route = prices();
        route.source = id(source);
        route.destination = id(destination);

        let error = Topology::new(vec![node(1), node(2)], vec![route]).unwrap_err();

        assert_eq!(
            error,
            TopologyError::UnknownNode {
                route: id(7),
                node: id(3)
            }
        );
    }
}

#[test]
fn given_the_same_source_and_destination_when_building_then_the_route_is_rejected() {
    let mut route = prices();
    route.destination = route.source;

    let error = Topology::new(vec![node(1), node(2)], vec![route]).unwrap_err();

    assert_eq!(error, TopologyError::SameNode(id(7)));
}

#[test]
fn given_duplicate_route_ids_when_building_then_the_id_is_rejected() {
    let prices = prices();
    let mut trades = trades();
    trades.id = prices.id;

    let error = Topology::new(vec![node(1), node(2)], vec![prices, trades]).unwrap_err();

    assert_eq!(error, TopologyError::DuplicateRouteId(id(7)));
}

#[test]
fn given_duplicate_topics_when_building_then_the_topic_is_rejected() {
    let mut trades = trades();
    trades.topic = prices().topic;

    let error = Topology::new(vec![node(1), node(2)], vec![prices(), trades]).unwrap_err();

    assert_eq!(
        error,
        TopologyError::DuplicateTopic("market.prices".to_owned())
    );
}

#[test]
fn given_no_readers_when_building_then_the_route_is_rejected() {
    let mut route = prices();
    route.readers.clear();

    let error = Topology::new(vec![node(1), node(2)], vec![route]).unwrap_err();

    assert_eq!(error, TopologyError::InvalidReaders(id(7)));
}

#[test]
fn given_a_repeated_reader_when_building_then_the_duplicate_client_is_reported() {
    let mut route = prices();
    route.readers = vec![id(201), id(201)];

    let error = Topology::new(vec![node(1), node(2)], vec![route]).unwrap_err();

    assert_eq!(error, TopologyError::DuplicateClient(id(201)));
}

#[test]
fn given_two_routes_with_the_same_publisher_when_building_then_the_client_is_rejected() {
    let prices = prices();
    let mut trades = trades();
    trades.publisher = prices.publisher;

    let error = Topology::new(vec![node(1), node(2)], vec![prices, trades]).unwrap_err();

    assert_eq!(error, TopologyError::DuplicateClient(id(101)));
}

#[test]
fn given_two_routes_with_the_same_reader_when_building_then_the_client_is_rejected() {
    let mut trades = trades();
    trades.readers = vec![id(202)];

    let error = Topology::new(vec![node(1), node(2)], vec![prices(), trades]).unwrap_err();

    assert_eq!(error, TopologyError::DuplicateClient(id(202)));
}

#[test]
fn given_a_reader_as_a_publisher_when_building_then_the_client_is_rejected() {
    let mut trades = trades();
    trades.publisher = id(201);

    let error = Topology::new(vec![node(1), node(2)], vec![prices(), trades]).unwrap_err();

    assert_eq!(error, TopologyError::DuplicateClient(id(201)));
}

#[test]
fn given_three_nodes_when_building_then_routes_can_have_different_peers() {
    let mut prices = prices();
    prices.destination = id(3);
    let nodes = vec![node(1), node(2), node(3)];

    let topology = Topology::new(nodes, vec![prices, trades()]).unwrap();

    assert_eq!(topology.nodes().len(), 3);
    assert_eq!(topology.routes()[0].destination, id(3));
    assert_eq!(topology.routes()[1].destination, id(2));
}

#[test]
fn given_a_simulation_window_when_building_then_the_small_window_is_preserved() {
    let mut route = prices();
    route.window = WindowSize::try_from(4).unwrap();

    let topology = Topology::new(vec![node(1), node(2)], vec![route]).unwrap();

    assert_eq!(topology.routes()[0].window.get(), 4);
}

#[test]
fn given_nine_readers_when_building_then_the_topology_keeps_all_nine() {
    let mut route = prices();
    route.readers = (201..=209).map(id).collect();

    let topology = Topology::new(vec![node(1), node(2)], vec![route]).unwrap();

    assert_eq!(topology.routes()[0].readers.len(), 9);
}

#[test]
fn given_oversubscribed_routes_when_building_then_the_topology_preserves_both_rates() {
    let mut prices = prices();
    prices.rate_mbps = RateMbps::try_from(500).unwrap();

    let topology = Topology::new(vec![node(1), node(2)], vec![prices, trades()]).unwrap();

    assert_eq!(topology.nodes()[0].egress_mbps.get(), 500);
    assert_eq!(topology.routes()[0].rate_mbps.get(), 500);
    assert_eq!(topology.routes()[1].rate_mbps.get(), 50);
}

#[test]
fn given_a_configured_topic_when_looking_it_up_then_its_route_and_readers_are_returned() {
    let topology = Topology::new(vec![node(1), node(2)], vec![prices(), trades()]).unwrap();

    let prices = topology.route("market.prices").unwrap();
    let trades = topology.route("market.trades").unwrap();

    assert_eq!(prices.id, id(7));
    assert_eq!(prices.readers, [id(201), id(202)]);
    assert_eq!(trades.id, id(8));
    assert_eq!(trades.readers, [id(203)]);
}

#[test]
fn given_a_partial_or_mixed_case_topic_when_looking_it_up_then_no_route_matches() {
    let topology = Topology::new(vec![node(1), node(2)], vec![prices()]).unwrap();

    let partial = topology.route("market");
    let mixed_case = topology.route("Market.prices");

    assert!(partial.is_none());
    assert!(mixed_case.is_none());
}
