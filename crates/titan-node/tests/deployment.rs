mod common;

use common::{id, node, prices, trades};
use titan_node::{
    Deployment, DeploymentError, Direction, RateMbps, RouteDescriptor, Topic, Topology, WindowSize,
};

fn two_nodes(routes: Vec<RouteDescriptor>) -> Topology {
    Topology::new(vec![node(1), node(2)], routes).unwrap()
}

#[test]
fn given_two_outgoing_routes_when_deploying_then_the_sender_shares_one_workspace() {
    let topology = two_nodes(vec![prices(), trades()]);

    let deployment = Deployment::new(topology, id(1)).unwrap();

    assert_eq!(deployment.memory_bytes(), 2_168_576);
}

#[test]
fn given_three_readers_on_two_routes_when_deploying_then_the_receiver_needs_two_rings() {
    let topology = two_nodes(vec![prices(), trades()]);

    let deployment = Deployment::new(topology, id(2)).unwrap();

    assert_eq!(deployment.memory_bytes(), 2_168_320);
}

#[test]
fn given_opposite_routes_when_sizing_memory_then_only_the_outgoing_window_needs_a_bitmap() {
    let mut reply = trades();
    reply.source = id(2);
    reply.destination = id(1);
    reply.window = WindowSize::try_from(64).unwrap();
    let topology = two_nodes(vec![prices(), reply]);

    let deployment = Deployment::new(topology, id(2)).unwrap();

    assert_eq!(deployment.memory_bytes(), 1_169_928);
}

#[test]
fn given_opposite_routes_when_deploying_each_node_then_directions_are_reversed() {
    for (local, peer, prices_direction, trades_direction) in [
        (1, 2, Direction::Sender, Direction::Receiver),
        (2, 1, Direction::Receiver, Direction::Sender),
    ] {
        let mut reverse = trades();
        reverse.source = id(2);
        reverse.destination = id(1);
        let topology = two_nodes(vec![prices(), reverse]);

        let deployment = Deployment::new(topology, id(local)).unwrap();

        assert_eq!(deployment.local().id, id(local));
        let routes = deployment.routes();
        assert_eq!(routes.len(), 2);
        assert_eq!(routes[0].descriptor().topic.as_str(), "market.prices");
        assert_eq!(routes[0].direction(), prices_direction);
        assert_eq!(routes[1].direction(), trades_direction);
        assert!(routes.iter().all(|route| route.peer() == node(peer).addr));
    }
}

#[test]
fn given_an_unknown_local_id_when_deploying_then_the_missing_node_is_reported() {
    let topology = two_nodes(vec![prices()]);

    let error = Deployment::new(topology, id(3)).unwrap_err();

    assert_eq!(error, DeploymentError::UnknownLocalNode(id(3)));
}

#[test]
fn given_one_or_three_nodes_when_deploying_then_the_node_count_is_rejected() {
    for count in [1, 3] {
        let nodes = (1..=count).map(node).collect();
        let topology = Topology::new(nodes, vec![]).unwrap();

        let error = Deployment::new(topology, id(1)).unwrap_err();

        assert_eq!(error, DeploymentError::InvalidNodeCount(count.into()));
    }
}

#[test]
fn given_a_window_at_either_limit_when_deploying_then_it_is_accepted() {
    for size in [64, 4096] {
        let mut route = prices();
        route.window = WindowSize::try_from(size).unwrap();
        let topology = two_nodes(vec![route]);

        let deployment = Deployment::new(topology, id(1)).unwrap();

        assert_eq!(deployment.routes()[0].descriptor().window.get(), size);
    }
}

#[test]
fn given_a_window_outside_the_limits_when_deploying_then_the_route_is_reported() {
    for size in [32, 8192] {
        let mut route = prices();
        route.window = WindowSize::try_from(size).unwrap();
        let topology = two_nodes(vec![route]);

        let error = Deployment::new(topology, id(1)).unwrap_err();

        assert_eq!(
            error,
            DeploymentError::WindowOutOfRange { route: id(7), size }
        );
    }
}

#[test]
fn given_eight_readers_when_deploying_then_all_are_kept() {
    let mut route = prices();
    route.readers = (201..=208).map(id).collect();
    let topology = two_nodes(vec![route]);

    let deployment = Deployment::new(topology, id(2)).unwrap();

    assert_eq!(deployment.routes()[0].descriptor().readers.len(), 8);
}

#[test]
fn given_nine_readers_when_deploying_then_the_route_is_rejected() {
    let mut route = prices();
    route.readers = (201..=209).map(id).collect();
    let topology = two_nodes(vec![route]);

    let error = Deployment::new(topology, id(1)).unwrap_err();

    assert_eq!(
        error,
        DeploymentError::TooManyReaders {
            route: id(7),
            count: 9
        }
    );
}

fn routes_with_readers(count: u32, readers_per_route: usize) -> Vec<RouteDescriptor> {
    let mut readers = (201..).map(id);
    (1..=count)
        .map(|n| RouteDescriptor {
            id: id(n),
            topic: Topic::try_from(format!("prices.{n}")).unwrap(),
            publisher: id(100 + n),
            readers: readers.by_ref().take(readers_per_route).collect(),
            rate_mbps: RateMbps::try_from(1).unwrap(),
            ..prices()
        })
        .collect()
}

#[test]
fn given_sixteen_maximum_send_windows_when_deploying_then_the_node_fits_its_memory_budget() {
    let mut routes = routes_with_readers(16, 1);
    for route in &mut routes {
        route.window = WindowSize::try_from(4096).unwrap();
    }
    let topology = two_nodes(routes);

    let deployment = Deployment::new(topology, id(1)).unwrap();

    assert_eq!(deployment.memory_bytes(), 68_204_032);
}

#[test]
fn given_sixteen_routes_when_deploying_then_all_are_kept() {
    let topology = two_nodes(routes_with_readers(16, 1));

    let deployment = Deployment::new(topology, id(1)).unwrap();

    assert_eq!(deployment.routes().len(), 16);
}

#[test]
fn given_seventeen_routes_when_deploying_then_the_route_limit_is_exceeded() {
    let topology = two_nodes(routes_with_readers(17, 1));

    let error = Deployment::new(topology, id(1)).unwrap_err();

    assert_eq!(
        error,
        DeploymentError::TooManyRoutes {
            node: id(1),
            count: 17
        }
    );
}

#[test]
fn given_32_clients_on_one_node_when_deploying_then_the_node_is_accepted() {
    let topology = two_nodes(routes_with_readers(4, 8));

    let deployment = Deployment::new(topology, id(2)).unwrap();

    assert_eq!(deployment.routes().len(), 4);
}

#[test]
fn given_33_clients_on_the_peer_when_deploying_then_the_peer_is_reported() {
    let mut routes = routes_with_readers(4, 8);
    let mut reply = trades();
    reply.source = id(2);
    reply.destination = id(1);
    reply.publisher = id(300);
    reply.readers = vec![id(301)];
    routes.push(reply);
    let topology = two_nodes(routes);

    let error = Deployment::new(topology, id(1)).unwrap_err();

    assert_eq!(
        error,
        DeploymentError::TooManyClients {
            node: id(2),
            count: 33
        }
    );
}
