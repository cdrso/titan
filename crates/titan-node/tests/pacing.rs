mod common;

use common::{id, node, prices, trades};
use titan_node::{Deployment, DeploymentError, RateMbps, Topology};

#[test]
fn given_475_of_500_mbps_when_deploying_then_the_data_budget_fits_exactly() {
    let mut prices = prices();
    prices.rate_mbps = RateMbps::try_from(425).unwrap();
    let topology = Topology::new(vec![node(1), node(2)], vec![prices, trades()]).unwrap();

    let deployment = Deployment::new(topology, id(1));

    assert!(deployment.is_ok());
}

#[test]
fn given_476_of_500_mbps_when_deploying_the_receiver_then_the_sender_is_over_budget() {
    let mut prices = prices();
    prices.rate_mbps = RateMbps::try_from(426).unwrap();
    let topology = Topology::new(vec![node(1), node(2)], vec![prices, trades()]).unwrap();

    let error = Deployment::new(topology, id(2)).unwrap_err();

    assert_eq!(
        error,
        DeploymentError::DataBudgetExceeded {
            node: id(1),
            required_bps: 476_000_000,
            available_bps: 475_000_000,
        }
    );
}

#[test]
fn given_the_maximum_rate_when_deploying_then_the_error_reports_full_bits_per_second() {
    let mut sender = node(1);
    sender.egress_mbps = RateMbps::try_from(100_000).unwrap();
    let mut route = prices();
    route.rate_mbps = sender.egress_mbps;
    let topology = Topology::new(vec![sender, node(2)], vec![route]).unwrap();

    let error = Deployment::new(topology, id(1)).unwrap_err();

    assert_eq!(
        error,
        DeploymentError::DataBudgetExceeded {
            node: id(1),
            required_bps: 100_000_000_000,
            available_bps: 95_000_000_000,
        }
    );
}

#[test]
fn given_two_readers_on_one_route_when_deploying_then_one_status_budget_suffices() {
    let mut receiver = node(2);
    receiver.egress_mbps = RateMbps::try_from(3).unwrap();
    let topology = Topology::new(vec![node(1), receiver], vec![prices()]).unwrap();

    let deployment = Deployment::new(topology, id(2));

    assert!(deployment.is_ok());
}

#[test]
fn given_two_incoming_routes_when_deploying_then_both_need_status_bandwidth() {
    let mut receiver = node(2);
    receiver.egress_mbps = RateMbps::try_from(3).unwrap();
    let topology = Topology::new(vec![node(1), receiver], vec![prices(), trades()]).unwrap();

    let error = Deployment::new(topology, id(1)).unwrap_err();

    assert_eq!(
        error,
        DeploymentError::ControlBudgetExceeded {
            node: id(2),
            required_bps: 220_800,
            available_bps: 150_000,
        }
    );
}

#[test]
fn given_opposite_routes_when_deploying_then_heartbeat_and_status_costs_add_up() {
    let mut peer = node(2);
    peer.egress_mbps = RateMbps::try_from(4).unwrap();
    let mut reply = trades();
    reply.source = id(2);
    reply.destination = id(1);
    reply.rate_mbps = RateMbps::try_from(1).unwrap();
    let topology = Topology::new(vec![node(1), peer], vec![prices(), reply]).unwrap();

    let error = Deployment::new(topology, id(2)).unwrap_err();

    assert_eq!(
        error,
        DeploymentError::ControlBudgetExceeded {
            node: id(2),
            required_bps: 104_000 + 110_400,
            available_bps: 200_000,
        }
    );
}
