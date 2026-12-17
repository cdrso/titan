use crate::pacing::{
    CONTROL_PERCENT, DATA_PERCENT, HEARTBEAT_WIRE_BYTES, IDLE_PACKETS_PER_SECOND, STATUS_WIRE_BYTES,
};
use crate::{Endpoint, NodeDescriptor, NodeId, RouteDescriptor, RouteId, Topology};
use std::ops::RangeInclusive;

// These limits are hardcoded only for prototyping V0. Keep them separate from
// Topology so future deployments can choose their own capacities.
const REQUIRED_NODES: usize = 2;
const MAX_ROUTES_PER_NODE: usize = 16;
const MAX_CLIENTS_PER_NODE: usize = 32;
const MAX_READERS_PER_ROUTE: usize = 8;
const WINDOW_RANGE: RangeInclusive<u16> = 64..=4096;

/// The configuration one node needs from the shared [`Topology`].
#[derive(Debug)]
pub struct Deployment {
    local: NodeDescriptor,
    routes: Vec<ResolvedRoute>,
}

/// A [`RouteDescriptor`] with the local node's role and the remote UDP endpoint.
///
/// [`Deployment::new`] resolves the destination's address for a sender and
/// the source's address for a receiver. The descriptor retains the publisher
/// and reader IDs for both nodes.
#[derive(Debug)]
pub struct ResolvedRoute {
    descriptor: RouteDescriptor,
    peer: Endpoint,
    direction: Direction,
}

/// The local node's role in delivering application messages on a route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    /// The local node hosts the publisher.
    Sender,
    /// The local node hosts the required readers.
    Receiver,
}

/// A failure to prepare the configuration for a particular node.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum DeploymentError {
    /// The selected node does not appear in the shared topology.
    #[error("local node {0} is missing from the topology")]
    UnknownLocalNode(NodeId),
    /// The deployment requires a different number of nodes.
    #[error("expected {REQUIRED_NODES} nodes, got {0}")]
    InvalidNodeCount(usize),
    /// The node exceeds its combined limit for sending and receiving routes.
    #[error("node {node} has {count} routes, maximum is {MAX_ROUTES_PER_NODE}")]
    TooManyRoutes {
        /// Affected node.
        node: NodeId,
        /// Number of routes involving this node.
        count: usize,
    },
    /// The node hosts too many publishers and readers in total.
    #[error("node {node} has {count} clients, maximum is {MAX_CLIENTS_PER_NODE}")]
    TooManyClients {
        /// Affected node.
        node: NodeId,
        /// Number of local client assignments.
        count: usize,
    },
    /// The route exceeds the supported reader group size.
    #[error("route {route} has {count} readers, maximum is {MAX_READERS_PER_ROUTE}")]
    TooManyReaders {
        /// Affected route.
        route: RouteId,
        /// Number of required readers.
        count: usize,
    },
    /// The route's power-of-two window falls outside the deployment range.
    #[error("route {route} has a window of {size} messages, expected {WINDOW_RANGE:?}")]
    WindowOutOfRange {
        /// Affected route.
        route: RouteId,
        /// Configured capacity in messages.
        size: u16,
    },
    /// The sum of outgoing route rates exceeds the node's data allowance.
    #[error("node {node} needs {required_bps} bps for data, budget is {available_bps} bps")]
    DataBudgetExceeded {
        /// Sending node.
        node: NodeId,
        /// Combined rate of outgoing routes in bits per second.
        required_bps: u64,
        /// Bandwidth available for data and repairs in bits per second.
        available_bps: u64,
    },
    /// The node cannot sustain idle HEARTBEAT and STATUS traffic.
    #[error("node {node} needs {required_bps} bps for idle control, budget is {available_bps} bps")]
    ControlBudgetExceeded {
        /// Node sending the control packets.
        node: NodeId,
        /// Minimum idle traffic in bits per second.
        required_bps: u64,
        /// Bandwidth reserved for control packets in bits per second.
        available_bps: u64,
    },
}

fn check_limits(topology: &Topology) -> Result<(), DeploymentError> {
    if topology.nodes.len() != REQUIRED_NODES {
        return Err(DeploymentError::InvalidNodeCount(topology.nodes.len()));
    }

    for route in &topology.routes {
        if route.readers.len() > MAX_READERS_PER_ROUTE {
            return Err(DeploymentError::TooManyReaders {
                route: route.id,
                count: route.readers.len(),
            });
        }
        if !WINDOW_RANGE.contains(&route.window.get()) {
            return Err(DeploymentError::WindowOutOfRange {
                route: route.id,
                size: route.window.get(),
            });
        }
    }

    for node in &topology.nodes {
        let mut routes = 0;
        let mut clients = 0;
        for route in &topology.routes {
            if route.source == node.id {
                routes += 1;
                clients += 1;
            } else if route.destination == node.id {
                routes += 1;
                clients += route.readers.len();
            }
        }
        if routes > MAX_ROUTES_PER_NODE {
            return Err(DeploymentError::TooManyRoutes {
                node: node.id,
                count: routes,
            });
        }
        if clients > MAX_CLIENTS_PER_NODE {
            return Err(DeploymentError::TooManyClients {
                node: node.id,
                count: clients,
            });
        }
    }
    Ok(())
}

/// Check every node before resolving the deployment for one participant.
/// The route and rate limits bound the sums well within `u64`.
fn check_bandwidth(topology: &Topology) -> Result<(), DeploymentError> {
    const BITS_PER_MEGABIT: u64 = 1_000_000;

    for node in topology.nodes() {
        let egress_bps = u64::from(node.egress_mbps.get()) * BITS_PER_MEGABIT;
        let data_budget = egress_bps * DATA_PERCENT / 100;
        let control_budget = egress_bps * CONTROL_PERCENT / 100;

        let mut data_bps = 0;
        let mut control_bps = 0;
        for route in topology.routes() {
            if route.source == node.id {
                data_bps += u64::from(route.rate_mbps.get()) * BITS_PER_MEGABIT;
                control_bps += HEARTBEAT_WIRE_BYTES * 8 * IDLE_PACKETS_PER_SECOND;
            } else if route.destination == node.id {
                // One STATUS reports the entire reader group's progress.
                control_bps += STATUS_WIRE_BYTES * 8 * IDLE_PACKETS_PER_SECOND;
            }
        }

        if data_bps > data_budget {
            return Err(DeploymentError::DataBudgetExceeded {
                node: node.id,
                required_bps: data_bps,
                available_bps: data_budget,
            });
        }
        if control_bps > control_budget {
            return Err(DeploymentError::ControlBudgetExceeded {
                node: node.id,
                required_bps: control_bps,
                available_bps: control_budget,
            });
        }
    }
    Ok(())
}

impl Deployment {
    /// Consumes the topology and keeps only the selected node and its routes.
    /// Resolves each peer once so sending and receiving need no node lookup.
    ///
    /// # Errors
    ///
    /// Requires exactly two nodes, each with at most 16 routes and 32 local
    /// clients. Each route supports up to 8 readers and a window of 64–4096
    /// messages. Outgoing route rates may total up to 95% of each node's
    /// outbound bandwidth. Idle control packets must fit in the remaining 5%.
    /// Returns a [`DeploymentError`] if either node exceeds these limits or
    /// `local_id` is absent.
    pub fn new(topology: Topology, local_id: NodeId) -> Result<Self, DeploymentError> {
        check_limits(&topology)?;
        check_bandwidth(&topology)?;
        Self::resolve(topology, local_id)
    }

    fn resolve(topology: Topology, local_id: NodeId) -> Result<Self, DeploymentError> {
        let Topology { mut nodes, routes } = topology;
        let index = nodes
            .iter()
            .position(|node| node.id == local_id)
            .ok_or(DeploymentError::UnknownLocalNode(local_id))?;
        let local = nodes.swap_remove(index);

        let routes = routes
            .into_iter()
            .filter_map(|descriptor| {
                let (direction, peer_id) = if descriptor.source == local_id {
                    (Direction::Sender, descriptor.destination)
                } else if descriptor.destination == local_id {
                    (Direction::Receiver, descriptor.source)
                } else {
                    return None;
                };
                let peer = nodes
                    .iter()
                    .find(|node| node.id == peer_id)
                    .expect("Topology guarantees a distinct peer for every route")
                    .addr;
                Some(ResolvedRoute {
                    descriptor,
                    peer,
                    direction,
                })
            })
            .collect();

        Ok(Self { local, routes })
    }

    /// The node selected at startup, including its shared UDP endpoint.
    pub fn local(&self) -> &NodeDescriptor {
        &self.local
    }

    /// All routes involving the local node, in manifest order.
    pub fn routes(&self) -> &[ResolvedRoute] {
        &self.routes
    }
}

impl ResolvedRoute {
    /// The route configuration shared by both nodes.
    pub fn descriptor(&self) -> &RouteDescriptor {
        &self.descriptor
    }

    /// The remote node's UDP endpoint, for both data and control packets.
    pub fn peer(&self) -> Endpoint {
        self.peer
    }

    /// Whether this node sends or receives application messages on the route.
    pub fn direction(&self) -> Direction {
        self.direction
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{RateMbps, Topic, WindowSize};
    use std::{net::SocketAddrV4, num::NonZeroU32};

    fn id(value: u32) -> NonZeroU32 {
        NonZeroU32::new(value).unwrap()
    }

    fn three_nodes() -> Topology {
        let nodes = (1..=3)
            .map(|n| NodeDescriptor {
                id: id(n.into()),
                addr: Endpoint::try_from(SocketAddrV4::new([192, 0, 2, n].into(), 9100)).unwrap(),
                egress_mbps: RateMbps::try_from(500).unwrap(),
            })
            .collect();
        let route_to = |peer| RouteDescriptor {
            id: id(peer),
            topic: Topic::try_from(format!("prices.{peer}")).unwrap(),
            schema: id(41),
            revision: id(1),
            source: id(1),
            destination: id(peer),
            publisher: id(100 + peer),
            readers: vec![id(200 + peer)],
            window: WindowSize::try_from(1024).unwrap(),
            rate_mbps: RateMbps::try_from(50).unwrap(),
        };
        Topology::new(nodes, vec![route_to(3), route_to(2)]).unwrap()
    }

    #[test]
    fn given_two_peers_when_resolving_the_sender_then_each_route_has_its_own_endpoint() {
        let topology = three_nodes();
        let second = topology.nodes()[1].addr;
        let third = topology.nodes()[2].addr;

        let sender = Deployment::resolve(topology, id(1)).unwrap();

        assert_eq!(sender.routes().len(), 2);
        assert_eq!(sender.routes()[0].peer(), third);
        assert_eq!(sender.routes()[1].peer(), second);
    }

    #[test]
    fn given_an_unrelated_route_when_resolving_the_receiver_then_it_is_omitted() {
        let topology = three_nodes();

        let receiver = Deployment::resolve(topology, id(2)).unwrap();

        assert_eq!(receiver.routes().len(), 1);
        assert_eq!(receiver.routes()[0].descriptor().destination, id(2));
    }
}
