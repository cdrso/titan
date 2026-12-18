use crate::pacing::{CONTROL_PERCENT, DATA_PERCENT, IDLE_HEARTBEAT_BPS, IDLE_STATUS_BPS};
use crate::{Endpoint, NodeDescriptor, NodeId, RouteDescriptor, RouteId, Topology};
use std::ops::RangeInclusive;
use titan_protocol::MAX_DATAGRAM_BYTES;

const MIB: u64 = 1024 * 1024;

// These limits are hardcoded only for prototyping V0. Keep them separate from
// Topology so future deployments can choose their own capacities.
const REQUIRED_NODES: usize = 2;
const MAX_ROUTES_PER_NODE: usize = 16;
const MAX_CLIENTS_PER_NODE: usize = 32;
const MAX_READERS_PER_ROUTE: usize = 8;
const WINDOW_RANGE: RangeInclusive<u16> = 64..=4096;
const MAX_MEMORY_BYTES: u64 = 80 * MIB;

// Each slot holds 16 bytes of metadata and up to 1,024 payload bytes.
const SLOT_BYTES: u64 = 16 + 1024;
// All routes share one batch of receive buffers and one batch of send buffers.
const BUFFERS_PER_DIRECTION: u64 = 16;
const IO_WORKSPACE_BYTES: u64 = 2 * BUFFERS_PER_DIRECTION * MAX_DATAGRAM_BYTES as u64;

/// The configuration one node needs from the shared [`Topology`].
#[derive(Debug)]
pub struct Deployment {
    local: NodeDescriptor,
    routes: Vec<ResolvedRoute>,
    memory_bytes: u64,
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

impl RouteDescriptor {
    /// Returns the node's direction and peer ID, or `None` if it is outside this route.
    fn role_for(&self, node: NodeId) -> Option<(Direction, NodeId)> {
        if self.source == node {
            Some((Direction::Sender, self.destination))
        } else if self.destination == node {
            Some((Direction::Receiver, self.source))
        } else {
            None
        }
    }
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
    // If you have 16 EiB of RAM, can we borrow your machine for benchmarks?
    // this is for api correctness under all inputs more than anything
    /// The node's required byte count exceeds `u64::MAX`.
    #[error("arithmetic overflow calculating memory requirements for node {0}")]
    MemoryCalculationOverflow(NodeId),
    /// The node's rings, repair bitmaps and shared I/O buffers exceed its limit.
    #[error("node {node} needs {required_bytes} bytes, budget is {available_bytes} bytes")]
    MemoryBudgetExceeded {
        /// Affected node.
        node: NodeId,
        /// Combined storage required by the node.
        required_bytes: u64,
        /// Maximum storage allowed for these buffers.
        available_bytes: u64,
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
            let Some((direction, _)) = route.role_for(node.id) else {
                continue;
            };
            routes += 1;
            clients += match direction {
                Direction::Sender => 1,
                Direction::Receiver => route.readers.len(),
            };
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
    for node in topology.nodes() {
        let egress_bps = node.egress_mbps.as_bps();
        let data_budget = egress_bps * DATA_PERCENT / 100;
        let control_budget = egress_bps * CONTROL_PERCENT / 100;

        let mut data_bps = 0;
        let mut control_bps = 0;
        for route in topology.routes() {
            let Some((direction, _)) = route.role_for(node.id) else {
                continue;
            };
            match direction {
                Direction::Sender => {
                    data_bps += route.rate_mbps.as_bps();
                    control_bps += IDLE_HEARTBEAT_BPS;
                }
                Direction::Receiver => control_bps += IDLE_STATUS_BPS,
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

fn check_memory_budget(node: NodeId, required_bytes: u64) -> Result<(), DeploymentError> {
    if required_bytes > MAX_MEMORY_BYTES {
        return Err(DeploymentError::MemoryBudgetExceeded {
            node,
            required_bytes,
            available_bytes: MAX_MEMORY_BYTES,
        });
    }
    Ok(())
}

fn calculate_memory_bytes(
    node: NodeId,
    routes: &[RouteDescriptor],
) -> Result<u64, DeploymentError> {
    let total = routes
        .iter()
        .try_fold(IO_WORKSPACE_BYTES, |total, route| {
            add_route_bytes(total, node, route)
        })
        .ok_or(DeploymentError::MemoryCalculationOverflow(node))?;

    check_memory_budget(node, total)?;
    Ok(total)
}

fn add_route_bytes(total: u64, node: NodeId, route: &RouteDescriptor) -> Option<u64> {
    let Some((direction, _)) = route.role_for(node) else {
        return Some(total);
    };
    // All readers on a route share one receive ring. Only the sender tracks repairs.
    let slots = u64::from(route.window.get());
    let ring = slots.checked_mul(SLOT_BYTES)?;
    let bitmap = match direction {
        Direction::Sender => slots.div_ceil(8),
        Direction::Receiver => 0,
    };
    total.checked_add(ring)?.checked_add(bitmap)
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
    /// Each node has an 80 MiB limit for its [transport buffers](Self::memory_bytes).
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

        // Check every node and keep only the local total.
        let memory_bytes = calculate_memory_bytes(local_id, &routes)?;
        for peer in &nodes {
            calculate_memory_bytes(peer.id, &routes)?;
        }

        let routes = routes
            .into_iter()
            .filter_map(|descriptor| {
                let (direction, peer_id) = descriptor.role_for(local_id)?;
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

        Ok(Self {
            local,
            routes,
            memory_bytes,
        })
    }

    /// The node selected at startup, including its shared UDP endpoint.
    pub fn local(&self) -> &NodeDescriptor {
        &self.local
    }

    /// All routes involving the local node, in manifest order.
    pub fn routes(&self) -> &[ResolvedRoute] {
        &self.routes
    }

    /// Bytes required for the local node's rings, repair bitmaps and shared UDP buffers.
    /// Excludes IPC, kernel buffers, allocator overhead and other runtime state.
    pub fn memory_bytes(&self) -> u64 {
        self.memory_bytes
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

    #[test]
    fn given_room_only_for_the_ring_when_adding_a_sender_then_the_bitmap_overflows() {
        let topology = three_nodes();
        let route = &topology.routes()[0];
        let total = u64::MAX - u64::from(route.window.get()) * SLOT_BYTES;

        let result = add_route_bytes(total, id(1), route);

        assert_eq!(result, None);
    }

    #[test]
    fn given_no_routes_when_sizing_memory_then_only_the_shared_workspace_is_charged() {
        let routes = [];

        let total = calculate_memory_bytes(id(1), &routes).unwrap();

        assert_eq!(total, 38_400);
    }

    #[test]
    fn given_exactly_80_mib_when_checking_memory_then_the_node_fits() {
        let total_bytes = 80 * MIB;

        let result = check_memory_budget(id(1), total_bytes);

        assert_eq!(result, Ok(()));
    }

    #[test]
    fn given_one_byte_over_80_mib_when_checking_memory_then_the_node_is_rejected() {
        let limit = 80 * MIB;

        let error = check_memory_budget(id(2), limit + 1).unwrap_err();

        assert_eq!(
            error,
            DeploymentError::MemoryBudgetExceeded {
                node: id(2),
                required_bytes: limit + 1,
                available_bytes: limit,
            }
        );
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
    fn given_two_peers_when_sizing_memory_then_only_the_sender_needs_repair_bitmaps() {
        let topology = three_nodes();

        let sender = calculate_memory_bytes(id(1), topology.routes()).unwrap();
        let receiver = calculate_memory_bytes(id(2), topology.routes()).unwrap();

        assert_eq!(sender, 2_129_920 + 256 + 38_400);
        assert_eq!(receiver, 1_064_960 + 38_400);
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
