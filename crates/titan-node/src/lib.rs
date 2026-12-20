//! Define and validate a shared network configuration for Titan.
//!
//! A **node** manages one UDP endpoint shared by all its routes. A **route**
//! carries messages from one publisher on the source node to every required
//! reader on the destination node. The publisher and readers are called clients.
//!
//! All nodes share the same [`Topology`]. At startup, the application supplies
//! a local [`NodeId`] to [`Deployment::new`] to select its endpoint and resolve
//! its role on each route. This step does not open sockets.
//!
//! A [`Topic`] names what clients publish or subscribe to. In a static topology
//! each topic selects exactly one [route](RouteDescriptor), which specifies who
//! sends and who must receive the messages. Looking up a topic does not add
//! a new reader to the route.
//!
//! # Example
//!
//! Publisher 101 on node 1 sends prices to readers 201 and 202 on node 2.
//! Applications select the route by name (`market.prices`). UDP packets
//! identify that same route by its numeric [`RouteId`] (7).
//!
//! Use a Serde-compatible parser such as `toml` to read the shared manifest.
//! The caller supplies the parser.
//!
//! ```
//! use titan_node::Topology;
//!
//! let manifest = r#"
//! format_version = 1
//!
//! [[node]]
//! id = 1
//! addr = "192.0.2.1:9100"
//! egress_mbps = 500
//!
//! [[node]]
//! id = 2
//! addr = "192.0.2.2:9100"
//! egress_mbps = 500
//!
//! [[route]]
//! id = 7
//! topic = "market.prices"
//! schema = 41
//! revision = 1
//! source = 1
//! destination = 2
//! publisher = 101
//! readers = [201, 202]
//! window = 1024
//! rate_mbps = 400
//! "#;
//!
//! let topology: Topology = toml::from_str(manifest)?;
//! let prices = topology.route("market.prices").unwrap();
//! assert_eq!(prices.id.get(), 7);
//! assert_eq!(prices.readers.len(), 2);
//! # Ok::<(), toml::de::Error>(())
//! ```

mod deployment;
mod pacing;

pub use deployment::{Deployment, DeploymentError, Direction, ResolvedRoute};
use serde::{Deserialize, Serialize, Serializer};
use std::{
    collections::HashSet,
    fmt,
    net::SocketAddrV4,
    num::{NonZeroU16, NonZeroU32},
};

/// Selects one [`NodeDescriptor`] in the shared topology.
/// Routes refer to their source and destination by this ID.
pub type NodeId = NonZeroU32;

/// Identifies the route a packet belongs to on a shared UDP endpoint.
///
/// Route IDs are unique across the topology, even for routes carrying
/// messages in opposite directions.
pub type RouteId = NonZeroU32;

/// Identifies one publisher or reader on one route.
///
/// A client ID can appear only once in the entire topology. An application
/// that publishes on two routes needs a separate ID for each.
pub type ClientId = NonZeroU32;

/// Identifies the application-defined layout of a route's message payloads.
///
/// Peers must agree on this ID and the [`SchemaRevision`]. Titan treats payloads
/// as opaque bytes, so applications must ensure the bytes match that layout.
pub type SchemaId = NonZeroU32;

/// Identifies a version of the payload layout named by [`SchemaId`].
/// A revision change lets peers detect a mismatch even if the schema ID stays the same.
pub type SchemaRevision = NonZeroU32;

/// A node's IPv4 address and UDP port.
///
/// The port must be nonzero so peers know where to send packets. The first
/// octet must be in 1–223, which allows loopback and excludes the zero,
/// multicast and reserved ranges. Construction does not check reachability.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[serde(try_from = "SocketAddrV4")]
pub struct Endpoint(SocketAddrV4);

impl TryFrom<SocketAddrV4> for Endpoint {
    type Error = TopologyError;

    fn try_from(addr: SocketAddrV4) -> Result<Self, Self::Error> {
        let first_octet = addr.ip().octets()[0];
        if addr.port() != 0 && (1..=223).contains(&first_octet) {
            Ok(Self(addr))
        } else {
            Err(TopologyError::InvalidEndpoint(addr))
        }
    }
}

impl Endpoint {
    /// Returns the address and port for use with a UDP socket.
    pub fn get(self) -> SocketAddrV4 {
        self.0
    }
}

impl fmt::Display for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// The name a publisher or reader uses to [look up a route](Topology::route).
///
/// A topic contains 1–63 lowercase ASCII letters, digits, dots, underscores or
/// hyphens. Dots are literal. For example, `market` does not match `market.data`.
/// [`Topology::new`] checks that each name identifies a single route.
#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(try_from = "String")]
pub struct Topic(String);

impl TryFrom<String> for Topic {
    type Error = TopologyError;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        let is_valid_char =
            |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-');

        if (1..=63).contains(&name.len()) && name.bytes().all(is_valid_char) {
            Ok(Self(name))
        } else {
            Err(TopologyError::InvalidTopic(name))
        }
    }
}

impl Topic {
    /// Borrows the exact name used for route lookup.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// A node's egress limit or a route's send rate, in decimal megabits per second.
/// Valid rates range from 1 to 100,000 inclusive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(try_from = "u32")]
pub struct RateMbps(NonZeroU32);

impl TryFrom<u32> for RateMbps {
    type Error = TopologyError;

    fn try_from(rate: u32) -> Result<Self, Self::Error> {
        NonZeroU32::new(rate)
            .filter(|rate| rate.get() <= 100_000)
            .map(Self)
            .ok_or(TopologyError::InvalidRateMbps(rate))
    }
}

impl RateMbps {
    /// Returns the rate in units of one million bits per second.
    pub fn get(self) -> u32 {
        self.0.get()
    }

    /// Convert to bits per second, widening before multiplication.
    fn as_bps(self) -> u64 {
        u64::from(self.get()) * 1_000_000
    }
}

/// Limits how many messages a publisher can have outstanding on one route.
///
/// A message counts against the window from acceptance until the publisher
/// learns that every required reader has finished its callback. A slow reader
/// can fill the window and prevent the publisher from admitting more messages.
///
/// The size must be a nonzero power of two so a ring buffer can map sequence
/// numbers to slots with a [bitmask](Self::mask).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(try_from = "u16")]
pub struct WindowSize(NonZeroU16);

impl TryFrom<u16> for WindowSize {
    type Error = TopologyError;

    fn try_from(size: u16) -> Result<Self, Self::Error> {
        NonZeroU16::new(size)
            .filter(|size| size.is_power_of_two())
            .map(Self)
            .ok_or(TopologyError::InvalidWindowSize(size))
    }
}

impl WindowSize {
    /// Returns the window capacity in messages.
    pub fn get(self) -> u16 {
        self.0.get()
    }

    /// Returns the capacity minus one. For a `u64` sequence number, the ring
    /// slot is `sequence & u64::from(window.mask())`. Sequences one window
    /// apart share a slot, so the slot alone cannot identify a message.
    pub fn mask(self) -> u16 {
        self.get() - 1
    }
}

/// A shared description of the network with checked node and route assignments.
///
/// Build it with [`Topology::new`] or deserialize a manifest. Both paths check
/// the same relationships. Deserialization also requires `format_version = 1`
/// and rejects unknown fields. The version describes the manifest layout and
/// is independent of the wire protocol and [`SchemaRevision`].
///
/// Serialization writes the same manifest format with each route's reader IDs
/// in sorted order, including for topologies built with [`Topology::new`].
///
/// A topology can describe multiple peers and small simulation windows.
/// Deployment limits and resource availability are separate startup concerns.
#[derive(Debug, Deserialize)]
#[serde(try_from = "RawTopology")]
pub struct Topology {
    nodes: Vec<NodeDescriptor>,
    routes: Vec<RouteDescriptor>,
}

const MANIFEST_FORMAT_VERSION: u32 = 1;

/// Mirrors the manifest so Serde can check its version and pass the descriptors
/// through [`Topology::new`] before exposing a topology to the caller.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTopology {
    format_version: u32,
    node: Vec<NodeDescriptor>,
    route: Vec<RouteDescriptor>,
}

impl TryFrom<RawTopology> for Topology {
    type Error = TopologyError;

    fn try_from(raw: RawTopology) -> Result<Self, Self::Error> {
        if raw.format_version != MANIFEST_FORMAT_VERSION {
            return Err(TopologyError::UnsupportedFormatVersion(raw.format_version));
        }
        Self::new(raw.node, raw.route)
    }
}

impl Serialize for Topology {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct ManifestRef<'a> {
            format_version: u32,
            node: &'a [NodeDescriptor],
            route: &'a [RouteDescriptor],
        }

        ManifestRef {
            format_version: MANIFEST_FORMAT_VERSION,
            node: &self.nodes,
            route: &self.routes,
        }
        .serialize(serializer)
    }
}

/// A configuration value or relationship that violates a topology rule.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum TopologyError {
    /// The manifest declares a format version other than 1.
    #[error("unsupported manifest format version {0}")]
    UnsupportedFormatVersion(u32),
    /// Two nodes share an ID, making route references ambiguous.
    #[error("duplicate node ID {0}")]
    DuplicateNodeId(NodeId),
    /// Two nodes claim the same IPv4 address and UDP port.
    #[error("duplicate endpoint {0}")]
    DuplicateEndpoint(Endpoint),
    /// The port is zero or the first IPv4 octet is outside 1–223.
    #[error("expected a concrete IPv4 unicast address and nonzero port, got {0}")]
    InvalidEndpoint(SocketAddrV4),
    /// The supplied name violates the length or character rules for [`Topic`].
    #[error("invalid topic {0:?}, expected 1–63 bytes matching [a-z0-9._-]")]
    InvalidTopic(String),
    /// A node or route rate falls outside the range accepted by [`RateMbps`].
    #[error("rate {0} Mb/s is outside 1–100000")]
    InvalidRateMbps(u32),
    /// The message capacity is zero or is not a power of two.
    #[error("window size {0} must be a nonzero power of two")]
    InvalidWindowSize(u16),
    /// Two routes share the same numeric ID.
    #[error("duplicate route ID {0}")]
    DuplicateRouteId(RouteId),
    /// Two routes share a name, making topic lookup ambiguous.
    #[error("duplicate topic {0:?}")]
    DuplicateTopic(String),
    /// The route has the same source and destination node.
    #[error("route {0} needs distinct source and destination nodes")]
    SameNode(RouteId),
    /// A route references a node missing from the topology.
    #[error("route {route} references unknown node {node}")]
    UnknownNode {
        /// The route containing the reference.
        route: RouteId,
        /// The missing source or destination.
        node: NodeId,
    },
    /// The route has no readers.
    #[error("route {0} needs at least one reader")]
    InvalidReaders(RouteId),
    /// A client ID appears in more than one publisher or reader assignment.
    #[error("client {0} has more than one assignment")]
    DuplicateClient(ClientId),
}

/// One participant in the network, with a UDP endpoint shared by all its routes.
///
/// A node can send on some routes and receive on others.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct NodeDescriptor {
    /// Unique identity used to select this node at startup.
    pub id: NodeId,
    /// UDP endpoint shared by this node's routes and unique in the topology.
    pub addr: Endpoint,
    /// Total outbound bandwidth shared by data and control packets.
    pub egress_mbps: RateMbps,
}

/// A one-way route from one publisher to a fixed group of readers.
///
/// Each reader must process the same messages in order. All readers share the
/// route's [window](WindowSize), so a slow reader can stall the entire route.
/// Sending messages in the reverse direction requires a separate route.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RouteDescriptor {
    /// Numeric identifier carried in packets for this route.
    pub id: RouteId,
    /// Unique name applications use to select this route.
    pub topic: Topic,
    /// Payload layout agreed upon by the publisher and readers.
    pub schema: SchemaId,
    /// Version of that payload layout.
    pub revision: SchemaRevision,
    /// Node hosting the publisher.
    pub source: NodeId,
    /// Node hosting all required readers. Must differ from the source.
    pub destination: NodeId,
    /// Sole client allowed to publish on this route.
    pub publisher: ClientId,
    /// Required readers on the destination. Supply their IDs in any order.
    /// [`Topology::new`] sorts them and rejects duplicates.
    pub readers: Vec<ClientId>,
    /// Maximum number of messages awaiting confirmation.
    pub window: WindowSize,
    /// Bandwidth shared by new messages and retransmissions on this route.
    /// Counts against the source node's [egress limit](NodeDescriptor::egress_mbps).
    pub rate_mbps: RateMbps,
}

impl Topology {
    /// Preserves node and route order and sorts each route's reader IDs so
    /// peers encode the same reader group identically during the handshake.
    /// Reader count limits and bandwidth budgets are separate deployment checks.
    ///
    /// # Errors
    ///
    /// Returns the first [`TopologyError`] encountered if any of these rules fail.
    ///
    /// - Each node has a unique ID and a unique [endpoint](NodeDescriptor::addr).
    /// - Each route has a unique topic and a unique ID and connects two distinct
    ///   nodes present in the topology.
    /// - Each route has at least one reader. Each client ID appears only once
    ///   across all publishers and readers.
    pub fn new(
        nodes: Vec<NodeDescriptor>,
        mut routes: Vec<RouteDescriptor>,
    ) -> Result<Self, TopologyError> {
        let mut endpoints = HashSet::new();
        let mut node_ids = HashSet::new();
        for node in &nodes {
            if !node_ids.insert(node.id) {
                return Err(TopologyError::DuplicateNodeId(node.id));
            }
            if !endpoints.insert(node.addr) {
                return Err(TopologyError::DuplicateEndpoint(node.addr));
            }
        }

        let mut route_ids = HashSet::new();
        let mut topics = HashSet::new();
        let mut clients = HashSet::new();
        for route in &mut routes {
            if !route_ids.insert(route.id) {
                return Err(TopologyError::DuplicateRouteId(route.id));
            }
            if !topics.insert(route.topic.as_str()) {
                return Err(TopologyError::DuplicateTopic(
                    route.topic.as_str().to_owned(),
                ));
            }
            if route.source == route.destination {
                return Err(TopologyError::SameNode(route.id));
            }
            for node in [route.destination, route.source] {
                if !node_ids.contains(&node) {
                    return Err(TopologyError::UnknownNode {
                        route: route.id,
                        node,
                    });
                }
            }

            if route.readers.is_empty() {
                return Err(TopologyError::InvalidReaders(route.id));
            }
            route.readers.sort_unstable();
            for client in std::iter::once(route.publisher).chain(route.readers.iter().copied()) {
                if !clients.insert(client) {
                    return Err(TopologyError::DuplicateClient(client));
                }
            }
        }
        Ok(Self { nodes, routes })
    }

    /// Borrows all configured nodes in input order.
    pub fn nodes(&self) -> &[NodeDescriptor] {
        &self.nodes
    }

    /// Borrows all routes in input order, including both directions.
    pub fn routes(&self) -> &[RouteDescriptor] {
        &self.routes
    }

    /// Finds a route by its exact, case-sensitive topic name.
    /// Returns `None` if no configured topic matches.
    pub fn route(&self, topic: &str) -> Option<&RouteDescriptor> {
        self.routes
            .iter()
            .find(|route| route.topic.as_str() == topic)
    }
}
