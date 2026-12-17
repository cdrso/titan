use std::net::SocketAddrV4;
use titan_node::{Endpoint, RateMbps, Topic, TopologyError, WindowSize};

#[test]
fn given_loopback_or_boundary_addresses_when_creating_an_endpoint_then_the_address_is_preserved() {
    for (first, port) in [(1, 1), (127, 9100), (223, 65535)] {
        let addr = SocketAddrV4::new([first, 0, 0, 1].into(), port);

        let endpoint = Endpoint::try_from(addr).unwrap();

        assert_eq!(endpoint.get(), addr);
    }
}

#[test]
fn given_an_excluded_range_or_zero_port_when_creating_an_endpoint_then_it_is_rejected() {
    for (first, port) in [(0, 9100), (224, 9100), (240, 9100), (127, 0)] {
        let addr = SocketAddrV4::new([first, 0, 0, 1].into(), port);

        let error = Endpoint::try_from(addr).unwrap_err();

        assert_eq!(error, TopologyError::InvalidEndpoint(addr));
    }
}

#[test]
fn given_valid_ascii_when_creating_a_topic_then_the_name_is_preserved() {
    let names = ["x", "market.prices_2-a", &"a".repeat(63)];

    for name in names {
        let topic = Topic::try_from(name.to_owned()).unwrap();

        assert_eq!(topic.as_str(), name);
    }
}

#[test]
fn given_invalid_characters_or_length_when_creating_a_topic_then_it_is_rejected() {
    let names = ["", "Market", "a b", "a/b", "é", &"a".repeat(64)];

    for name in names {
        let error = Topic::try_from(name.to_owned()).unwrap_err();

        assert_eq!(error, TopologyError::InvalidTopic(name.to_owned()));
    }
}

#[test]
fn given_a_rate_at_either_limit_when_converting_then_it_is_accepted() {
    let rates = [1, 100_000];

    for rate in rates {
        let mbps = RateMbps::try_from(rate).unwrap();

        assert_eq!(mbps.get(), rate);
    }
}

#[test]
fn given_an_out_of_range_rate_when_converting_then_it_is_rejected() {
    let rates = [0, 100_001, u32::MAX];

    for rate in rates {
        let error = RateMbps::try_from(rate).unwrap_err();

        assert_eq!(error, TopologyError::InvalidRateMbps(rate));
    }
}

#[test]
fn given_an_invalid_ring_size_when_creating_a_window_then_it_is_rejected() {
    let sizes = [0, 3, 63, 96, 4095];

    for size in sizes {
        let error = WindowSize::try_from(size).unwrap_err();

        assert_eq!(error, TopologyError::InvalidWindowSize(size));
    }
}

#[test]
fn given_a_power_of_two_window_when_masking_a_sequence_then_the_slot_wraps() {
    for size in [4, 8, 64, 1024, 4096] {
        let window = WindowSize::try_from(size).unwrap();

        let slot = (size + 1) & window.mask();

        assert_eq!(window.get(), size);
        assert_eq!(slot, 1);
    }
}
