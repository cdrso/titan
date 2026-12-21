mod common;

use common::{id, message, schedule, topology};
use std::io::{self, ErrorKind};
use std::net::{Ipv4Addr, UdpSocket};
use std::time::{Duration, Instant};
use titan_lab::RunRequirement::ObservedDelivery;
use titan_lab::udp::{UdpReceiver, UdpSender};
use titan_lab::{PayloadMode, RunSpec};
use titan_protocol::MAX_PAYLOAD_BYTES;

fn loopback_pair() -> io::Result<(UdpSocket, UdpReceiver)> {
    let sender = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))?;
    let receiver = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))?;
    sender.connect(receiver.local_addr()?)?;
    receiver.connect(sender.local_addr()?)?;
    Ok((sender, UdpReceiver::new(receiver)?))
}

fn receive(receiver: &mut UdpReceiver) -> io::Result<Vec<u8>> {
    let deadline = Instant::now() + Duration::from_secs(1);
    loop {
        if let Some(payload) = receiver.recv()? {
            return Ok(payload.to_vec());
        }
        if Instant::now() >= deadline {
            return Err(ErrorKind::TimedOut.into());
        }
        std::thread::yield_now();
    }
}

#[test]
fn given_seeded_events_when_sent_over_udp_then_each_datagram_verifies() -> io::Result<()> {
    let topology = topology();
    let pattern = [message(8, MAX_PAYLOAD_BYTES), message(8, 33), message(8, 8)];
    let mode = PayloadMode::Seeded { seed: 42 };
    let workload = schedule(&pattern, pattern.len() as u32);
    let spec = RunSpec::new(&topology, workload, mode, ObservedDelivery).unwrap();
    let mut reader = spec.verifier(id(203)).unwrap();
    let events: Vec<_> = spec.workload().into_iter().collect();
    let (socket, mut receiver) = loopback_pair()?;
    let mut sender = UdpSender::new(socket, id(8), mode)?;

    let accepted = sender.offer(&events).unwrap();

    assert_eq!(accepted, events.len());
    for _ in 0..accepted {
        reader.verify(id(8), &receive(&mut receiver)?).unwrap();
    }
    assert_eq!(reader.finish().outcome(), Ok(()));
    Ok(())
}

#[test]
fn given_a_wrong_route_when_offering_then_only_the_valid_prefix_is_sent() -> io::Result<()> {
    let pattern = [message(8, 8), message(7, 8), message(8, 8)];
    let events: Vec<_> = schedule(&pattern, 3).workload().into_iter().collect();
    let (socket, mut receiver) = loopback_pair()?;
    let mut sender = UdpSender::new(socket, id(8), PayloadMode::IdOnly)?;

    let failure = sender.offer(&events).unwrap_err();

    assert_eq!(failure.accepted, 1);
    assert_eq!(failure.error.kind(), ErrorKind::InvalidInput);
    assert_eq!(receive(&mut receiver)?, events[0].id.to_le_bytes());
    assert_eq!(receiver.recv()?, None);
    Ok(())
}

#[test]
fn given_an_idle_socket_when_an_empty_datagram_arrives_then_it_is_visible() -> io::Result<()> {
    let (socket, mut receiver) = loopback_pair()?;
    assert_eq!(receiver.recv()?, None);

    socket.send(&[])?;

    assert!(receive(&mut receiver)?.is_empty());
    Ok(())
}

#[test]
fn given_an_oversized_datagram_when_receiving_then_truncation_is_detected() -> io::Result<()> {
    let (socket, mut receiver) = loopback_pair()?;

    socket.send(&[0; MAX_PAYLOAD_BYTES + 2])?;

    assert_eq!(
        receive(&mut receiver).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    Ok(())
}
