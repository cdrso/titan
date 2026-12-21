//! Raw UDP benchmark control. Each connected socket carries one route, so the
//! datagram contains only the application payload.

use crate::runner::OfferFailure;
use crate::{PayloadMode, ScheduledEvent};
use std::io::{self, ErrorKind};
use std::net::UdpSocket;
use titan_node::RouteId;
use titan_protocol::MAX_PAYLOAD_BYTES;

fn nonblocking_peer(socket: UdpSocket) -> io::Result<UdpSocket> {
    socket.peer_addr()?;
    socket.set_nonblocking(true)?;
    Ok(socket)
}

/// Sends one datagram per event using a reusable payload buffer.
pub struct UdpSender {
    socket: UdpSocket,
    route: RouteId,
    mode: PayloadMode,
    buffer: [u8; MAX_PAYLOAD_BYTES],
}

impl UdpSender {
    /// Take a connected socket and put it in nonblocking mode.
    pub fn new(socket: UdpSocket, route: RouteId, mode: PayloadMode) -> io::Result<Self> {
        Ok(Self {
            socket: nonblocking_peer(socket)?,
            route,
            mode,
            buffer: [0; MAX_PAYLOAD_BYTES],
        })
    }

    /// Return the prefix accepted by the kernel. Retry the remaining events
    /// after a short count. Acceptance says nothing about delivery.
    pub fn offer(&mut self, events: &[ScheduledEvent]) -> Result<usize, OfferFailure<io::Error>> {
        accepted_prefix(events.iter().map(|&event| self.send(event)))
    }

    fn send(&mut self, event: ScheduledEvent) -> io::Result<()> {
        if event.message.route_id != self.route {
            return Err(io::Error::new(ErrorKind::InvalidInput, "wrong UDP route"));
        }
        let payload = self
            .mode
            .write_payload(event, &mut self.buffer)
            .expect("the buffer holds every valid payload length");
        if self.socket.send(payload)? != payload.len() {
            return Err(io::Error::new(
                ErrorKind::WriteZero,
                "short UDP datagram send",
            ));
        }
        Ok(())
    }
}

// Sends are lazy. Stop at the first blocked event so a retry cannot duplicate
// a later datagram from the same offer.
fn accepted_prefix(
    sends: impl Iterator<Item = io::Result<()>>,
) -> Result<usize, OfferFailure<io::Error>> {
    let mut accepted = 0;
    for result in sends {
        match result {
            Ok(()) => accepted += 1,
            Err(error) if error.kind() == ErrorKind::WouldBlock => break,
            Err(error) => return Err(OfferFailure { accepted, error }),
        }
    }
    Ok(accepted)
}

/// Receives one datagram at a time into a reusable buffer.
pub struct UdpReceiver {
    socket: UdpSocket,
    // Detect truncation even when the expected payload is the maximum size.
    buffer: [u8; MAX_PAYLOAD_BYTES + 1],
}

impl UdpReceiver {
    /// Take a connected socket and put it in nonblocking mode.
    pub fn new(socket: UdpSocket) -> io::Result<Self> {
        Ok(Self {
            socket: nonblocking_peer(socket)?,
            buffer: [0; MAX_PAYLOAD_BYTES + 1],
        })
    }

    /// Borrow the next datagram, or return `None` if the socket would block.
    /// An empty datagram still reaches the verifier as `Some(&[])`.
    pub fn recv(&mut self) -> io::Result<Option<&[u8]>> {
        match self.socket.recv(&mut self.buffer) {
            Ok(len) if len > MAX_PAYLOAD_BYTES => Err(io::Error::new(
                ErrorKind::InvalidData,
                "oversized UDP datagram",
            )),
            Ok(len) => Ok(Some(&self.buffer[..len])),
            Err(error) if error.kind() == ErrorKind::WouldBlock => Ok(None),
            Err(error) => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_a_blocked_send_when_counting_acceptances_then_later_sends_are_untouched() {
        let mut sends = [Ok(()), Err(ErrorKind::WouldBlock.into()), Ok(())].into_iter();

        let accepted = accepted_prefix(&mut sends).unwrap();

        assert_eq!(accepted, 1);
        assert_eq!(sends.len(), 1);
    }
}
