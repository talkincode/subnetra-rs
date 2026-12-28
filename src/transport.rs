//! Socket setup and keepalive timing shared by userspace applications.

use crate::wire::{IngressKind, WireLink, MAX_WIRE};
use socket2::SockRef;
use std::io;
use std::net::{SocketAddr, UdpSocket};
use std::time::Duration;

/// Try each positive buffer size in order, independently for each direction.
/// Returns kernel-reported receive and send sizes, which may differ from the request.
pub fn tune_udp_limit(udp: &UdpSocket, candidates: [i32; 4]) -> (Option<usize>, Option<usize>) {
    let socket = SockRef::from(udp);
    let tune = |set: fn(&socket2::Socket, usize) -> std::io::Result<()>| {
        for size in candidates.into_iter().filter(|size| *size > 0) {
            if set(&socket, size as usize).is_ok() {
                break;
            }
        }
    };
    tune(socket2::Socket::set_recv_buffer_size);
    tune(socket2::Socket::set_send_buffer_size);
    (
        socket.recv_buffer_size().ok().filter(|n| *n > 0),
        socket.send_buffer_size().ok().filter(|n| *n > 0),
    )
}

/// Compute next keepalive interval. When `obfuscate` is true, de-periodize into
/// `[keepalive / 2, keepalive]` per Subnetra `docs/PROTOCOL.md` §3.4.
pub fn next_keepalive_interval(base_secs: u64, obfuscate: bool) -> Duration {
    let base_ms = base_secs.max(2).saturating_mul(1000);
    if !obfuscate {
        return Duration::from_millis(base_ms);
    }
    let half = base_ms / 2;
    let mut rnd = [0u8; 8];
    let _ = getrandom::getrandom(&mut rnd);
    let r = u64::from_le_bytes(rnd) % (half.max(1));
    Duration::from_millis(half + r)
}

/// A single link paired with an application-provided UDP socket and Hub.
/// The caller controls nonblocking mode, polling, retries and keepalive scheduling.
pub struct SpokeSocket {
    socket: UdpSocket,
    hub: SocketAddr,
    link: WireLink,
    incoming: [u8; MAX_WIRE + 1],
    outgoing: Vec<u8>,
}

impl SpokeSocket {
    pub fn new(socket: UdpSocket, hub: SocketAddr, link: WireLink) -> Self {
        Self {
            socket,
            hub,
            link,
            incoming: [0; MAX_WIRE + 1],
            outgoing: Vec::with_capacity(MAX_WIRE),
        }
    }

    pub fn socket(&self) -> &UdpSocket {
        &self.socket
    }

    /// Replace the network binding without restarting the link.
    pub fn replace_socket(&mut self, socket: UdpSocket) -> UdpSocket {
        std::mem::replace(&mut self.socket, socket)
    }

    /// Read one datagram. Invalid packets return None. A nonblocking socket
    /// returns WouldBlock when the caller should poll again later.
    pub fn receive(&mut self, packet: &mut Vec<u8>) -> io::Result<Option<IngressKind>> {
        packet.clear();
        let (size, _) = self.socket.recv_from(&mut self.incoming)?;
        if size > MAX_WIRE {
            return Ok(None);
        }
        Ok(self
            .link
            .decode_ingress_into(&self.incoming[..size], packet))
    }

    /// Send one IP packet. Returns the wire length, including framing.
    pub fn send(&mut self, packet: &[u8]) -> io::Result<usize> {
        self.link
            .encode_data_into(packet, &mut self.outgoing)
            .map_err(io::Error::other)?;
        self.socket.send_to(&self.outgoing, self.hub)
    }

    pub fn keepalive(&mut self) -> io::Result<usize> {
        let frame = self.link.encode_keepalive().map_err(io::Error::other)?;
        self.socket.send_to(&frame, self.hub)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keepalive_interval_respects_floor_and_range() {
        assert_eq!(next_keepalive_interval(0, false), Duration::from_secs(2));
        assert_eq!(next_keepalive_interval(15, false), Duration::from_secs(15));
        for _ in 0..32 {
            let interval = next_keepalive_interval(20, true);
            assert!((Duration::from_secs(10)..=Duration::from_secs(20)).contains(&interval));
        }
    }
}
