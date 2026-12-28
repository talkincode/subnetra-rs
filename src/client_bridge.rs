//! Loopback TCP bridge to a fixed overlay endpoint via a Wire v1 Hub.
use crate::netstack::TunnelDevice;
use crate::transport::{tune_udp_limit, SpokeSocket};
use crate::wire::{current_boot_epoch, IngressKind, Key, WireLink};
use smoltcp::iface::{Config as IfaceConfig, Interface, PollResult, SocketHandle, SocketSet};
use smoltcp::socket::tcp::{
    CongestionControl, Socket as TcpSocket, SocketBuffer as TcpSocketBuffer, State as TcpState,
};
use smoltcp::time::{Duration as SmolDuration, Instant as SmolInstant};
use smoltcp::wire::{HardwareAddress, IpAddress, IpCidr, Ipv4Address};
use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const BRIDGE_MAX_CONNS: usize = 8;
const BRIDGE_TCP_BUF: usize = 256 * 1024;
const BRIDGE_TX_QUEUE_CAP: usize = 64;

#[derive(Clone)]
pub struct ClientBridgeConfig {
    pub hub_addr: SocketAddr,
    pub hub_id: u16,
    pub client_id: u16,
    pub client_ip: Ipv4Addr,
    pub client_prefix: u8,
    pub client_psk: Key,
    pub remote_target: SocketAddr,
    pub mtu: usize,
    pub obfuscate: bool,
    pub keepalive_secs: u64,
    pub debug: bool,
}

pub struct UserspaceHubBridge {
    local_addr: SocketAddr,
    shutdown: Arc<AtomicBool>,
    worker: Option<JoinHandle<()>>,
}

impl UserspaceHubBridge {
    /// Start the background userspace Wire v1 bridge and return a handle whose
    /// `local_addr()` accepts connections from local processes.
    pub fn start(cfg: ClientBridgeConfig) -> Result<Self, String> {
        if cfg.client_prefix > 32 || !(68..=crate::wire::MAX_PLAINTEXT).contains(&cfg.mtu) {
            return Err("invalid IPv4 prefix or MTU".into());
        }
        if cfg.client_id == 0 || cfg.hub_id == 0 {
            return Err("client_id and hub_id must be non-zero".to_string());
        }
        if cfg.client_id == cfg.hub_id {
            return Err(format!(
                "client_id {} must differ from hub_id {}",
                cfg.client_id, cfg.hub_id
            ));
        }
        let remote_ip = match cfg.remote_target {
            SocketAddr::V4(v4) => *v4.ip(),
            SocketAddr::V6(_) => {
                return Err("userspace hub bridge only supports IPv4 overlay targets".to_string());
            }
        };
        let remote_port = cfg.remote_target.port();
        if remote_port == 0 {
            return Err("remote target port must be non-zero".to_string());
        }

        let boot_epoch = current_boot_epoch()?;
        let link = WireLink::new(
            &cfg.client_psk,
            cfg.client_id,
            cfg.hub_id,
            cfg.obfuscate,
            boot_epoch,
        )?;

        let listener = TcpListener::bind("127.0.0.1:0")
            .map_err(|e| format!("failed to bind local bridge listener: {e}"))?;
        let local_addr = listener
            .local_addr()
            .map_err(|e| format!("failed to query local bridge addr: {e}"))?;
        listener
            .set_nonblocking(true)
            .map_err(|e| format!("failed to set bridge listener nonblocking: {e}"))?;

        let bind_udp = if cfg.hub_addr.is_ipv6() {
            "[::]:0"
        } else {
            "0.0.0.0:0"
        };
        let udp = UdpSocket::bind(bind_udp)
            .map_err(|e| format!("failed to bind client bridge UDP socket: {e}"))?;
        let _ = tune_udp_limit(&udp, [4194304, 2097152, 1048576, 524288]);
        udp.set_nonblocking(true)
            .map_err(|e| format!("failed to set client bridge UDP nonblocking: {e}"))?;

        // Prime hub NAT/endpoint learning immediately so reverse packets can return.
        let mut transport = SpokeSocket::new(udp, cfg.hub_addr, link);
        let _ = transport.keepalive();

        let shutdown = Arc::new(AtomicBool::new(false));
        let stop = Arc::clone(&shutdown);

        let worker = thread::Builder::new()
            .name("subnetra-client-bridge".into())
            .spawn(move || {
                run_bridge_loop(cfg, remote_ip, remote_port, listener, transport, stop);
            })
            .map_err(|e| format!("failed to spawn client bridge thread: {e}"))?;

        Ok(Self {
            local_addr,
            shutdown,
            worker: Some(worker),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }
}

impl Drop for UserspaceHubBridge {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        if let Some(handle) = self.worker.take() {
            let _ = handle.join();
        }
    }
}

struct ConnSlot {
    handle: SocketHandle,
    local: Option<TcpStream>,
    to_remote: VecDeque<u8>,
    to_local: VecDeque<u8>,
    local_eof: bool,
    remote_eof: bool,
}

fn now_smol(start: Instant) -> SmolInstant {
    SmolInstant::from_micros(start.elapsed().as_micros() as i64)
}

fn run_bridge_loop(
    cfg: ClientBridgeConfig,
    remote_ip: Ipv4Addr,
    remote_port: u16,
    listener: TcpListener,
    mut transport: SpokeSocket,
    shutdown: Arc<AtomicBool>,
) {
    let start = Instant::now();
    let mut device = TunnelDevice::new(cfg.mtu, BRIDGE_TX_QUEUE_CAP, BRIDGE_TX_QUEUE_CAP);
    let mut iface = Interface::new(
        IfaceConfig::new(HardwareAddress::Ip),
        &mut device,
        now_smol(start),
    );
    iface.update_ip_addrs(|addrs| {
        let _ = addrs.push(IpCidr::new(
            IpAddress::Ipv4(cfg.client_ip),
            cfg.client_prefix,
        ));
    });
    // Route any overlay subnet through the Wire v1 point-to-point IP device.
    let _ = iface
        .routes_mut()
        .add_default_ipv4_route(Ipv4Address::new(0, 0, 0, 1));

    let mut sockets = SocketSet::new(vec![]);
    let mut slots: Vec<ConnSlot> = Vec::with_capacity(BRIDGE_MAX_CONNS);
    for _ in 0..BRIDGE_MAX_CONNS {
        let mut sock = TcpSocket::new(
            TcpSocketBuffer::new(vec![0u8; BRIDGE_TCP_BUF]),
            TcpSocketBuffer::new(vec![0u8; BRIDGE_TCP_BUF]),
        );
        sock.set_congestion_control(CongestionControl::Reno);
        sock.set_nagle_enabled(false);
        sock.set_keep_alive(Some(SmolDuration::from_secs(15)));
        sock.set_timeout(Some(SmolDuration::from_secs(60)));
        let handle = sockets.add(sock);
        slots.push(ConnSlot {
            handle,
            local: None,
            to_remote: VecDeque::new(),
            to_local: VecDeque::new(),
            local_eof: false,
            remote_eof: false,
        });
    }

    // The remote TCP stack can retain connections after a short-lived bridge
    // has exited. Vary the initial overlay port with the OS-assigned listener
    // port so consecutive invocations do not always reuse the same tuple.
    let mut next_ephemeral_port = 40000 + listener.local_addr().map_or(0, |a| a.port() % 20001);
    let mut io_buf = [0u8; 32 * 1024];
    let mut last_tx = Instant::now();
    let ka_interval = Duration::from_secs(cfg.keepalive_secs.max(2));

    if cfg.debug {
        eprintln!(
            "[DEBUG] userspace client bridge active: {} -> hub {} -> {}:{} (client_id={}, client_ip={}/{})",
            listener.local_addr().map(|a| a.to_string()).unwrap_or_default(),
            cfg.hub_addr,
            remote_ip,
            remote_port,
            cfg.client_id,
            cfg.client_ip,
            cfg.client_prefix
        );
    }

    while !shutdown.load(Ordering::Relaxed) {
        let mut did_work = false;

        // 1. Drain incoming UDP datagrams from Hub
        for _ in 0..64 {
            let mut packet = device.take_rx_buf();
            match transport.receive(&mut packet) {
                Ok(Some(IngressKind::Data)) => {
                    device.push_rx(packet);
                    did_work = true;
                }
                Ok(_) => device.return_rx_buf(packet),
                Err(_) => {
                    device.return_rx_buf(packet);
                    break;
                }
            }
        }

        // 2. Accept new local TCP connections
        loop {
            match listener.accept() {
                Ok((stream, _peer)) => {
                    let _ = stream.set_nodelay(true);
                    let _ = stream.set_nonblocking(true);
                    let free_idx = slots.iter().position(|s| {
                        s.local.is_none()
                            && sockets.get::<TcpSocket>(s.handle).state() == TcpState::Closed
                    });
                    if let Some(idx) = free_idx {
                        let local_port = next_ephemeral_port;
                        next_ephemeral_port = if next_ephemeral_port >= 60000 {
                            40000
                        } else {
                            next_ephemeral_port + 1
                        };
                        let sock = sockets.get_mut::<TcpSocket>(slots[idx].handle);
                        sock.set_congestion_control(CongestionControl::Reno);
                        sock.set_nagle_enabled(false);
                        let remote_ep = (IpAddress::Ipv4(remote_ip), remote_port);
                        if sock.connect(iface.context(), remote_ep, local_port).is_ok() {
                            slots[idx].local = Some(stream);
                            slots[idx].to_remote.clear();
                            slots[idx].to_local.clear();
                            slots[idx].local_eof = false;
                            slots[idx].remote_eof = false;
                            did_work = true;
                        }
                    } else if cfg.debug {
                        eprintln!(
                            "[WARN] client bridge: all {BRIDGE_MAX_CONNS} connection slots busy"
                        );
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(_) => break,
            }
        }

        // 3. Poll smoltcp
        if iface.poll(now_smol(start), &mut device, &mut sockets) == PollResult::SocketStateChanged
        {
            did_work = true;
        }

        // 4. Pump bidirectional streams between local TcpStream and smoltcp TcpSocket
        let mut active_count = 0usize;
        for slot in &mut slots {
            if slot.local.is_none() {
                continue;
            }
            active_count += 1;
            let sock = sockets.get_mut::<TcpSocket>(slot.handle);
            let mut drop_slot = false;

            // 4a. Flush pending to_remote -> smoltcp
            if sock.can_send() && !slot.to_remote.is_empty() {
                let (s1, _) = slot.to_remote.as_slices();
                if let Ok(sent) = sock.send_slice(s1) {
                    if sent > 0 {
                        slot.to_remote.drain(..sent);
                        did_work = true;
                    }
                }
            }

            // 4b. Read from local TcpStream -> smoltcp
            if sock.may_send() && !slot.local_eof && slot.to_remote.is_empty() {
                if let Some(ref mut local) = slot.local {
                    match local.read(&mut io_buf) {
                        Ok(0) => {
                            slot.local_eof = true;
                            sock.close();
                            did_work = true;
                        }
                        Ok(n) => {
                            did_work = true;
                            let written = if sock.can_send() {
                                sock.send_slice(&io_buf[..n]).unwrap_or(0)
                            } else {
                                0
                            };
                            if written < n {
                                slot.to_remote.extend(&io_buf[written..n]);
                            }
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                        Err(_) => {
                            sock.abort();
                            drop_slot = true;
                        }
                    }
                }
            }

            // 4c. Flush pending to_local -> local TcpStream
            if !slot.to_local.is_empty() {
                if let Some(ref mut local) = slot.local {
                    let (s1, _) = slot.to_local.as_slices();
                    match local.write(s1) {
                        Ok(0) => {
                            sock.abort();
                            drop_slot = true;
                        }
                        Ok(n) => {
                            slot.to_local.drain(..n);
                            did_work = true;
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                        Err(_) => {
                            sock.abort();
                            drop_slot = true;
                        }
                    }
                }
            }

            // 4d. Read from smoltcp -> local TcpStream
            if !drop_slot && slot.to_local.is_empty() && sock.can_recv() {
                if let Ok(n) = sock.recv_slice(&mut io_buf) {
                    if n > 0 {
                        did_work = true;
                        if let Some(ref mut local) = slot.local {
                            match local.write(&io_buf[..n]) {
                                Ok(w) if w < n => {
                                    slot.to_local.extend(&io_buf[w..n]);
                                }
                                Ok(_) => {}
                                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                                    slot.to_local.extend(&io_buf[..n]);
                                }
                                Err(_) => {
                                    sock.abort();
                                    drop_slot = true;
                                }
                            }
                        }
                    }
                }
            }

            // 4e. Propagate remote EOF to local TcpStream once buffered bytes drain
            if !drop_slot
                && !slot.remote_eof
                && slot.to_local.is_empty()
                && !sock.may_recv()
                && !matches!(sock.state(), TcpState::SynSent | TcpState::SynReceived)
            {
                slot.remote_eof = true;
                if let Some(ref local) = slot.local {
                    let _ = local.shutdown(Shutdown::Write);
                }
                did_work = true;
            }

            // 4f. Clean up closed socket
            if drop_slot
                || ((!sock.is_active() || sock.state() == TcpState::Closed)
                    && slot.to_local.is_empty())
            {
                slot.local = None;
                slot.to_remote.clear();
                slot.to_local.clear();
                slot.local_eof = false;
                slot.remote_eof = false;
                if sock.is_active() {
                    sock.abort();
                }
                did_work = true;
            }
        }

        // 5. Second smoltcp poll to flush generated segments
        if iface.poll(now_smol(start), &mut device, &mut sockets) == PollResult::SocketStateChanged
        {
            did_work = true;
        }

        // 6. Encrypt & send outgoing Wire v1 UDP datagrams to Hub
        while let Some(ip_pkt) = device.outgoing().pop_front() {
            did_work = true;
            if transport.send(&ip_pkt).is_ok() {
                last_tx = Instant::now();
            }
            device.return_tx_buf(ip_pkt);
        }

        // 7. NAT keepalive
        if last_tx.elapsed() >= ka_interval {
            let _ = transport.keepalive();
            last_tx = Instant::now();
        }

        if !did_work {
            let sleep_dur = if active_count > 0 {
                Duration::from_micros(500)
            } else {
                Duration::from_millis(2)
            };
            thread::sleep(sleep_dur);
        }
    }

    // Drop ends all local streams. Flush the final TCP control packets while
    // the link is still available so short-lived clients release peer slots.
    for slot in slots {
        let sock = sockets.get_mut::<TcpSocket>(slot.handle);
        if sock.is_active() {
            sock.abort();
        }
    }
    iface.poll(now_smol(start), &mut device, &mut sockets);
    for packet in device.outgoing().drain(..) {
        let _ = transport.send(&packet);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_config_is_rejected_before_starting_worker() {
        let mut cfg = ClientBridgeConfig {
            hub_addr: "127.0.0.1:1".parse().unwrap(),
            hub_id: 1,
            client_id: 1,
            client_ip: Ipv4Addr::new(10, 0, 0, 2),
            client_prefix: 24,
            client_psk: [5; 32],
            remote_target: "10.0.0.3:8000".parse().unwrap(),
            mtu: 1380,
            obfuscate: true,
            keepalive_secs: 15,
            debug: false,
        };
        assert!(UserspaceHubBridge::start(cfg.clone()).is_err());
        cfg.client_id = 2;
        cfg.client_prefix = 33;
        assert!(UserspaceHubBridge::start(cfg.clone()).is_err());
        cfg.client_prefix = 24;
        cfg.remote_target = "[::1]:8000".parse().unwrap();
        assert!(UserspaceHubBridge::start(cfg).is_err());
    }
}
