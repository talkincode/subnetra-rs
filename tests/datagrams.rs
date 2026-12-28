//! A complete IPv4/UDP round trip using the public SDK surface.
#![cfg(all(feature = "udp", feature = "transport"))]

use std::net::{Ipv4Addr, SocketAddr, UdpSocket};
use std::time::Duration;
use subnetra_rs::netstack::{
    smoltcp::{
        iface::{Config, Interface, SocketHandle, SocketSet},
        socket::udp,
        time::Instant,
        wire::{HardwareAddress, IpCidr},
    },
    TunnelDevice,
};
use subnetra_rs::transport::SpokeSocket;
use subnetra_rs::wire::{current_boot_epoch, IngressKind, Key, WireLink};

fn socket() -> UdpSocket {
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    socket
}

struct Peer {
    ip: Ipv4Addr,
    device: TunnelDevice,
    iface: Interface,
    sockets: SocketSet<'static>,
    handle: SocketHandle,
    transport: SpokeSocket,
}

impl Peer {
    fn new(id: u16, remote: u16, key: Key, socket: UdpSocket, addr: SocketAddr) -> Self {
        let ip = Ipv4Addr::new(10, 79, 33, id as u8);
        let mut device = TunnelDevice::new(1380, 4, 4);
        let mut iface =
            Interface::new(Config::new(HardwareAddress::Ip), &mut device, Instant::ZERO);
        iface.update_ip_addrs(|addrs| addrs.push(IpCidr::new(ip.into(), 24)).unwrap());
        let buffer = || udp::PacketBuffer::new(vec![udp::PacketMetadata::EMPTY; 2], vec![0; 2048]);
        let mut inner = udp::Socket::new(buffer(), buffer());
        inner.bind(9000).unwrap();
        let mut sockets = SocketSet::new(vec![]);
        let handle = sockets.add(inner);
        let link = WireLink::new(&key, id, remote, true, current_boot_epoch().unwrap()).unwrap();
        let transport = SpokeSocket::new(socket, addr, link);
        Self {
            ip,
            device,
            iface,
            sockets,
            handle,
            transport,
        }
    }

    fn poll(&mut self) {
        self.iface
            .poll(Instant::ZERO, &mut self.device, &mut self.sockets);
    }

    fn send_to(&mut self, other: &mut Peer, data: &[u8]) {
        self.sockets
            .get_mut::<udp::Socket>(self.handle)
            .send_slice(data, (other.ip, 9000))
            .unwrap();
        self.poll();
        let packet = self.device.outgoing().pop_front().unwrap();
        self.transport.send(&packet).unwrap();
        self.device.return_tx_buf(packet);

        let mut rx = other.device.take_rx_buf();
        assert_eq!(
            other.transport.receive(&mut rx).unwrap(),
            Some(IngressKind::Data)
        );
        other.device.push_rx(rx);
        other.poll();
        let (received, meta) = other
            .sockets
            .get_mut::<udp::Socket>(other.handle)
            .recv()
            .unwrap();
        assert_eq!(received, data);
        assert_eq!(meta.endpoint.addr, self.ip.into());
        assert_eq!(meta.endpoint.port, 9000);
    }
}

#[test]
fn inner_udp_roundtrip_over_loopback() {
    let (a, b) = (socket(), socket());
    let (aa, bb) = (a.local_addr().unwrap(), b.local_addr().unwrap());
    let mut left = Peer::new(2, 1, [7; 32], a, bb);
    let mut right = Peer::new(1, 2, [7; 32], b, aa);
    let mut buf = vec![1; 64];
    left.transport.keepalive().unwrap();
    assert_eq!(
        right.transport.receive(&mut buf).unwrap(),
        Some(IngressKind::Keepalive)
    );
    assert!(buf.is_empty());
    left.send_to(&mut right, b"ping");
    right.send_to(&mut left, &[4; 1200]);
}

/// Run only inside an isolated Linux test network with a disposable TUN.
#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires SUBNETRAD_BIN, Linux TUN and NET_ADMIN in an isolated test container"]
fn zig_hub_relay_and_endpoint_change() {
    use std::{
        env, fs,
        os::unix::fs::DirBuilderExt,
        path::PathBuf,
        process::{Child, Command},
        thread,
    };

    struct Hub(PathBuf, Option<Child>);
    impl Drop for Hub {
        fn drop(&mut self) {
            if let Some(child) = &mut self.1 {
                let _ = child.kill();
                let _ = child.wait();
            }
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    let bin = env::var_os("SUBNETRAD_BIN").expect("set SUBNETRAD_BIN");
    let dir = env::temp_dir().join(format!("wire-sdk-{}", std::process::id()));
    fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
    let mut hub = Hub(dir, None);
    let control = hub.0.join("hub.sock");
    let config = hub.0.join("hub.json");
    let addr = socket().local_addr().unwrap();
    let mut keys = [[0_u8; 32]; 2];
    let mut peers = vec![];
    for (index, key) in keys.iter_mut().enumerate() {
        getrandom::getrandom(key).unwrap();
        let id = index + 2;
        let encoded = key
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        peers.push(serde_json::json!({
            "id":id, "allowed_src":format!("10.79.33.{id}/32"), "psk":encoded
        }));
    }
    let data = serde_json::json!({
        "role":"hub", "local_id":1, "virtual_subnet":"10.79.33.0/24",
        "listen_ports":[addr.port()], "obfuscate":true, "peers":peers
    });
    fs::write(&config, data.to_string()).unwrap();
    let daemon = || {
        let mut cmd = Command::new(&bin);
        cmd.env("SUBNETRA_SOCK", &control)
            .env("SUBNETRA_TUN", "sdk0")
            .arg("--config")
            .arg(&config);
        cmd
    };
    assert!(daemon().arg("--check").status().unwrap().success());
    hub.1 = Some(daemon().spawn().unwrap());
    for _ in 0..100 {
        if control.exists() {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert!(control.exists());
    let mut a = Peer::new(2, 1, keys[0], socket(), addr);
    let mut b = Peer::new(3, 1, keys[1], socket(), addr);
    a.transport.keepalive().unwrap();
    b.transport.keepalive().unwrap();
    a.send_to(&mut b, b"first");
    b.send_to(&mut a, b"reply");
    let old = a.transport.replace_socket(socket());
    assert_ne!(
        old.local_addr().unwrap(),
        a.transport.socket().local_addr().unwrap()
    );
    a.send_to(&mut b, b"roamed");
    b.send_to(&mut a, b"reply on new socket");
}
