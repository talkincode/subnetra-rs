# subnetra-rs

Rust library for Subnetra Wire v1. The SDK includes an optional userspace IPv4
device and a loopback TCP bridge. It does not require a TUN interface.

## Install

Add the tagged Git dependency to your Cargo manifest and commit the resolved
lockfile in applications.

```toml
[dependencies]
subnetra-rs = { git = "https://github.com/talkincode/subnetra-rs.git", tag = "v0.1.0", version = "=0.1.0" }
```

For the wire codec alone, add `default-features = false` to that dependency.
See [the UDP round trip](tests/datagrams.rs) for a complete transport example.

## Feature selection

| Cargo feature | API | Intended use |
| --- | --- | --- |
| No features | `wire::WireLink` | Manage packets using your own I/O and event loop |
| `transport` | `transport::SpokeSocket` | Drive a link on a caller-supplied UDP socket |
| `netstack` | `netstack::TunnelDevice` and `netstack::smoltcp` | Poll a virtual IPv4 device with TCP sockets |
| `udp` | smoltcp UDP sockets | Send and receive inner IPv4 datagrams |
| `bridge` | `client_bridge::UserspaceHubBridge` | Connect local TCP applications to one overlay endpoint |

Default features are `bridge` and `udp`. Transport UDP and inner UDP are separate.
Use the package name `subnetra-rs` and the Rust import `subnetra_rs`.

## Integration

Use unique, securely provisioned keys for each Hub–Spoke pair. Give each link
a single owner and an advancing boot epoch. Keep link state when changing
network interfaces. Never reuse an epoch for a restarted sender with the same
key. The application owns key storage, policy, packet limits, and scheduling.

For a fixed TCP target, call `UserspaceHubBridge::start` with a
`ClientBridgeConfig`. Connect to its ephemeral loopback `local_addr()` and
keep the bridge alive until all connections close. The worker has eight
connection slots. Dropping the bridge stops and joins the worker. Local
processes can reach the listener. Apply application authentication separately.

For a custom event loop, set socket timeouts or nonblocking mode before
constructing `SpokeSocket`. Send an initial keepalive, schedule subsequent
ones, and pass received data packets to `TunnelDevice::push_rx`. Bound the
receive batch, poll the smoltcp interface, and drain `outgoing()` via
`SpokeSocket::send`. Return drained buffers to the pool. Keepalive packets
and invalid datagrams never enter the virtual IP stack.

## Development

Run `cargo test --locked`, `cargo test --locked --no-default-features`,
`cargo clippy --locked --all-targets --all-features -- -D warnings`, and
`cargo fmt --check`. No running Hub is required for the default suite.

The optional Linux relay test launches a real Zig daemon with disposable peers.
Use an isolated network namespace with a TUN device and NET_ADMIN. Set
`SUBNETRAD_BIN` to the daemon path and run
`cargo test --locked --test datagrams zig_hub_relay_and_endpoint_change -- --ignored`.
It checks bidirectional inner UDP and rebinding a live link to another socket.

## Provenance

Extracted from the MIT-licensed Subtty network implementation at 906d21b.
The synthetic conformance vectors are from Subnetra v0.15.1
(`tests/protocol-vectors.json`), with synthetic key fields represented as
byte arrays. Expected packet bytes are unchanged. See LICENSE.
