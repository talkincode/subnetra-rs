//! Subnetra Wire v1 and optional userspace networking.
//!
//! A single owner drives each link. Applications supply identity, routing,
//! access decisions, scheduling and resource budgets.
#![forbid(unsafe_code)]

pub mod wire;

#[cfg(feature = "transport")]
pub mod transport;

#[cfg(feature = "netstack")]
pub mod netstack;

#[cfg(feature = "bridge")]
pub mod client_bridge;
