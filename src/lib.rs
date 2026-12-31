//! An asynchronous TCP chat server built with Tokio.
//!
//! The [`server`] module exposes the server entry point. Clients communicate
//! with the server using newline-delimited `/set` and `/get` commands.
pub mod server;
