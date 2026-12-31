//! TCP chat server implementation and public startup API.
//!
//! The server accepts clients, processes the text protocol, broadcasts chat
//! messages, and maintains shared state for connected clients and message
//! history.

mod connection;
mod listener;
mod protocol;
mod state;

use std::io;

/// Starts the TCP chat server on `127.0.0.1:8080`.
///
/// The server accepts clients continuously and runs each connection
/// independently. It returns only if listener setup or accepting a client
/// fails.
///
/// # Errors
///
/// Returns an error if the server fails to bind its listener
/// or accept an incoming connection.
pub async fn run() -> io::Result<()> {
    listener::run().await
}
