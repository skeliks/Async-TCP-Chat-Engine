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
/// The server accepts clients continuously and supervises each connection
/// independently. It stops accepting clients on Ctrl-C and aborts active
/// connection tasks, which remove their client records as they are cancelled.
///
/// # Errors
///
/// Returns an error if the server fails to bind its listener, accept an
/// incoming connection, or initialize the Ctrl-C signal handler.
pub async fn run() -> io::Result<()> {
    listener::run().await
}
