//! Binary entry point for the asynchronous TCP chat server.

use async_tcp_chat_engine::server;
use tokio::io;

/// Starts the Tokio runtime and runs the chat server until it returns an error.
///
/// # Errors
///
/// Returns an I/O error if the server cannot bind its listener or accept a
/// connection.
#[tokio::main]
async fn main() -> io::Result<()> {
    server::run().await
}
