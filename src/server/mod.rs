mod connection;
mod listener;
mod protocol;
mod state;

use std::io;

/// Starts the TCP chat server.
///
/// # Errors
///
/// Returns an error if the server fails to bind its listener
/// or accept an incoming connection.
pub async fn run() -> io::Result<()> {
    listener::run().await
}
