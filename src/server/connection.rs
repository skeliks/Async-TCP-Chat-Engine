//! Handles individual client TCP connections.
//!
//! This module manages the lifetime of a client connection
//! and delegates protocol processing to the protocol module.

use crate::server::protocol;
use bytes::BytesMut;
use tokio::{io, net::TcpStream};

/// Handles an individual client TCP connection.
///
/// Splits the TCP stream into read and write halves and repeatedly
/// processes incoming data using the chat protocol.
///
/// The function terminates when the client disconnects,
/// an incomplete frame is received at EOF, or the protocol
/// requests connection closure.
///
/// # Errors
///
/// Returns an error if reading from or writing to the TCP stream fails.
pub(super) async fn handle_connection(socket: TcpStream, username: String) -> io::Result<()> {
    let (mut reader, mut writer) = io::split(socket);
    let mut buffer = BytesMut::with_capacity(protocol::MAX_FRAME_SIZE);

    while let protocol::ProcessInputResult::Continue =
        protocol::process_client_input(&mut reader, &mut writer, &mut buffer, &username).await?
    {
        // Continue processing incoming data.
    }
    Ok(())
}

#[cfg(test)]
mod tests;
