//! Handles individual client TCP connections.
//!
//! This module manages the lifetime of a client connection
//! and delegates protocol processing to the protocol module.

use crate::server::protocol;
use bytes::BytesMut;
use tokio::{
    io,
    net::TcpStream,
    sync::broadcast::{Receiver, Sender, error::RecvError},
};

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
pub(super) async fn handle_connection(
    socket: TcpStream,
    username: String,
    chat_tx: Sender<protocol::ChatMessage>,
    mut chat_rx: Receiver<protocol::ChatMessage>,
) -> io::Result<()> {
    let (mut reader, mut writer) = io::split(socket);
    let mut buffer = BytesMut::with_capacity(protocol::MAX_FRAME_SIZE);

    loop {
        tokio::select! {
            result = protocol::read_frame(&mut reader, &mut buffer) => {
                let result = result?;
                if let protocol::ProcessInputResult::CloseConnection =
                    protocol::process_read_result(result, &mut writer, &username, &chat_tx).await?
                {
                    return Ok(());
                }
            }
            message = chat_rx.recv() => {
                match message {
                    Ok(message) => protocol::send_chat_message(message, &mut writer).await?,
                    Err(RecvError::Lagged(skipped)) => {
                        eprintln!("{username} missed {skipped} broadcast message(s)");
                    }
                    Err(RecvError::Closed) => return Ok(()),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
