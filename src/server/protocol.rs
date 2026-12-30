//! Implements the application-level chat protocol.
//!
//! This module is responsible for reading incoming TCP data,
//! extracting frames, recognizing client commands, converting
//! commands into server messages, and sending responses.
//!
//! # Protocol format
//!
//! The protocol uses newline-delimited text frames.
//! Both LF (`\n`) and CRLF (`\r\n`) delimiters are supported.
//!
//! Supported commands:
//! - `/set <message>` — creates a chat message.
//! - `/get` — requests message history.
//!
//! Invalid or unrecognized commands are converted into error messages.
//!
//! # Frame limitations
//!
//! Each frame is limited to 8192 bytes.
//! Incoming data is read in chunks of 1024 bytes.
//!
//! # Current limitations
//!
//! Message history is not implemented yet. The `/get` command
//! currently produces an empty history response.

use bytes::{Buf, BytesMut};
use std::io::{Error, ErrorKind, Result};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, ReadHalf, WriteHalf},
    net::TcpStream,
    sync::broadcast::Sender,
};

pub(super) const MAX_FRAME_SIZE: usize = 8192;
const READ_CHUNK_SIZE: usize = 1024;

/// Represents a command received from a client.
enum Command {
    /// Contains the message content provided with the `/set` command.
    Set { content: String },

    /// Represents a request to retrieve the message history.
    Get,

    /// Represents an unrecognized or invalid command.
    Unknown,
}

/// Represents a chat message associated with a sender.
#[derive(Clone, Debug)]
pub(super) struct ChatMessage {
    /// The username of the message sender.
    pub(super) sender: String,

    /// The textual content of the message.
    pub(super) content: String,
}

impl ChatMessage {
    /// Formats the chat message using the server's message format.
    fn format(&self) -> String {
        format!(
            "Message from: {}. Content: {}.\n",
            self.sender, self.content
        )
    }
}

/// Represents a message prepared by the server for delivery to a client.
enum ServerMessage {
    /// Contains a single chat message.
    ChatMessage { content: ChatMessage },

    /// Contains a collection of chat messages.
    History { content: Vec<ChatMessage> },

    /// Contains an error description.
    Error(String),
}

impl ServerMessage {
    /// Sends the server message to the specified client.
    ///
    /// Chat messages and history entries are formatted as
    /// newline-terminated text responses.
    ///
    /// # Errors
    ///
    /// Returns an error if writing to the TCP stream fails.
    async fn send_to_client(&self, writer: &mut WriteHalf<TcpStream>) -> Result<()> {
        match self {
            Self::ChatMessage { content } => {
                writer.write_all(content.format().as_bytes()).await?;
            }

            Self::History { content } => {
                for message in content {
                    writer.write_all(message.format().as_bytes()).await?;
                }
            }

            Self::Error(error) => {
                let response = format!("Error: {error}.\n");
                writer.write_all(response.as_bytes()).await?;
            }
        }

        Ok(())
    }
}

/// Recognizes a command contained in a complete frame.
///
/// The frame must contain valid UTF-8 data and begin with `/`.
///
/// Supported commands:
/// - `/set <message>`
/// - `/get`
///
/// The content of `/set` is preserved, including leading spaces
/// after the command separator. Empty or whitespace-only content
/// is rejected.
///
/// Invalid UTF-8 data, malformed commands, and unknown commands
/// produce [`Command::Unknown`].
fn recognize_command(frame: &[u8]) -> Command {
    let Ok(frame) = std::str::from_utf8(frame) else {
        return Command::Unknown;
    };

    let Some(command) = frame.strip_prefix('/') else {
        return Command::Unknown;
    };

    let (name, argument) = match command.split_once(' ') {
        Some((name, argument)) => (name, Some(argument)),
        None => (command, None),
    };

    match (name, argument) {
        ("set", Some(content)) if !content.trim().is_empty() => Command::Set {
            content: content.to_owned(),
        },

        ("get", None) => Command::Get,

        _ => Command::Unknown,
    }
}

/// Converts a recognized command into a server message.
///
/// The `sender` parameter identifies the client that submitted
/// the command.
///
/// # Notes
///
/// The `/get` command currently produces an empty history.
/// Message history will be implemented alongside broadcasting.
fn command_to_server_message(command: Command, sender: &str) -> ServerMessage {
    match command {
        Command::Set { content } => ServerMessage::ChatMessage {
            content: ChatMessage {
                sender: sender.to_owned(),
                content,
            },
        },
        // Message history will be implemented in the next stage.
        Command::Get => ServerMessage::History {
            content: Vec::new(),
        },
        Command::Unknown => ServerMessage::Error("Unknown command received".to_owned()),
    }
}

/// Extracts complete frames from the provided buffer.
///
/// Frames are separated by LF (`\n`) or CRLF (`\r\n`).
/// Empty frames are ignored.
///
/// Complete frames are removed from `buffer` and returned.
/// Incomplete data remains in the buffer for subsequent reads.
///
/// # Errors
///
/// Returns an optional `InvalidData` error if a frame exceeds
/// the configured maximum frame size.
///
/// Previously extracted valid frames are preserved even if
/// a subsequent frame exceeds the size limit.
///
/// A trailing CR in an incomplete frame is temporarily excluded
/// from the size check because it may be followed by LF.
fn parse_frames(buffer: &mut BytesMut) -> (Vec<BytesMut>, Option<Error>) {
    let mut vec_frame = Vec::new();

    while let Some(index) = buffer.iter().position(|&b| b == b'\n') {
        let frame_size = if index > 0 && buffer[index - 1] == b'\r' {
            index - 1
        } else {
            index
        };

        if frame_size > MAX_FRAME_SIZE {
            return (
                vec_frame,
                Some(Error::new(
                    ErrorKind::InvalidData,
                    "Frame exceeds maximum size",
                )),
            );
        }

        let mut frame = buffer.split_to(index);

        if frame.last() == Some(&b'\r') {
            frame.truncate(frame.len() - 1);
        }

        buffer.advance(1);

        if !frame.is_empty() {
            vec_frame.push(frame);
        }
    }

    let incomplete_frame_size = buffer.len() - usize::from(buffer.last() == Some(&b'\r'));

    if incomplete_frame_size > MAX_FRAME_SIZE {
        return (
            vec_frame,
            Some(Error::new(
                ErrorKind::InvalidData,
                "Frame exceeds maximum size",
            )),
        );
    }

    (vec_frame, None)
}

/// Describes the result of reading and parsing TCP data.
pub(super) enum ReadFrameResult {
    /// One or more complete frames were extracted.
    ///
    /// May also contain an error if a subsequent frame was invalid.
    Frames {
        frames: Vec<BytesMut>,
        error: Option<Error>,
    },

    /// No complete frame is available yet.
    NoCompleteFrame,

    /// The connection reached EOF while an incomplete frame
    /// remained in the buffer.
    IncompleteFrameAtEof,

    /// The connection reached EOF with no remaining data.
    Eof,
}

/// Reads a chunk of data from the TCP stream and extracts frames.
///
/// The function performs one asynchronous read operation.
/// Incomplete frames remain in the provided buffer.
///
/// # Errors
///
/// Returns an I/O error if reading from the TCP stream fails.
pub(super) async fn read_frame(
    reader: &mut ReadHalf<TcpStream>,
    buffer: &mut BytesMut,
) -> Result<ReadFrameResult> {
    let mut chunk = [0u8; READ_CHUNK_SIZE];
    let input = reader.read(&mut chunk).await?;

    buffer.extend_from_slice(&chunk[..input]);

    let (frames, error) = parse_frames(buffer);

    match input {
        0 => {
            if !frames.is_empty() || error.is_some() {
                Ok(ReadFrameResult::Frames { frames, error })
            } else if !buffer.is_empty() {
                Ok(ReadFrameResult::IncompleteFrameAtEof)
            } else {
                Ok(ReadFrameResult::Eof)
            }
        }
        _ => {
            if !frames.is_empty() || error.is_some() {
                Ok(ReadFrameResult::Frames { frames, error })
            } else {
                Ok(ReadFrameResult::NoCompleteFrame)
            }
        }
    }
}

/// Processes a complete frame received from a client.
///
/// Recognizes the command and converts it into a server message
/// using the provided sender identifier.
fn process_command(frame: BytesMut, sender: &str) -> ServerMessage {
    let command = recognize_command(&frame);
    command_to_server_message(command, sender)
}

/// Describes whether the connection should continue processing
/// incoming data or be closed.
pub(super) enum ProcessInputResult {
    /// Continue reading data from the client.
    Continue,

    /// Stop processing the current client connection.
    CloseConnection,
}

/// Reads, processes, and responds to incoming client data.
///
/// Performs one read-and-process iteration:
/// 1. Reads TCP data and extracts complete frames.
/// 2. Processes each extracted frame.
/// 3. Sends the resulting server messages to the client.
/// 4. Handles invalid frames and connection termination.
///
/// # Errors
///
/// Returns an I/O error if reading from the client or writing
/// a response to the client fails.
pub(super) async fn process_read_result(
    read_result: ReadFrameResult,
    writer: &mut WriteHalf<TcpStream>,
    sender: &str,
    chat_tx: &Sender<ChatMessage>,
) -> Result<ProcessInputResult> {
    match read_result {
        ReadFrameResult::Frames { frames, error } => {
            for frame in frames {
                let server_message = process_command(frame, sender);
                match server_message {
                    ServerMessage::ChatMessage { content } => {
                        let _ = chat_tx.send(content);
                    }
                    message => message.send_to_client(writer).await?,
                }
            }

            if let Some(error) = error {
                let server_message = ServerMessage::Error(error.to_string());
                server_message.send_to_client(writer).await?;

                return Ok(ProcessInputResult::CloseConnection);
            }

            Ok(ProcessInputResult::Continue)
        }

        ReadFrameResult::NoCompleteFrame => Ok(ProcessInputResult::Continue),

        ReadFrameResult::IncompleteFrameAtEof => {
            eprintln!("Connection closed with an incomplete frame");
            Ok(ProcessInputResult::CloseConnection)
        }

        ReadFrameResult::Eof => Ok(ProcessInputResult::CloseConnection),
    }
}

/// Writes one broadcast chat message to the specified client.
///
/// # Errors
///
/// Returns an I/O error if writing to the TCP stream fails.
pub(super) async fn send_chat_message(
    message: ChatMessage,
    writer: &mut WriteHalf<TcpStream>,
) -> Result<()> {
    ServerMessage::ChatMessage { content: message }
        .send_to_client(writer)
        .await
}

#[cfg(test)]
mod tests;
