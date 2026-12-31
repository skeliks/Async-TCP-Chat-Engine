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
use bytes::{Buf, BytesMut};
use std::{
    collections::{HashSet, VecDeque},
    io::{Error, ErrorKind, Result},
    sync::{Arc, Mutex},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, ReadHalf, WriteHalf},
    net::TcpStream,
    sync::broadcast::{Receiver, Sender, error::TryRecvError},
};

/// Maximum number of payload bytes allowed in a single incoming frame.
pub(super) const MAX_FRAME_SIZE: usize = 8192;
/// Maximum number of bytes read from the TCP stream in one operation.
const READ_CHUNK_SIZE: usize = 1024;
/// Maximum number of recent messages retained in shared history.
pub(super) const MAX_HISTORY_MESSAGES: usize = 1000;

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

/// Message history shared by all active client connections.
///
/// The mutex protects the bounded queue while messages are appended or
/// snapshotted for `/get` requests.
pub(super) type SharedMessageHistory = Arc<Mutex<VecDeque<Arc<ChatMessage>>>>;

/// Creates an empty, shared message history with capacity for the retention limit.
pub(super) fn new_message_history() -> SharedMessageHistory {
    Arc::new(Mutex::new(VecDeque::with_capacity(MAX_HISTORY_MESSAGES)))
}

impl ChatMessage {
    /// Formats the message as `Message from: <sender>. Content: <content>.`.
    ///
    /// The returned string ends with a newline so clients can read responses
    /// using the same line-delimited framing as requests.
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

    /// Contains a chronological snapshot of retained chat messages.
    History { content: VecDeque<Arc<ChatMessage>> },

    /// Contains the error description sent to the client.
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
                if content.is_empty() {
                    writer.write_all(b"Message history is empty.\n").await?;
                } else {
                    for message in content {
                        writer.write_all(message.format().as_bytes()).await?;
                    }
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
///
/// # Parameters
///
/// * `frame` — Complete request frame, excluding its line delimiter.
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
/// A `/set` command becomes a chat message tagged with `sender`; `/get` gets a
/// snapshot of the current history; and an invalid command becomes an error.
/// The history lock is released after the snapshot is cloned.
///
/// # Parameters
///
/// * `command` — Parsed command to convert.
/// * `sender` — Username of the client that submitted the command.
/// * `history` — Shared message history used to fulfill `/get`.
fn command_to_server_message(
    command: Command,
    sender: &str,
    history: &SharedMessageHistory,
) -> ServerMessage {
    match command {
        Command::Set { content } => ServerMessage::ChatMessage {
            content: ChatMessage {
                sender: sender.to_owned(),
                content,
            },
        },
        Command::Get => ServerMessage::History {
            content: history
                .lock()
                .expect("Message history lock poisoned")
                .clone(),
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
        /// Complete, non-empty frames extracted from the input buffer.
        frames: Vec<BytesMut>,
        /// Frame-size error encountered after any frames in `frames`.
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
/// # Parameters
///
/// * `reader` — Read half of the client TCP stream.
/// * `buffer` — Accumulates bytes that do not yet form a complete frame.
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

/// Publishes a chat message and records it only when the broadcast succeeds.
///
/// The history lock is held across publication and insertion so concurrent
/// publishers appear in history in the same order as they enter the broadcast
/// channel. If there are no broadcast receivers, the message is not retained.
///
/// # Parameters
///
/// * `chat_tx` — Broadcast channel used to publish the message.
/// * `history` — Shared bounded history to update after successful publication.
/// * `message` — Message to publish and, on success, retain.
fn broadcast_and_record(
    chat_tx: &Sender<Arc<ChatMessage>>,
    history: &SharedMessageHistory,
    message: ChatMessage,
) {
    let mut messages = history.lock().expect("Message history lock poisoned");
    let message = Arc::new(message);
    if chat_tx.send(Arc::clone(&message)).is_ok() {
        append_to_history(&mut messages, message);
    }
}

/// Appends a message to history, evicting the oldest entry at the limit.
///
/// # Parameters
///
/// * `messages` — Queue to update; its caller must hold the history lock.
/// * `message` — Message to append as the newest entry.
fn append_to_history(messages: &mut VecDeque<Arc<ChatMessage>>, message: Arc<ChatMessage>) {
    if messages.len() == MAX_HISTORY_MESSAGES {
        messages.pop_front();
    }
    messages.push_back(message);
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
/// Chat messages are sent through the broadcast channel rather than written
/// directly to the submitting connection. A successfully published message is
/// added to shared history as part of the same serialized operation.
///
/// # Parameters
///
/// * `read_result` — Result of the latest socket read and frame extraction.
/// * `writer` — Client stream half used for direct protocol responses.
/// * `sender` — Username associated with the connection.
/// * `chat_tx` — Broadcast channel for successfully submitted chat messages.
/// * `chat_rx` — This connection's broadcast subscription, used to suppress
///   queued copies already included in a `/get` response.
/// * `history` — Shared history used by `/get` and successful `/set` messages.
///
/// # Errors
///
/// Returns an I/O error if reading from the client or writing
/// a response to the client fails.
pub(super) async fn process_read_result(
    read_result: ReadFrameResult,
    writer: &mut WriteHalf<TcpStream>,
    sender: &str,
    chat_tx: &Sender<Arc<ChatMessage>>,
    chat_rx: &mut Receiver<Arc<ChatMessage>>,
    history: &SharedMessageHistory,
) -> Result<ProcessInputResult> {
    match read_result {
        ReadFrameResult::Frames { frames, error } => {
            for frame in frames {
                let command = recognize_command(&frame);
                let server_message = if matches!(&command, Command::Get) {
                    let (content, pending_messages) =
                        snapshot_history_and_drain_broadcasts(chat_rx, history, sender);
                    for message in pending_messages {
                        send_chat_message(message, writer).await?;
                    }
                    ServerMessage::History { content }
                } else {
                    command_to_server_message(command, sender, history)
                };
                match server_message {
                    ServerMessage::ChatMessage { content } => {
                        broadcast_and_record(chat_tx, history, content);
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

/// Takes a history snapshot and removes its queued broadcast copies from the receiver.
///
/// The history lock serializes this operation with message publication. Queued
/// messages that are no longer retained in history are returned for delivery
/// before the snapshot, while messages represented in the snapshot are omitted
/// from the live queue to prevent duplicate delivery.
fn snapshot_history_and_drain_broadcasts(
    chat_rx: &mut Receiver<Arc<ChatMessage>>,
    history: &SharedMessageHistory,
    sender: &str,
) -> (VecDeque<Arc<ChatMessage>>, Vec<Arc<ChatMessage>>) {
    let messages = history.lock().expect("Message history lock poisoned");
    let retained_messages = messages.iter().map(Arc::as_ptr).collect::<HashSet<_>>();
    let mut pending_messages = Vec::new();

    loop {
        match chat_rx.try_recv() {
            Ok(message) => {
                if !retained_messages.contains(&Arc::as_ptr(&message)) {
                    pending_messages.push(message);
                }
            }
            Err(TryRecvError::Lagged(skipped)) => {
                eprintln!("{sender} missed {skipped} broadcast message(s)");
            }
            Err(TryRecvError::Empty | TryRecvError::Closed) => break,
        }
    }

    (messages.clone(), pending_messages)
}

/// Writes one broadcast chat message to the specified client.
///
/// # Parameters
///
/// * `message` — Message received from the broadcast channel.
/// * `writer` — Client stream half to receive the formatted message.
///
/// # Errors
///
/// Returns an I/O error if writing to the TCP stream fails.
pub(super) async fn send_chat_message(
    message: Arc<ChatMessage>,
    writer: &mut WriteHalf<TcpStream>,
) -> Result<()> {
    writer.write_all(message.format().as_bytes()).await
}

#[cfg(test)]
mod tests;
