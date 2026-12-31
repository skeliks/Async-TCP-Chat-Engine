//! Implements the TCP server listener.
//!
//! This module accepts incoming client connections, assigns
//! unique usernames, registers clients in shared server state,
//! and spawns asynchronous tasks to handle individual clients.
//!
//! Server commands are read from standard input.

use crate::server::connection::handle_connection;
use crate::server::protocol;
use crate::server::state::{ClientId, ServerState};
use std::{io, net::SocketAddr, sync::Arc, thread};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::broadcast,
};

/// Starts the TCP chat server.
///
/// Binds the listener to `127.0.0.1:8080`, accepts incoming
/// connections, assigns each client an ID and username, and spawns
/// a separate asynchronous task for each client. Client records are
/// removed from shared server state when their connection task ends.
///
/// A dedicated thread handles commands received from stdin.
/// Currently, the supported server command is
/// `connections_count`.
///
/// Each accepted connection receives a subscription to the shared broadcast
/// channel and a handle to the same in-memory message history. The history is
/// retained independently of individual connection lifetimes.
///
/// # Errors
///
/// Returns an error if binding the TCP listener or accepting
/// an incoming connection fails.
pub(super) async fn run() -> io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    let state = Arc::new(ServerState::new());
    let command_state = Arc::clone(&state);

    thread::spawn(move || {
        loop {
            let mut command = String::new();

            match io::stdin().read_line(&mut command) {
                Ok(0) => break,
                Ok(_) => {
                    let command = command.trim();

                    match command {
                        "connections_count" => println!(
                            "Current number of connections: {}",
                            command_state.active_count()
                        ),
                        _ => println!("Unknown command: {command}"),
                    }
                }
                Err(error) => {
                    eprintln!("Failed to read command from stdin: {error}");
                    break;
                }
            }
        }
    });

    let (chat_tx, _) = broadcast::channel(1024);
    let history = protocol::new_message_history();

    loop {
        let (stream, addr) = listener.accept().await?;
        let chat_tx = chat_tx.clone();
        let chat_rx = chat_tx.subscribe();
        let (client_id, username) = state.register_client(addr);
        let client_history = Arc::clone(&history);
        let client_context = ClientContext {
            addr,
            client_id,
            state: Arc::clone(&state),
        };
        println!("Client connected: {addr}");

        tokio::spawn(handle_client_connection(
            stream,
            username,
            chat_tx,
            chat_rx,
            client_history,
            client_context,
        ));
    }
}

/// Connection metadata needed to log and clean up a client task.
struct ClientContext {
    /// Remote address used in connection logs.
    addr: SocketAddr,
    /// ID of the client record to remove when its task ends.
    client_id: ClientId,
    /// Shared registry from which the client is removed on disconnect.
    state: Arc<ServerState>,
}

/// Runs a connection handler and removes the client from shared state on exit.
///
/// Both a normal disconnect and a connection error lead to client cleanup.
///
/// # Parameters
///
/// * `stream` — Accepted TCP stream for the client.
/// * `username` — Server-assigned identity for the client.
/// * `chat_tx` — Shared broadcast sender for chat messages.
/// * `chat_rx` — Subscription used to receive broadcast messages.
/// * `history` — Shared message history available to this connection.
/// * `context` — Address, registry, and ID needed for logging and cleanup.
async fn handle_client_connection(
    stream: TcpStream,
    username: String,
    chat_tx: broadcast::Sender<Arc<protocol::ChatMessage>>,
    chat_rx: broadcast::Receiver<Arc<protocol::ChatMessage>>,
    history: protocol::SharedMessageHistory,
    context: ClientContext,
) {
    match handle_connection(stream, username, chat_tx, chat_rx, history).await {
        Ok(()) => println!("Client disconnected: {}", context.addr),
        Err(err) => eprintln!("Client at {} disconnected with error: {err}", context.addr),
    }

    context.state.remove_client(context.client_id);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn removes_client_from_shared_state_after_disconnect() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server_addr = listener.local_addr().unwrap();
        let client_connection = TcpStream::connect(server_addr);
        let server_connection = listener.accept();
        let (client, server) = tokio::join!(client_connection, server_connection);
        let client = client.unwrap();
        let (stream, addr) = server.unwrap();

        let state = Arc::new(ServerState::new());
        let (client_id, username) = state.register_client(addr);
        let (chat_tx, _) = broadcast::channel(16);
        let chat_rx = chat_tx.subscribe();
        let context = ClientContext {
            addr,
            client_id,
            state: Arc::clone(&state),
        };
        let task = tokio::spawn(handle_client_connection(
            stream,
            username,
            chat_tx,
            chat_rx,
            protocol::new_message_history(),
            context,
        ));

        drop(client);
        task.await.unwrap();

        assert_eq!(state.active_count(), 0);
    }
}
