//! Implements the TCP server listener.
//!
//! This module accepts incoming client connections, assigns
//! unique usernames, registers clients in shared server state,
//! and supervises a bounded set of asynchronous client tasks.
//!
//! Server commands are read from standard input.

use crate::server::connection::handle_connection;
use crate::server::protocol;
use crate::server::state::{ClientId, ServerState};
use std::{future::Future, io, net::SocketAddr, sync::Arc, thread};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::broadcast,
    task::{JoinError, JoinSet},
};

/// Maximum number of client connection tasks supervised at once.
const MAX_CLIENT_TASKS: usize = 1024;

/// Starts the TCP chat server.
///
/// Binds the listener to `127.0.0.1:8080`, accepts incoming
/// connections, assigns each client an ID and username, and supervises
/// a bounded set of asynchronous client tasks. Client records are removed
/// when their task ends, including when a task is aborted or panics.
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
/// Returns an error if binding the TCP listener, accepting an incoming
/// connection, or receiving the shutdown signal fails.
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

    run_listener(
        listener,
        state,
        chat_tx,
        history,
        tokio::signal::ctrl_c(),
        MAX_CLIENT_TASKS,
    )
    .await
}

async fn run_listener<F>(
    listener: TcpListener,
    state: Arc<ServerState>,
    chat_tx: broadcast::Sender<Arc<protocol::ChatMessage>>,
    history: protocol::SharedMessageHistory,
    shutdown: F,
    max_client_tasks: usize,
) -> io::Result<()>
where
    F: Future<Output = io::Result<()>>,
{
    assert!(max_client_tasks > 0);
    let mut shutdown = Box::pin(shutdown);
    let mut client_tasks = JoinSet::new();

    loop {
        tokio::select! {
            signal_result = &mut shutdown => {
                println!("Server shutdown requested; aborting active client tasks");
                shutdown_client_tasks(&mut client_tasks).await;
                signal_result?;
                return Ok(());
            }
            accepted = listener.accept(), if client_tasks.len() < max_client_tasks => {
                let (stream, addr) = match accepted {
                    Ok(connection) => connection,
                    Err(error) => {
                        eprintln!("Failed to accept a client connection: {error}");
                        shutdown_client_tasks(&mut client_tasks).await;
                        return Err(error);
                    }
                };
                let chat_tx = chat_tx.clone();
                let chat_rx = chat_tx.subscribe();
                let (client_id, username) = state.register_client(addr);
                let client_history = Arc::clone(&history);
                let client_context = ClientContext {
                    client_id,
                    state: Arc::clone(&state),
                };
                println!("Client connected: {addr}");

                client_tasks.spawn(async move {
                    let result = handle_client_connection(
                        stream,
                        username,
                        chat_tx,
                        chat_rx,
                        client_history,
                        client_context,
                    ).await;
                    ClientTaskResult { addr, client_id, result }
                });
            }
            Some(task_result) = client_tasks.join_next(), if !client_tasks.is_empty() => {
                report_client_task_result(task_result);
            }
        }
    }
}

async fn shutdown_client_tasks(client_tasks: &mut JoinSet<ClientTaskResult>) {
    client_tasks.abort_all();
    while let Some(task_result) = client_tasks.join_next().await {
        report_client_task_result(task_result);
    }
}

struct ClientTaskResult {
    addr: SocketAddr,
    client_id: ClientId,
    result: io::Result<()>,
}

fn report_client_task_result(task_result: Result<ClientTaskResult, JoinError>) {
    match task_result {
        Ok(ClientTaskResult {
            addr,
            client_id,
            result: Ok(()),
        }) => {
            println!(
                "Client disconnected without errors:\nClient:\naddress: {addr}\nID: {client_id}"
            );
        }
        Ok(ClientTaskResult {
            addr,
            client_id,
            result: Err(error),
        }) => {
            eprintln!(
                "Client connection failed:\nClient:\naddress: {addr}\nID: {client_id}\nError: {error}"
            );
        }
        Err(error) if error.is_panic() => {
            eprintln!("Client task panicked: {error}");
        }
        Err(error) if error.is_cancelled() => {
            println!("Client task was cancelled");
        }
        Err(error) => {
            eprintln!("Client task failed: {error}");
        }
    }
}

/// Metadata and cleanup guard owned by one client task.
struct ClientContext {
    /// ID of the client record to remove when this task ends.
    client_id: ClientId,
    /// Shared registry from which the client is removed on disconnect.
    state: Arc<ServerState>,
}

impl Drop for ClientContext {
    fn drop(&mut self) {
        self.state.remove_client(self.client_id);
    }
}

/// Runs a connection handler. The owned context removes the client from shared
/// state on normal completion, connection error, panic, or task cancellation.
async fn handle_client_connection(
    stream: TcpStream,
    username: String,
    chat_tx: broadcast::Sender<Arc<protocol::ChatMessage>>,
    chat_rx: broadcast::Receiver<Arc<protocol::ChatMessage>>,
    history: protocol::SharedMessageHistory,
    context: ClientContext,
) -> io::Result<()> {
    let result = handle_connection(stream, username, chat_tx, chat_rx, history).await;
    drop(context);
    result
}

#[cfg(test)]
mod tests;
