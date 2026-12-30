//! Implements the TCP server listener.
//!
//! This module accepts incoming client connections, assigns
//! unique usernames, tracks active connections, and spawns
//! asynchronous tasks to handle individual clients.
//!
//! Server commands are read from standard input.

use crate::server::connection::handle_connection;
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
};
use tokio::{net::TcpListener, sync::broadcast};

/// Starts the TCP chat server.
///
/// Binds the listener to `127.0.0.1:8080`, accepts incoming
/// connections, assigns usernames, and spawns a separate
/// asynchronous task for each client.
///
/// A dedicated thread handles commands received from stdin.
/// Currently, the supported server command is
/// `connections_count`.
///
/// # Errors
///
/// Returns an error if binding the TCP listener or accepting
/// an incoming connection fails.
pub(super) async fn run() -> io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    let active_connections = Arc::new(AtomicUsize::new(0));
    let connection_counter = Arc::clone(&active_connections);
    let next_user_id = Arc::new(AtomicUsize::new(0));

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
                            connection_counter.load(Ordering::Relaxed)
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

    loop {
        let (stream, addr) = listener.accept().await?;
        let active_connections = Arc::clone(&active_connections);
        let chat_tx = chat_tx.clone();
        let chat_rx = chat_tx.subscribe();
        let user_number = next_user_id.fetch_add(1, Ordering::Relaxed) + 1;
        let username = format!("User_{user_number}");

        active_connections.fetch_add(1, Ordering::Relaxed);
        println!("Client connected: {addr}");

        tokio::spawn(async move {
            match handle_connection(stream, username, chat_tx, chat_rx).await {
                Ok(_) => println!("Client disconnected: {addr}"),
                Err(err) => eprintln!("Client at {addr} disconnected with error: {err}"),
            }

            active_connections.fetch_sub(1, Ordering::Relaxed);
        });
    }
}
