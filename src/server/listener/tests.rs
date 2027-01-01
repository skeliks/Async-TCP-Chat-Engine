use super::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    time::{Duration, timeout},
};

async fn connect_pair(listener: &TcpListener) -> (TcpStream, TcpStream, SocketAddr) {
    let address = listener.local_addr().unwrap();
    let (client, server) = tokio::join!(TcpStream::connect(address), listener.accept());
    let client = client.unwrap();
    let (server, addr) = server.unwrap();

    (client, server, addr)
}

async fn wait_for_active_count(state: &ServerState, expected: usize) {
    timeout(Duration::from_secs(1), async {
        while state.active_count() != expected {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("active client count did not reach the expected value");
}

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
    task.await.unwrap().unwrap();

    assert_eq!(state.active_count(), 0);
}

#[tokio::test]
async fn repeated_disconnects_do_not_leak_clients_or_disrupt_active_connections() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let state = Arc::new(ServerState::new());
    let (chat_tx, _) = broadcast::channel(16);

    let (mut survivor, survivor_stream, survivor_addr) = connect_pair(&listener).await;
    let (survivor_id, survivor_username) = state.register_client(survivor_addr);
    let survivor_task = tokio::spawn(handle_client_connection(
        survivor_stream,
        survivor_username,
        chat_tx.clone(),
        chat_tx.subscribe(),
        protocol::new_message_history(),
        ClientContext {
            client_id: survivor_id,
            state: Arc::clone(&state),
        },
    ));

    for cycle in 0..3 {
        let (client, server_stream, addr) = connect_pair(&listener).await;
        let (client_id, username) = state.register_client(addr);
        let client_task = tokio::spawn(handle_client_connection(
            server_stream,
            username,
            chat_tx.clone(),
            chat_tx.subscribe(),
            protocol::new_message_history(),
            ClientContext {
                client_id,
                state: Arc::clone(&state),
            },
        ));

        drop(client);
        timeout(Duration::from_secs(1), client_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(state.active_count(), 1);

        let message = format!("/set after disconnect {cycle}\n");
        survivor.write_all(message.as_bytes()).await.unwrap();
        let expected = format!("Message from: User_1. Content: after disconnect {cycle}\n");
        let mut response = vec![0; expected.len()];
        timeout(Duration::from_secs(1), survivor.read_exact(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response, expected.as_bytes());
    }

    drop(survivor);
    timeout(Duration::from_secs(1), survivor_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(state.active_count(), 0);
}

#[tokio::test]
async fn limits_client_tasks_and_cleans_up_aborted_tasks_on_shutdown() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let state = Arc::new(ServerState::new());
    let (chat_tx, _) = broadcast::channel(16);
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let server_state = Arc::clone(&state);
    let supervisor = tokio::spawn(run_listener(
        listener,
        server_state,
        chat_tx,
        protocol::new_message_history(),
        async move {
            shutdown_rx
                .await
                .map_err(|_| io::Error::other("shutdown sender was dropped"))
        },
        1,
    ));

    let first = TcpStream::connect(address).await.unwrap();
    wait_for_active_count(&state, 1).await;
    let mut second = TcpStream::connect(address).await.unwrap();
    assert_eq!(state.active_count(), 1);

    drop(first);
    second
        .write_all(b"/set accepted after capacity frees\n")
        .await
        .unwrap();
    let mut response =
        vec![0; b"Message from: User_2. Content: accepted after capacity frees\n".len()];
    timeout(Duration::from_secs(1), second.read_exact(&mut response))
        .await
        .expect("queued client was not admitted after a task completed")
        .unwrap();
    assert_eq!(
        response,
        b"Message from: User_2. Content: accepted after capacity frees\n"
    );
    assert_eq!(state.active_count(), 1);

    shutdown_tx.send(()).unwrap();
    timeout(Duration::from_secs(1), supervisor)
        .await
        .expect("server did not finish shutting down")
        .unwrap()
        .unwrap();
    assert_eq!(state.active_count(), 0);
}

#[tokio::test]
async fn reaps_panicked_client_task_and_continues_accepting_clients() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let state = Arc::new(ServerState::new());
    let history = protocol::new_message_history();
    let poisoned_history = Arc::clone(&history);
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _guard = poisoned_history.lock().unwrap();
        panic!("poison history to exercise client task panic handling");
    }));

    let (chat_tx, _) = broadcast::channel(16);
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let server_state = Arc::clone(&state);
    let supervisor = tokio::spawn(run_listener(
        listener,
        server_state,
        chat_tx,
        history,
        async move {
            shutdown_rx
                .await
                .map_err(|_| io::Error::other("shutdown sender was dropped"))
        },
        1,
    ));

    let mut panicking_client = TcpStream::connect(address).await.unwrap();
    wait_for_active_count(&state, 1).await;
    panicking_client
        .write_all(b"/set triggers task panic\n")
        .await
        .unwrap();
    let mut discarded_response = Vec::new();
    timeout(
        Duration::from_secs(1),
        panicking_client.read_to_end(&mut discarded_response),
    )
    .await
    .expect("panicked client's socket was not closed")
    .unwrap();
    wait_for_active_count(&state, 0).await;

    let mut next_client = TcpStream::connect(address).await.unwrap();
    next_client.write_all(b"/unknown\n").await.unwrap();
    let expected = b"Error: Unknown command received\n";
    let mut response = vec![0; expected.len()];
    timeout(
        Duration::from_secs(1),
        next_client.read_exact(&mut response),
    )
    .await
    .expect("server stopped accepting clients after a task panic")
    .unwrap();
    assert_eq!(response, expected);

    drop(next_client);
    wait_for_active_count(&state, 0).await;
    shutdown_tx.send(()).unwrap();
    timeout(Duration::from_secs(1), supervisor)
        .await
        .expect("server did not stop after shutdown was requested")
        .unwrap()
        .unwrap();
}
