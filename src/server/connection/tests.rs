use super::{handle_connection, protocol};
use std::{io, sync::Arc};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::broadcast::{self, Sender},
    task::JoinHandle,
    time::{Duration, timeout},
};

fn spawn_connection(
    server: TcpStream,
    username: String,
    chat_tx: Sender<Arc<protocol::ChatMessage>>,
) -> JoinHandle<io::Result<()>> {
    spawn_connection_with_history(server, username, chat_tx, protocol::new_message_history())
}

fn spawn_connection_with_history(
    server: TcpStream,
    username: String,
    chat_tx: Sender<Arc<protocol::ChatMessage>>,
    history: protocol::SharedMessageHistory,
) -> JoinHandle<io::Result<()>> {
    let chat_rx = chat_tx.subscribe();
    tokio::spawn(
        async move { handle_connection(server, username, chat_tx, chat_rx, history).await },
    )
}

#[tokio::test]
async fn handles_set_command_over_tcp() {
    // Arrange
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();

    let addr = listener.local_addr().unwrap();

    let client = TcpStream::connect(addr);
    let server = listener.accept();

    let (client, server) = tokio::join!(client, server);

    let mut client = client.unwrap();
    let (server, _) = server.unwrap();
    let (chat_tx, _) = broadcast::channel(16);

    let server_task = spawn_connection(server, "User_1".to_owned(), chat_tx);

    // Act
    client.write_all(b"/set Hello\n").await.unwrap();

    let expected = b"Message from: User_1. Content: Hello.\n";
    let mut response = vec![0; expected.len()];

    client.read_exact(&mut response).await.unwrap();

    // Assert
    assert_eq!(response, expected);

    drop(client);

    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn sends_error_for_unknown_command_over_tcp() {
    // Arrange
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();

    let addr = listener.local_addr().unwrap();

    let client = TcpStream::connect(addr);
    let server = listener.accept();

    let (client, server) = tokio::join!(client, server);

    let mut client = client.unwrap();
    let (server, _) = server.unwrap();
    let (chat_tx, _) = broadcast::channel(16);

    let server_task = spawn_connection(server, "User_1".to_owned(), chat_tx);

    // Act
    client.write_all(b"/unknown\n").await.unwrap();

    let expected = b"Error: Unknown command received.\n";
    let mut response = vec![0; expected.len()];

    client.read_exact(&mut response).await.unwrap();

    // Assert
    assert_eq!(response, expected);

    drop(client);

    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn closes_connection_when_client_disconnects_with_incomplete_frame() {
    // Arrange
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();

    let addr = listener.local_addr().unwrap();

    let client = TcpStream::connect(addr);
    let server = listener.accept();

    let (client, server) = tokio::join!(client, server);

    let mut client = client.unwrap();
    let (server, _) = server.unwrap();
    let (chat_tx, _) = broadcast::channel(16);

    let server_task = spawn_connection(server, "User_1".to_owned(), chat_tx);

    // Act
    client.write_all(b"/set unfinished").await.unwrap();
    client.shutdown().await.unwrap();

    // Assert
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn closes_connection_when_client_disconnects() {
    // Arrange
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();

    let addr = listener.local_addr().unwrap();

    let client = TcpStream::connect(addr);
    let server = listener.accept();

    let (client, server) = tokio::join!(client, server);

    let client = client.unwrap();
    let (server, _) = server.unwrap();
    let (chat_tx, _) = broadcast::channel(16);

    let server_task = spawn_connection(server, "User_1".to_owned(), chat_tx);

    // Act
    drop(client);

    // Assert
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn closes_connection_when_frame_exceeds_maximum_size() {
    // Arrange
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();

    let addr = listener.local_addr().unwrap();

    let client = TcpStream::connect(addr);
    let server = listener.accept();

    let (client, server) = tokio::join!(client, server);

    let mut client = client.unwrap();
    let (server, _) = server.unwrap();
    let (chat_tx, _) = broadcast::channel(16);

    let server_task = spawn_connection(server, "User_1".to_owned(), chat_tx);

    // Act
    let oversized_frame = vec![b'a'; 8193];
    client.write_all(&oversized_frame).await.unwrap();

    let mut response = Vec::new();
    client.read_to_end(&mut response).await.unwrap();

    // Assert
    let expected = b"Error: Frame exceeds maximum size.\n";
    assert_eq!(response, expected);

    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn broadcasts_set_command_to_sender_and_idle_clients() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let client1 = TcpStream::connect(addr);
    let server1 = listener.accept();
    let (client1, server1) = tokio::join!(client1, server1);
    let mut client1 = client1.unwrap();
    let (server1, _) = server1.unwrap();

    let client2 = TcpStream::connect(addr);
    let server2 = listener.accept();
    let (client2, server2) = tokio::join!(client2, server2);
    let mut client2 = client2.unwrap();
    let (server2, _) = server2.unwrap();

    let (chat_tx, _) = broadcast::channel(16);
    let server_task1 = spawn_connection(server1, "User_1".to_owned(), chat_tx.clone());
    let server_task2 = spawn_connection(server2, "User_2".to_owned(), chat_tx);

    client1.write_all(b"/set Hello everyone\n").await.unwrap();

    let expected = b"Message from: User_1. Content: Hello everyone.\n";
    let mut response1 = vec![0; expected.len()];
    let mut response2 = vec![0; expected.len()];
    client1.read_exact(&mut response1).await.unwrap();
    client2.read_exact(&mut response2).await.unwrap();

    assert_eq!(response1, expected);
    assert_eq!(response2, expected);

    drop(client1);
    drop(client2);
    server_task1.await.unwrap().unwrap();
    server_task2.await.unwrap().unwrap();
}

#[tokio::test]
async fn broadcasts_messages_from_concurrent_senders_to_all_clients() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let (client1, server1) = tokio::join!(TcpStream::connect(addr), listener.accept());
    let client1 = client1.unwrap();
    let (server1, _) = server1.unwrap();
    let (client2, server2) = tokio::join!(TcpStream::connect(addr), listener.accept());
    let client2 = client2.unwrap();
    let (server2, _) = server2.unwrap();

    let (chat_tx, _) = broadcast::channel(16);
    let server_task1 = spawn_connection(server1, "User_1".to_owned(), chat_tx.clone());
    let server_task2 = spawn_connection(server2, "User_2".to_owned(), chat_tx);
    let mut client1 = BufReader::new(client1);
    let mut client2 = BufReader::new(client2);

    let (write1, write2) = tokio::join!(
        client1.get_mut().write_all(b"/set First!\n"),
        client2.get_mut().write_all(b"/set Second\n"),
    );
    write1.unwrap();
    write2.unwrap();

    let expected = vec![
        "Message from: User_1. Content: First!.\n".to_owned(),
        "Message from: User_2. Content: Second.\n".to_owned(),
    ];
    let mut received1 = Vec::new();
    let mut received2 = Vec::new();

    for _ in 0..2 {
        let mut message = String::new();
        client1.read_line(&mut message).await.unwrap();
        received1.push(message);

        let mut message = String::new();
        client2.read_line(&mut message).await.unwrap();
        received2.push(message);
    }

    let mut expected = expected;
    received1.sort();
    received2.sort();
    expected.sort();
    assert_eq!(received1, expected);
    assert_eq!(received2, expected);

    drop(client1);
    drop(client2);
    server_task1.await.unwrap().unwrap();
    server_task2.await.unwrap().unwrap();
}

#[tokio::test]
async fn get_returns_messages_submitted_by_another_client() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let (client1, server1) = tokio::join!(TcpStream::connect(addr), listener.accept());
    let mut client1 = BufReader::new(client1.unwrap());
    let (server1, _) = server1.unwrap();
    let (client2, server2) = tokio::join!(TcpStream::connect(addr), listener.accept());
    let mut client2 = BufReader::new(client2.unwrap());
    let (server2, _) = server2.unwrap();

    let (chat_tx, _) = broadcast::channel(16);
    let history = protocol::new_message_history();
    let server_task1 = spawn_connection_with_history(
        server1,
        "User_1".to_owned(),
        chat_tx.clone(),
        history.clone(),
    );
    let server_task2 =
        spawn_connection_with_history(server2, "User_2".to_owned(), chat_tx, history.clone());

    client1
        .get_mut()
        .write_all(b"/set Hello history\n")
        .await
        .unwrap();
    let expected = "Message from: User_1. Content: Hello history.\n";
    let mut message = String::new();
    client1.read_line(&mut message).await.unwrap();
    assert_eq!(message, expected);
    message.clear();
    client2.read_line(&mut message).await.unwrap();
    assert_eq!(message, expected);
    assert_eq!(history.lock().unwrap().len(), 1);

    client2.get_mut().write_all(b"/get\n").await.unwrap();
    message.clear();
    client2.read_line(&mut message).await.unwrap();
    assert_eq!(message, expected);

    drop(client1);
    drop(client2);
    server_task1.await.unwrap().unwrap();
    server_task2.await.unwrap().unwrap();
}

#[tokio::test]
async fn pipelined_sets_and_get_keep_distinct_identical_messages_without_redelivery() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (client, server) = tokio::join!(TcpStream::connect(addr), listener.accept());
    let mut client = BufReader::new(client.unwrap());
    let (server, _) = server.unwrap();
    let (chat_tx, _) = broadcast::channel(16);
    let server_task = spawn_connection(server, "User_1".to_owned(), chat_tx);

    client
        .get_mut()
        .write_all(b"/set Hello\n/set Hello\n/get\n")
        .await
        .unwrap();

    let expected = "Message from: User_1. Content: Hello.\n";
    for _ in 0..2 {
        let mut response = String::new();
        timeout(Duration::from_secs(1), client.read_line(&mut response))
            .await
            .expect("server did not respond")
            .unwrap();
        assert_eq!(response, expected);
    }

    let mut response = String::new();
    assert!(
        timeout(Duration::from_millis(100), client.read_line(&mut response))
            .await
            .is_err(),
        "history entries were delivered again from the broadcast queue"
    );

    drop(client);
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn continues_broadcasting_after_receiver_lags() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (client, server) = tokio::join!(TcpStream::connect(addr), listener.accept());
    let mut client = BufReader::new(client.unwrap());
    let (server, _) = server.unwrap();

    let (chat_tx, _) = broadcast::channel(1);
    let chat_rx = chat_tx.subscribe();
    chat_tx
        .send(Arc::new(protocol::ChatMessage {
            sender: "User_2".to_owned(),
            content: "Old message one".to_owned(),
        }))
        .unwrap();
    chat_tx
        .send(Arc::new(protocol::ChatMessage {
            sender: "User_2".to_owned(),
            content: "Old message two".to_owned(),
        }))
        .unwrap();

    let server_task = tokio::spawn(handle_connection(
        server,
        "User_1".to_owned(),
        chat_tx.clone(),
        chat_rx,
        protocol::new_message_history(),
    ));

    client.get_mut().write_all(b"/unknown\n").await.unwrap();
    loop {
        let mut response = String::new();
        let bytes_read = client.read_line(&mut response).await.unwrap();
        assert_ne!(bytes_read, 0, "connection closed before the error response");
        if response == "Error: Unknown command received.\n" {
            break;
        }
    }

    chat_tx
        .send(Arc::new(protocol::ChatMessage {
            sender: "User_2".to_owned(),
            content: "After lag".to_owned(),
        }))
        .unwrap();

    let expected = "Message from: User_2. Content: After lag.\n";
    loop {
        let mut message = String::new();
        let bytes_read = client.read_line(&mut message).await.unwrap();
        assert_ne!(
            bytes_read, 0,
            "connection closed before the later broadcast"
        );
        if message == expected {
            break;
        }
    }

    drop(client);
    server_task.await.unwrap().unwrap();
}
