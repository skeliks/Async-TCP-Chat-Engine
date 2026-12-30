use super::handle_connection;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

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

    let server_task =
        tokio::spawn(async move { handle_connection(server, "User_1".to_owned()).await });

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

    let server_task =
        tokio::spawn(async move { handle_connection(server, "User_1".to_owned()).await });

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

    let server_task =
        tokio::spawn(async move { handle_connection(server, "User_1".to_owned()).await });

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

    let server_task =
        tokio::spawn(async move { handle_connection(server, "User_1".to_owned()).await });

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

    let server_task =
        tokio::spawn(async move { handle_connection(server, "User_1".to_owned()).await });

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
