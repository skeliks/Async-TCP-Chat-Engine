// Imports
use super::*;
use bytes::BytesMut;
use std::io::ErrorKind;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, ReadHalf, WriteHalf},
    net::{TcpListener, TcpStream},
    sync::broadcast::Sender,
};

// -----------------------------------------------------------------------------
// Test helpers
// -----------------------------------------------------------------------------

async fn create_tcp_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();

    let addr = listener.local_addr().unwrap();

    let client = TcpStream::connect(addr).await.unwrap();
    let (server, _) = listener.accept().await.unwrap();

    (client, server)
}

#[test]
fn does_not_save_message_when_broadcast_has_no_receivers() {
    let (chat_tx, chat_rx) = tokio::sync::broadcast::channel(16);
    drop(chat_rx);
    let history = new_message_history();

    broadcast_and_record(
        &chat_tx,
        &history,
        ChatMessage {
            sender: "User_1".to_owned(),
            content: "Not delivered".to_owned(),
        },
    );

    assert!(history.lock().unwrap().is_empty());
}

#[test]
fn history_order_matches_broadcast_order_for_concurrent_messages() {
    const THREADS: usize = 8;
    const MESSAGES_PER_THREAD: usize = 100;

    let (chat_tx, mut chat_rx) = tokio::sync::broadcast::channel(THREADS * MESSAGES_PER_THREAD);
    let history = new_message_history();
    let start = std::sync::Arc::new(std::sync::Barrier::new(THREADS));

    let tasks = (0..THREADS)
        .map(|thread_id| {
            let chat_tx = chat_tx.clone();
            let history = history.clone();
            let start = start.clone();

            std::thread::spawn(move || {
                start.wait();

                for message_id in 0..MESSAGES_PER_THREAD {
                    let message = ChatMessage {
                        sender: format!("User_{thread_id}"),
                        content: format!("message_{message_id}"),
                    };

                    broadcast_and_record(&chat_tx, &history, message);
                }
            })
        })
        .collect::<Vec<_>>();

    for task in tasks {
        task.join().unwrap();
    }

    let broadcast_order = (0..THREADS * MESSAGES_PER_THREAD)
        .map(|_| {
            let message = chat_rx.try_recv().unwrap();
            (message.sender.clone(), message.content.clone())
        })
        .collect::<Vec<_>>();
    let history_order = history
        .lock()
        .unwrap()
        .iter()
        .map(|message| (message.sender.clone(), message.content.clone()))
        .collect::<Vec<_>>();

    assert_eq!(history_order, broadcast_order);
}

async fn process_until_close(
    reader: &mut ReadHalf<TcpStream>,
    writer: &mut WriteHalf<TcpStream>,
    buffer: &mut BytesMut,
    sender: &str,
    chat_tx: &Sender<Arc<ChatMessage>>,
) {
    let history = new_message_history();
    let mut chat_rx = chat_tx.subscribe();

    loop {
        let read_result = read_frame(reader, buffer).await.unwrap();
        match process_read_result(read_result, writer, sender, chat_tx, &mut chat_rx, &history)
            .await
            .unwrap()
        {
            ProcessInputResult::Continue => continue,
            ProcessInputResult::CloseConnection => return,
        }
    }
}

// -----------------------------------------------------------------------------
// Command recognition
// -----------------------------------------------------------------------------

#[test]
fn recognizes_set_command() {
    let frame = BytesMut::from(&b"/set Hello world"[..]);

    match recognize_command(&frame) {
        Command::Set { content } => {
            assert_eq!(content, "Hello world");
        }
        _ => panic!("Expected Set command"),
    }
}

#[test]
fn preserves_leading_spaces_in_set_content() {
    let frame = BytesMut::from(&b"/set  Hello"[..]);

    match recognize_command(&frame) {
        Command::Set { content } => {
            assert_eq!(content, " Hello");
        }
        _ => panic!("Expected Set command"),
    }
}

#[test]
fn rejects_empty_set_content() {
    let frame = BytesMut::from(&b"/set   "[..]);

    assert!(matches!(recognize_command(&frame), Command::Unknown));
}

#[test]
fn recognizes_get_command() {
    let frame = BytesMut::from(&b"/get"[..]);

    assert!(matches!(recognize_command(&frame), Command::Get));
}

#[test]
fn rejects_get_with_arguments() {
    let frame = BytesMut::from(&b"/get something"[..]);

    assert!(matches!(recognize_command(&frame), Command::Unknown));
}

#[test]
fn rejects_unknown_and_invalid_commands() {
    let unknown = BytesMut::from(&b"/unknown"[..]);
    let no_prefix = BytesMut::from(&b"hello"[..]);
    let invalid_utf8 = BytesMut::from(&[0xff][..]);

    assert!(matches!(recognize_command(&unknown), Command::Unknown));

    assert!(matches!(recognize_command(&no_prefix), Command::Unknown));

    assert!(matches!(recognize_command(&invalid_utf8), Command::Unknown));
}

// -----------------------------------------------------------------------------
// Command-to-message conversion
// -----------------------------------------------------------------------------

#[test]
fn converts_set_command_to_chat_message() {
    let command = Command::Set {
        content: "Hello".to_owned(),
    };

    match command_to_server_message(command, "User_1", &new_message_history()) {
        ServerMessage::ChatMessage { content } => {
            assert_eq!(content.sender, "User_1");
            assert_eq!(content.content, "Hello");
        }
        _ => panic!("Expected ChatMessage"),
    }
}

#[test]
fn converts_get_command_to_empty_history() {
    let message = command_to_server_message(Command::Get, "User_1", &new_message_history());

    match message {
        ServerMessage::History { content } => {
            assert!(content.is_empty());
        }
        _ => panic!("Expected History"),
    }
}

#[test]
fn converts_get_command_to_stored_history() {
    let (chat_tx, _chat_rx) = tokio::sync::broadcast::channel(16);
    let history = new_message_history();
    broadcast_and_record(
        &chat_tx,
        &history,
        ChatMessage {
            sender: "User_1".to_owned(),
            content: "Hello".to_owned(),
        },
    );

    match command_to_server_message(Command::Get, "User_2", &history) {
        ServerMessage::History { content } => {
            assert_eq!(content.len(), 1);
            assert_eq!(content[0].sender, "User_1");
            assert_eq!(content[0].content, "Hello");
        }
        _ => panic!("Expected History"),
    }
}

#[test]
fn keeps_only_the_most_recent_history_messages() {
    let (chat_tx, _chat_rx) = tokio::sync::broadcast::channel(MAX_HISTORY_MESSAGES + 1);
    let history = new_message_history();

    for index in 0..=MAX_HISTORY_MESSAGES {
        broadcast_and_record(
            &chat_tx,
            &history,
            ChatMessage {
                sender: "User_1".to_owned(),
                content: index.to_string(),
            },
        );
    }

    let messages = history.lock().unwrap();
    assert_eq!(messages.len(), MAX_HISTORY_MESSAGES);
    assert_eq!(messages.front().unwrap().content, "1");
    assert_eq!(
        messages.back().unwrap().content,
        MAX_HISTORY_MESSAGES.to_string()
    );
}

#[test]
fn converts_unknown_command_to_error() {
    let message = command_to_server_message(Command::Unknown, "User_1", &new_message_history());

    assert!(matches!(message, ServerMessage::Error(_)));
}

// -----------------------------------------------------------------------------
// Frame parsing
// -----------------------------------------------------------------------------

#[test]
fn parses_multiple_frames_with_lf_and_crlf() {
    let mut buffer = BytesMut::from(&b"first\nsecond\r\nthird\n"[..]);

    let (frames, error) = parse_frames(&mut buffer);

    assert!(error.is_none());
    assert_eq!(frames.len(), 3);

    assert_eq!(&frames[0][..], b"first");
    assert_eq!(&frames[1][..], b"second");
    assert_eq!(&frames[2][..], b"third");

    assert!(buffer.is_empty());
}

#[test]
fn ignores_empty_frames() {
    let mut buffer = BytesMut::from(&b"\nfirst\n\nsecond\n"[..]);

    let (frames, error) = parse_frames(&mut buffer);

    assert!(error.is_none());
    assert_eq!(frames.len(), 2);

    assert_eq!(&frames[0][..], b"first");
    assert_eq!(&frames[1][..], b"second");
}

#[test]
fn preserves_incomplete_frame() {
    let mut buffer = BytesMut::from(&b"first\nsecond"[..]);

    let (frames, error) = parse_frames(&mut buffer);

    assert!(error.is_none());
    assert_eq!(frames.len(), 1);
    assert_eq!(&frames[0][..], b"first");

    assert_eq!(&buffer[..], b"second");
}

#[test]
fn accepts_frame_at_maximum_size() {
    let mut buffer = BytesMut::from(&[b'a'; MAX_FRAME_SIZE][..]);

    buffer.extend_from_slice(b"\r\n");

    let (frames, error) = parse_frames(&mut buffer);

    assert!(error.is_none());
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].len(), MAX_FRAME_SIZE);
}

#[test]
fn rejects_oversized_complete_frame() {
    let mut buffer = BytesMut::from(&[b'a'; MAX_FRAME_SIZE + 1][..]);

    buffer.extend_from_slice(b"\n");

    let (frames, error) = parse_frames(&mut buffer);

    assert!(frames.is_empty());

    assert_eq!(error.unwrap().kind(), ErrorKind::InvalidData);
}

#[test]
fn rejects_oversized_incomplete_frame() {
    let mut buffer = BytesMut::from(&[b'a'; MAX_FRAME_SIZE + 1][..]);

    let (_, error) = parse_frames(&mut buffer);

    assert_eq!(error.unwrap().kind(), ErrorKind::InvalidData);
}

#[test]
fn preserves_incomplete_frame_ending_with_carriage_return() {
    let mut buffer = BytesMut::from(&b"hello\r"[..]);

    let (frames, error) = parse_frames(&mut buffer);

    assert!(error.is_none());
    assert!(frames.is_empty());
    assert_eq!(&buffer[..], b"hello\r");

    buffer.extend_from_slice(b"\n");

    let (frames, error) = parse_frames(&mut buffer);

    assert!(error.is_none());
    assert_eq!(frames.len(), 1);
    assert_eq!(&frames[0][..], b"hello");
    assert!(buffer.is_empty());
}

#[test]
fn returns_valid_frames_before_oversized_frame_error() {
    let mut buffer = BytesMut::from(&b"hello\n"[..]);
    buffer.extend_from_slice(&vec![b'a'; MAX_FRAME_SIZE + 1]);
    buffer.extend_from_slice(b"\n");

    let (frames, error) = parse_frames(&mut buffer);

    assert_eq!(frames.len(), 1);
    assert_eq!(&frames[0][..], b"hello");

    assert!(matches!(
        error,
        Some(error) if error.kind() == ErrorKind::InvalidData
    ));
}

// -----------------------------------------------------------------------------
// Frame reading
// -----------------------------------------------------------------------------

#[tokio::test]
async fn reads_complete_frame() {
    let (mut client, server) = create_tcp_pair().await;
    let (mut reader, _) = tokio::io::split(server);

    let mut buffer = BytesMut::new();

    client.write_all(b"hello\n").await.unwrap();
    client.shutdown().await.unwrap();

    let frames = loop {
        match read_frame(&mut reader, &mut buffer).await.unwrap() {
            ReadFrameResult::Frames { frames, error } => {
                assert!(error.is_none());
                break frames;
            }

            ReadFrameResult::NoCompleteFrame => continue,

            _ => panic!("Expected complete frame"),
        }
    };

    assert_eq!(frames.len(), 1);
    assert_eq!(&frames[0][..], b"hello");

    let result = read_frame(&mut reader, &mut buffer).await.unwrap();

    assert!(matches!(result, ReadFrameResult::Eof));
}

#[tokio::test]
async fn detects_incomplete_frame_at_eof() {
    let (mut client, server) = create_tcp_pair().await;
    let (mut reader, _) = tokio::io::split(server);

    let mut buffer = BytesMut::new();

    client.write_all(b"incomplete").await.unwrap();
    client.shutdown().await.unwrap();

    loop {
        match read_frame(&mut reader, &mut buffer).await.unwrap() {
            ReadFrameResult::NoCompleteFrame => continue,

            ReadFrameResult::IncompleteFrameAtEof => break,

            _ => panic!("Expected incomplete frame at EOF"),
        }
    }

    assert_eq!(&buffer[..], b"incomplete");
}

#[tokio::test]
async fn reads_frame_larger_than_read_chunk() {
    let (mut client, server) = create_tcp_pair().await;
    let (mut reader, _) = tokio::io::split(server);

    let mut buffer = BytesMut::new();

    let frame = vec![b'a'; READ_CHUNK_SIZE + 100];

    client.write_all(&frame).await.unwrap();
    client.write_all(b"\n").await.unwrap();

    loop {
        match read_frame(&mut reader, &mut buffer).await.unwrap() {
            ReadFrameResult::Frames { frames, error } => {
                assert!(error.is_none());
                assert_eq!(frames.len(), 1);
                assert_eq!(frames[0].len(), READ_CHUNK_SIZE + 100);
                assert!(frames[0].iter().all(|&byte| byte == b'a'));
                break;
            }

            ReadFrameResult::NoCompleteFrame => continue,

            _ => panic!("Unexpected result while reading frame"),
        }
    }

    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn detects_eof_without_received_data() {
    let (mut client, server) = create_tcp_pair().await;
    let (mut reader, _) = tokio::io::split(server);

    let mut buffer = BytesMut::new();

    client.shutdown().await.unwrap();

    let result = read_frame(&mut reader, &mut buffer).await.unwrap();

    assert!(matches!(result, ReadFrameResult::Eof));
}

// -----------------------------------------------------------------------------
// Input conversion
// -----------------------------------------------------------------------------

#[tokio::test]
async fn processes_set_command_and_publishes_message() {
    let (mut client, server) = create_tcp_pair().await;
    let (mut reader, mut writer) = tokio::io::split(server);
    let mut buffer = BytesMut::new();
    let (chat_tx, mut chat_rx) = tokio::sync::broadcast::channel(16);

    client.write_all(b"/set Hello\n").await.unwrap();
    client.shutdown().await.unwrap();

    process_until_close(&mut reader, &mut writer, &mut buffer, "User_1", &chat_tx).await;

    let message = chat_rx.recv().await.unwrap();
    assert_eq!(message.sender, "User_1");
    assert_eq!(message.content, "Hello");
}

#[tokio::test]
async fn processes_unknown_command_and_sends_error() {
    let (mut client, server) = create_tcp_pair().await;
    let (mut reader, mut writer) = tokio::io::split(server);
    let mut buffer = BytesMut::new();
    let (chat_tx, mut chat_rx) = tokio::sync::broadcast::channel(16);

    client.write_all(b"/unknown\n").await.unwrap();
    client.shutdown().await.unwrap();

    process_until_close(&mut reader, &mut writer, &mut buffer, "User_1", &chat_tx).await;

    let expected = b"Error: Unknown command received.\n";
    let mut response = vec![0; expected.len()];

    client.read_exact(&mut response).await.unwrap();

    assert_eq!(response, expected);
    assert!(matches!(
        chat_rx.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
}

#[tokio::test]
async fn closes_connection_when_incomplete_frame_received_at_eof() {
    let (mut client, server) = create_tcp_pair().await;
    let (mut reader, mut writer) = tokio::io::split(server);
    let mut buffer = BytesMut::new();
    let (chat_tx, _) = tokio::sync::broadcast::channel(16);

    client.write_all(b"/set incomplete").await.unwrap();
    client.shutdown().await.unwrap();

    process_until_close(&mut reader, &mut writer, &mut buffer, "User_1", &chat_tx).await;

    assert_eq!(&buffer[..], b"/set incomplete");
}

#[tokio::test]
async fn closes_connection_when_frame_exceeds_maximum_size() {
    let (mut client, server) = create_tcp_pair().await;
    let (mut reader, mut writer) = tokio::io::split(server);
    let mut buffer = BytesMut::new();
    let (chat_tx, _) = tokio::sync::broadcast::channel(16);
    let history = new_message_history();
    let mut chat_rx = chat_tx.subscribe();

    let oversized_frame = vec![b'a'; MAX_FRAME_SIZE + 1];

    client.write_all(&oversized_frame).await.unwrap();
    client.write_all(b"\n").await.unwrap();

    let result = loop {
        let read_result = read_frame(&mut reader, &mut buffer).await.unwrap();
        match process_read_result(
            read_result,
            &mut writer,
            "User_1",
            &chat_tx,
            &mut chat_rx,
            &history,
        )
        .await
        .unwrap()
        {
            ProcessInputResult::Continue => continue,
            ProcessInputResult::CloseConnection => {
                break ProcessInputResult::CloseConnection;
            }
        }
    };

    assert!(matches!(result, ProcessInputResult::CloseConnection));

    let expected = b"Error: Frame exceeds maximum size.\n";
    let mut response = vec![0; expected.len()];

    client.read_exact(&mut response).await.unwrap();

    assert_eq!(response, expected);
}
