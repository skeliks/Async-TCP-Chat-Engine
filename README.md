# Async-TCP-Chat-Engine

An asynchronous TCP chat server written in Rust using Tokio. This project explores asynchronous networking, concurrent client handling, and custom application-level protocol design.

## Overview

Async-TCP-Chat-Engine is an educational backend engineering project focused on building an asynchronous TCP server from the ground up.

The project uses Tokio for asynchronous I/O and concurrent connection handling, with a custom text-based protocol for client-server communication.

## Technology Stack

- **Language:** Rust
- **Async Runtime:** Tokio
- **Network Protocol:** TCP
- **Buffer Management:** Bytes
- **Build System:** Cargo

## Implemented Features

- Asynchronous TCP server.
- Concurrent handling of multiple client connections.
- Custom text-based application protocol.
- Support for LF (`\n`) and CRLF (`\r\n`) frame delimiters.
- `/set <message>` command for submitting chat messages.
- Live broadcast delivery of `/set` messages to connected clients, including the sender; a client whose receiver lags may miss a broadcast.
- `/get` command for requesting message history.
- In-memory history of the latest 1,000 chat messages, shared across clients.
- Error responses for invalid and unknown commands.
- Maximum frame size validation (8192 bytes).
- Shared server state for connected clients, including unique client IDs and connection metadata.
- Active client counting through the shared client registry.
- Bounded client-task supervision with a maximum of 1,024 tracked tasks, completion/error/panic reporting, and cleanup when tasks end.
- Immediate cancellation and client-state cleanup for active tasks when the server receives Ctrl-C.
- Server-side `connections_count` administrative command.
- Unit and integration tests.

## Protocol

The server uses a custom newline-delimited text protocol.

### Supported Commands

| Command | Description |
|---|---|
| `/set <message>` | Publishes a chat message to the broadcast channel and records it in history when the channel accepts it; individual clients may miss a broadcast if their receivers lag. |
| `/get` | Sends retained history to the requesting client in chronological order, or an empty-history response. |

### Frame Format

- Messages are delimited by LF (`\n`) or CRLF (`\r\n`).
- The maximum frame size is 8192 bytes.
- Empty frames are ignored.
- Invalid or unrecognized commands produce error responses.

### Message History

Message history is shared by all client connections while the server is running. It retains up to the latest 1,000 messages; when the limit is reached, the oldest message is removed to make room for a new one. A `/set` message is added once after the broadcast channel accepts it, so messages are not saved when there are no broadcast receivers. Each `/set` submission is a separate history entry, even when its content matches an earlier submission. `/get` returns retained messages from oldest to newest, or `Message history is empty` when no messages have been saved. To avoid delivering the same published message twice when a `/get` snapshot and queued live broadcasts overlap, the requesting connection suppresses only that message's queued broadcast copy; separate identical submissions remain distinct.

**Current limitations:**
- Message history is in-memory only and is lost when the server stops.
- Broadcasts are live-only; clients connecting later do not receive earlier messages unless they request `/get`.

## Getting Started

### Prerequisites

- Rust toolchain (Cargo included).

### Running the Server

Clone the repository:

```bash
git clone https://github.com/skeliks/Async-TCP-Chat-Engine.git
cd Async-TCP-Chat-Engine
```

Start the server:

```bash
cargo run
```

The server listens on:

```text
127.0.0.1:8080
```

### Connecting to the Server

You can connect to the server using `netcat`:

```bash
nc 127.0.0.1 8080
```

After connecting, enter one of the supported protocol commands.

## Project Structure

```text
src/
├── lib.rs
├── main.rs
└── server/
    ├── mod.rs
    ├── listener.rs
    ├── listener/
    │   └── tests.rs
    ├── connection.rs
    ├── connection/
    │   └── tests.rs
    ├── protocol.rs
    ├── protocol/
    │   └── tests.rs
    └── state.rs
```

- `main.rs` — application entry point.
- `lib.rs` — library crate entry point.
- `server/mod.rs` — server module organization and public entry point.
- `server/listener.rs` — TCP listener, bounded client-task supervision, and incoming connection handling.
- `server/connection.rs` — individual client connection handling.
- `server/protocol.rs` — protocol framing, command recognition, and message processing.
- `server/state.rs` — shared registry of connected clients and active-client count.

## Project Goals

- Explore asynchronous networking in Rust.
- Implement TCP communication using Tokio.
- Design a custom communication protocol.
- Build a maintainable and well-tested backend application.

## Project Status

The initial TCP server, concurrent connection handling, custom application protocol, and initial unit and integration tests are implemented.

Further development is planned:

- Graceful shutdown.
- Further error handling and logging.

## License

See the [LICENSE](LICENSE) file.