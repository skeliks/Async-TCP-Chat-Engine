use async_tcp_chat_engine::server;
use tokio::io;

#[tokio::main]
async fn main() -> io::Result<()> {
    server::run().await
}
