use tokio::net::TcpStream;

pub struct MasterSession {
    stream: TcpStream,
}
