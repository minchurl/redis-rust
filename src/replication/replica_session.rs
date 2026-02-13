use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

use crate::net::connection::wait_response;
use crate::protocol::resp::value::RespValue;

pub struct FullResyncInfo {
    pub replid: String,
    pub offset: u64,
}

pub struct ReplicaSession {
    stream: TcpStream,
}

impl ReplicaSession {
    pub async fn connect(master_host: &str, master_port: u16) -> anyhow::Result<Self> {
        let addr = format!("{}:{}", master_host, master_port);
        let stream = TcpStream::connect(addr).await?;
        Ok(Self { stream })
    }

    pub async fn handshake(&mut self, listening_port: u16) -> anyhow::Result<FullResyncInfo> {
        self.send_ping().await?;
        self.wait_simple_string("PONG").await?;

        self.send_replconf_listening_port(listening_port).await?;
        self.wait_simple_string("OK").await?;

        self.send_replconf_capabilities().await?;
        self.wait_simple_string("OK").await?;

        self.send_psync_unknown().await?;
        self.wait_fullresync().await
    }

    pub fn into_stream(self) -> TcpStream {
        self.stream
    }

    async fn send_ping(&mut self) -> anyhow::Result<()> {
        self.send_command(&[b"PING"]).await
    }

    async fn send_replconf_listening_port(&mut self, listening_port: u16) -> anyhow::Result<()> {
        let port = listening_port.to_string();
        self.send_command(&[b"REPLCONF", b"listening-port", port.as_bytes()])
            .await
    }

    async fn send_replconf_capabilities(&mut self) -> anyhow::Result<()> {
        self.send_command(&[b"REPLCONF", b"capa", b"psync2"]).await
    }

    async fn send_psync_unknown(&mut self) -> anyhow::Result<()> {
        self.send_command(&[b"PSYNC", b"?", b"-1"]).await
    }

    async fn send_command(&mut self, parts: &[&[u8]]) -> anyhow::Result<()> {
        let encoded = encode_bulk_array(parts);
        self.stream.write_all(&encoded).await?;
        Ok(())
    }

    async fn wait_simple_string(&mut self, expected: &str) -> anyhow::Result<()> {
        let res = wait_response(&mut self.stream).await?;
        if let RespValue::SimpleString(v) = res {
            if v == expected {
                return Ok(());
            }
        }
        anyhow::bail!("replica connection closed while waiting for {}", expected);
    }

    async fn wait_fullresync(&mut self) -> anyhow::Result<FullResyncInfo> {
        let res = wait_response(&mut self.stream).await?;
        let RespValue::SimpleString(v) = res else {
            anyhow::bail!("expected FULLRESYNC simple string");
        };

        let mut parts = v.split_whitespace();
        match (parts.next(), parts.next(), parts.next(), parts.next()) {
            (Some("FULLRESYNC"), Some(replid), Some(offset), None) => Ok(FullResyncInfo {
                replid: replid.to_string(),
                offset: offset.parse()?,
            }),
            _ => anyhow::bail!("invalid FULLRESYNC response: {}", v),
        }
    }
}

pub async fn replica_send_handshake(
    master_host: &str,
    master_port: u16,
    listening_port: u16,
) -> anyhow::Result<()> {
    let mut session = ReplicaSession::connect(master_host, master_port).await?;
    let fullresync = session.handshake(listening_port).await?;
    let _ = (fullresync.replid, fullresync.offset);
    Ok(())
}

fn encode_bulk_array(parts: &[&[u8]]) -> Vec<u8> {
    let values: Vec<RespValue> = parts
        .iter()
        .map(|part| RespValue::BulkString(part.to_vec()))
        .collect();
    RespValue::Array(values).encode().into_bytes()
}
