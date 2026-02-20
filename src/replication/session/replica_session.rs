use tokio::net::TcpStream;

use crate::net::resp_connection::{ReadFrameError, RespConnection};
use crate::protocol::resp::value::RespValue;

pub struct FullResyncInfo {
    pub replid: String,
    pub offset: u64,
}

pub struct ReplicaSession {
    conn: RespConnection,
}

impl ReplicaSession {
    pub async fn connect(master_host: &str, master_port: u16) -> anyhow::Result<Self> {
        let addr = format!("{}:{}", master_host, master_port);
        let stream = TcpStream::connect(addr).await?;
        Ok(Self {
            conn: RespConnection::new(stream),
        })
    }

    pub fn into_stream(self) -> TcpStream {
        self.conn.into_stream()
    }

    pub async fn read_frame(&mut self) -> Result<Option<RespValue>, ReadFrameError> {
        self.conn.read_frame().await
    }

    pub async fn read_one_frame(&mut self) -> anyhow::Result<RespValue> {
        self.conn.read_one_frame().await
    }

    pub async fn read_rdb_payload(&mut self) -> anyhow::Result<Vec<u8>> {
        let header = self.conn.read_crlf_line().await?;
        if header.first().copied() != Some(b'$') {
            anyhow::bail!("invalid RDB header");
        }
        let len = std::str::from_utf8(&header[1..])?.parse::<usize>()?;
        self.conn.read_exact_raw_bytes(len).await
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

    async fn send_ping(&mut self) -> anyhow::Result<()> {
        self.conn.send_command(&[b"PING"]).await
    }

    async fn send_replconf_listening_port(&mut self, listening_port: u16) -> anyhow::Result<()> {
        let port = listening_port.to_string();
        self.conn
            .send_command(&[b"REPLCONF", b"listening-port", port.as_bytes()])
            .await
    }

    async fn send_replconf_capabilities(&mut self) -> anyhow::Result<()> {
        self.conn
            .send_command(&[b"REPLCONF", b"capa", b"psync2"])
            .await
    }

    async fn send_psync_unknown(&mut self) -> anyhow::Result<()> {
        self.conn.send_command(&[b"PSYNC", b"?", b"-1"]).await
    }

    async fn wait_simple_string(&mut self, expected: &str) -> anyhow::Result<()> {
        let res = self.conn.read_one_frame().await?;
        if let RespValue::SimpleString(v) = res {
            if v == expected {
                return Ok(());
            }
        }
        anyhow::bail!("replica connection closed while waiting for {}", expected);
    }

    async fn wait_fullresync(&mut self) -> anyhow::Result<FullResyncInfo> {
        let res = self.conn.read_one_frame().await?;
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
) -> anyhow::Result<(ReplicaSession, FullResyncInfo)> {
    let mut session = ReplicaSession::connect(master_host, master_port).await?;
    let fullresync = session.handshake(listening_port).await?;
    Ok((session, fullresync))
}
