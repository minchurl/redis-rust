use tokio::net::TcpStream;

use crate::net::resp_connection::{ReadFrameError, RespConnection};

pub struct MasterSession {
    conn: RespConnection,
}

impl MasterSession {
    pub fn from_stream(stream: TcpStream) -> Self {
        Self {
            conn: RespConnection::new(stream),
        }
    }

    pub async fn read_frame(
        &mut self,
    ) -> Result<Option<crate::protocol::resp::value::RespValue>, ReadFrameError> {
        self.conn.read_frame().await
    }

    pub async fn write_bytes(&mut self, bytes: &[u8]) -> anyhow::Result<()> {
        self.conn.write_bytes(bytes).await
    }
}
