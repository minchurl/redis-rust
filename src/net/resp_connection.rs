use bytes::BytesMut;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use crate::protocol::resp::{
    error::ParseError,
    parser::{ParseStep, RespParser},
    value::RespValue,
};

pub struct RespConnection {
    stream: TcpStream,
    parser: RespParser,
    buf: BytesMut,
}

#[derive(Debug)]
pub enum ReadFrameError {
    Io(std::io::Error),
    Parse(ParseError),
}

impl From<std::io::Error> for ReadFrameError {
    fn from(value: std::io::Error) -> Self {
        ReadFrameError::Io(value)
    }
}

impl RespConnection {
    pub fn new(stream: TcpStream) -> Self {
        Self {
            stream,
            parser: RespParser::new(),
            buf: BytesMut::with_capacity(4096),
        }
    }

    pub fn stream_mut(&mut self) -> &mut TcpStream {
        &mut self.stream
    }

    pub fn into_stream(self) -> TcpStream {
        self.stream
    }

    pub async fn read_frame(&mut self) -> Result<Option<RespValue>, ReadFrameError> {
        loop {
            match self.parser.step(&mut self.buf) {
                Ok(ParseStep::Emit(value)) => return Ok(Some(value)),
                Ok(ParseStep::NeedMore) => {
                    let n = self.stream.read_buf(&mut self.buf).await?;
                    if n == 0 {
                        return Ok(None);
                    }
                }
                Err(e) => return Err(ReadFrameError::Parse(e)),
            }
        }
    }

    pub async fn write_resp(&mut self, value: &RespValue) -> anyhow::Result<()> {
        self.stream.write_all(value.encode().as_bytes()).await?;
        Ok(())
    }

    pub async fn write_bytes(&mut self, data: &[u8]) -> anyhow::Result<()> {
        self.stream.write_all(data).await?;
        Ok(())
    }

    pub async fn read_one_frame(&mut self) -> anyhow::Result<RespValue> {
        match self.read_frame().await {
            Ok(Some(v)) => Ok(v),
            Ok(None) => anyhow::bail!("connection closed while waiting frame"),
            Err(ReadFrameError::Io(e)) => Err(e.into()),
            Err(ReadFrameError::Parse(_e)) => anyhow::bail!("not a valid format"),
        }
    }

    pub async fn send_command(&mut self, parts: &[&[u8]]) -> anyhow::Result<()> {
        let encoded = Self::encode_bulk_array(parts);
        self.write_bytes(&encoded).await
    }

    fn encode_bulk_array(parts: &[&[u8]]) -> Vec<u8> {
        let values: Vec<RespValue> = parts
            .iter()
            .map(|part| RespValue::BulkString(part.to_vec()))
            .collect();
        RespValue::Array(values).encode().into_bytes()
    }
}
