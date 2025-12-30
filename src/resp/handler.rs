use std::{collections::HashMap, sync::Arc};

use bytes::BytesMut;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::Mutex,
};

use crate::resp::{
    parser::{ParseStep, RespParser},
    value::RespValue,
};

type Db = Arc<Mutex<HashMap<Vec<u8>, Vec<u8>>>>;

pub struct ClientHandler {
    stream: TcpStream,
    parser: RespParser,
    buf: BytesMut,
    db: Db,
}

impl ClientHandler {
    pub fn new(stream: TcpStream, db: Db) -> Self {
        Self {
            stream,
            parser: RespParser::new(),
            buf: BytesMut::with_capacity(4096),
            db,
        }
    }

    pub async fn run(mut self) -> anyhow::Result<()> {
        loop {
            let n = self.stream.read_buf(&mut self.buf).await?;
            if n == 0 {
                return Ok(());
            }

            loop {
                match self.parser.step(&mut self.buf) {
                    Ok(ParseStep::Emit(RespValue::Array(elements))) => {
                        self.handle_command(elements).await?;
                    }
                    Ok(ParseStep::Emit(_)) => {
                        let _ = self.stream.write_all(b"not supported").await;
                    }
                    Ok(ParseStep::NeedMore) => break,
                    Err(e) => {
                        let msg = format!("Err Protocol error, {}", e.to_string());
                        let _ = self.stream.write_all(msg.as_bytes()).await;
                        return Ok(());
                    }
                }
            }
        }
    }
    async fn handle_command(&mut self, args: Vec<RespValue>) -> anyhow::Result<()> {
        if args.is_empty() {
            self.stream.write_all(b"-Err empty command\r\n").await?;
            return Ok(());
        }

        let cmd = match &args[0] {
            RespValue::BulkString(b) => std::str::from_utf8(b).unwrap_or("").to_ascii_uppercase(),
            _ => {
                self.stream.write_all(b"-ERR invalid command\r\n").await?;
                return Ok(());
            }
        };

        match cmd.as_str() {
            "PING" => {
                self.stream.write_all(b"+PONG\r\n").await?;
            }
            "ECHO" => {
                if args.len() != 2 {
                    self.stream
                        .write_all(b"-ERR wrong number of arguments\r\n")
                        .await?;
                } else {
                    self.write_bulk_string(&args[1]).await?;
                }
            }
            "GET" => {
                if args.len() != 2 {
                    self.stream
                        .write_all(b"-ERR wrong number of arguments\r\n")
                        .await?;
                    return Ok(());
                }
                let key = match &args[1] {
                    RespValue::BulkString(b) => b,
                    _ => {
                        self.stream.write_all(b"-ERR invalid key\r\n").await?;
                        return Ok(());
                    }
                };

                let map = self.db.lock().await;
                match map.get(key) {
                    Some(value) => {
                        let header = format!("${}\r\n", value.len());
                        self.stream.write_all(header.as_bytes()).await?;
                        self.stream.write_all(value).await?;
                        self.stream.write_all(b"\r\n").await?;
                    }
                    None => {
                        self.stream.write_all(b"$-1\r\n").await?;
                    }
                }
            }
            "SET" => {
                if args.len() != 3 {
                    self.stream
                        .write_all(b"-ERR wrong number of arguments\r\n")
                        .await?;
                    return Ok(());
                }

                let key = match &args[1] {
                    RespValue::BulkString(b) => b,
                    _ => {
                        self.stream.write_all(b"-ERR invalid key\r\n").await?;
                        return Ok(());
                    }
                };

                let value = match &args[2] {
                    RespValue::BulkString(b) => b,
                    _ => {
                        self.stream.write_all(b"-ERR invalid value\r\n").await?;
                        return Ok(());
                    }
                };

                let mut map = self.db.lock().await;
                map.insert(key.clone(), value.clone());
                self.stream.write_all(b"+OK\r\n").await?;
            }
            _ => {
                self.stream.write_all(b"-ERR unknown command\r\n").await?;
            }
        }
        Ok(())
    }

    async fn write_bulk_string(&mut self, value: &RespValue) -> anyhow::Result<()> {
        match value {
            RespValue::BulkString(bytes) => {
                let header = format!("${}\r\n", bytes.len());
                self.stream.write_all(header.as_bytes()).await?;
                self.stream.write_all(bytes).await?;
                self.stream.write_all(b"\r\n").await?;
            }
            RespValue::NullBulkString => {
                self.stream.write_all(b"$-1\r\n").await?;
            }
            _ => {
                self.stream
                    .write_all(b"-ERR invalid bulk string\r\n")
                    .await?;
            }
        }
        Ok(())
    }
}
