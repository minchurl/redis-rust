use bytes::BytesMut;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use crate::resp::{
    parser::{ParseStep, RespParser},
    value::RespValue,
};

pub async fn handle_client(mut stream: TcpStream) -> anyhow::Result<()> {
    let mut parser = RespParser::new();
    let mut buf = BytesMut::with_capacity(4096);

    loop {
        let n = stream.read_buf(&mut buf).await?;
        if n == 0 {
            return Ok(());
        }

        loop {
            match parser.step(&mut buf) {
                Ok(ParseStep::Emit(value)) => {
                    handle_resp_value(value, &mut stream).await?;
                }
                Ok(ParseStep::NeedMore) => {
                    break;
                }
                Err(e) => {
                    let msg = format!("Err Protocol error, {}", e.to_string());
                    let _ = stream.write_all(msg.as_bytes()).await;
                    return Ok(());
                }
            }
        }
    }
}

async fn handle_resp_value(value: RespValue, stream: &mut TcpStream) -> anyhow::Result<()> {
    match value {
        RespValue::SimpleString(ref s) if s == "PING" => {
            stream.write_all(b"+PONG\r\n").await?;
        }
        RespValue::BulkString(s) if s == b"PING" => {
            stream.write_all(b"+PONG\r\n").await?;
        }
        RespValue::Array(items) => match items.as_slice() {
            [RespValue::BulkString(cmd), RespValue::BulkString(arg)] if cmd == b"ECHO" => {
                stream.write_all(b"$").await?;
                stream.write_all(arg.len().to_string().as_bytes()).await?;
                stream.write_all(b"\r\n").await?;
                stream.write_all(arg).await?;
                stream.write_all(b"\r\n").await?;
            }
            [RespValue::BulkString(cmd)] if cmd == b"PING" => {
                stream.write_all(b"+PONG\r\n").await?;
            }
            _ => todo!(),
        },
        _ => {
            todo!()
        }
    }

    Ok(())
}
