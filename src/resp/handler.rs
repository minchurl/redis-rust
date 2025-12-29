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

async fn handle_command(args: Vec<RespValue>, stream: &mut TcpStream) -> anyhow::Result<()> {
    if args.is_empty() {
        stream.write_all(b"-Err empty command\r\n").await?;
        return Ok(());
    }

    let cmd = match &args[0] {
        RespValue::BulkString(b) => std::str::from_utf8(b).unwrap_or("").to_ascii_uppercase(),
        _ => {
            stream.write_all(b"-ERR invalid command\r\n").await?;
            return Ok(());
        }
    };

    match cmd.as_str() {
        "PING" => {
            stream.write_all(b"+PONG\r\n").await?;
        }
        "ECHO" => {
            if args.len() != 2 {
                stream
                    .write_all(b"-ERR wrong number of arguments\r\n")
                    .await?;
            } else {
                write_bulk_string(stream, &args[1]).await?;
            }
        }
        _ => {
            stream.write_all(b"-ERR unknown command\r\n").await?;
        }
    }
    Ok(())
}

async fn handle_resp_value(value: RespValue, stream: &mut TcpStream) -> anyhow::Result<()> {
    match value {
        RespValue::Array(elements) => handle_command(elements, stream).await,
        _ => {
            stream.write_all(b"-ERR invalid command\r\n").await?;
            Ok(())
        }
    }
}

async fn write_bulk_string(stream: &mut TcpStream, value: &RespValue) -> anyhow::Result<()> {
    match value {
        RespValue::BulkString(bytes) => {
            let header = format!("${}\r\n", bytes.len());
            stream.write_all(header.as_bytes()).await?;
            stream.write_all(bytes).await?;
            stream.write_all(b"\r\n").await?;
        }
        RespValue::NullBulkString => {
            stream.write_all(b"$-1\r\n").await?;
        }
        _ => {
            stream.write_all(b"-ERR invalid bulk string\r\n").await?;
        }
    }
    Ok(())
}
