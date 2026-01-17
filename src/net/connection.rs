use bytes::BytesMut;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use crate::{
    command::{
        command::{Command, CommandError},
        from_resp::command_from_resp,
        replication_command::ReplicationCommand,
    },
    protocol::resp::{
        parser::{ParseStep, RespParser},
        value::RespValue,
    },
    replication::rdb::write_empty_rdb,
    server::context::ServerContext,
};

pub async fn handle_connection(
    mut stream: TcpStream,
    mut ctx: ServerContext,
) -> anyhow::Result<()> {
    let mut parser = RespParser::new();
    let mut buf = BytesMut::with_capacity(4096);

    loop {
        let n = stream.read_buf(&mut buf).await?;
        if n == 0 {
            break;
        }

        loop {
            match parser.step(&mut buf) {
                Ok(ParseStep::Emit(value)) => {
                    let cmd = match command_from_resp(value) {
                        Ok(c) => c,
                        Err(e) => {
                            match e {
                                CommandError::InvalidFormat => {
                                    stream.write_all(b"-ERR invalid command\r\n").await?;
                                }
                                CommandError::NotSupported => {
                                    stream.write_all(b"-ERR not supported command\r\n").await?;
                                }
                                CommandError::UnknownCommand => {
                                    stream.write_all(b"-ERR unknown command\r\n").await?;
                                }
                            };
                            continue;
                        }
                    };
                    let needs_rdb =
                        matches!(cmd, Command::Replication(ReplicationCommand::Psync { .. }));
                    let resp = cmd.execute(&mut ctx).await;
                    stream.write_all(resp.encode().as_bytes()).await?;
                    if needs_rdb {
                        if let RespValue::SimpleString(v) = &resp {
                            if v.starts_with("FULLRESYNC ") {
                                write_empty_rdb(&mut stream).await?;
                            }
                        }
                    }
                }
                Ok(ParseStep::NeedMore) => break,
                Err(e) => {
                    let msg = format!("Err Protocol error, {}", e.to_string());
                    let _ = stream.write_all(msg.as_bytes()).await;
                    return Ok(());
                }
            }
        }
    }
    Ok(())
}

pub async fn wait_response(stream: &mut TcpStream) -> anyhow::Result<RespValue> {
    let mut parser = RespParser::new();
    let mut buf = BytesMut::with_capacity(4096);

    loop {
        let n = stream.read_buf(&mut buf).await?;
        if n == 0 {
            break;
        }

        loop {
            match parser.step(&mut buf) {
                Ok(ParseStep::Emit(value)) => {
                    return Ok(value);
                }
                Ok(ParseStep::NeedMore) => break,
                Err(e) => {
                    anyhow::bail!("wait_response: not a valid format");
                }
            }
        }
    }
    anyhow::bail!("wait_response: not a valid format");
}
