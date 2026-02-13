use bytes::BytesMut;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use crate::{
    command::{
        parse::command_from_resp, parsed_command::CommandError,
        replication::executor::ReplicationAction, router::CommandExecutor,
    },
    protocol::resp::{
        parser::{ParseStep, RespParser},
        value::RespValue,
    },
    replication::rdb::write_empty_rdb,
    server::context::{AppContext, ConnectionContext},
};

pub async fn handle_connection(
    mut stream: TcpStream,
    app_ctx: AppContext,
    mut conn_ctx: ConnectionContext,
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
                    let result = CommandExecutor::execute(cmd, &app_ctx, &mut conn_ctx).await;
                    let resp = result.response;
                    stream.write_all(resp.encode().as_bytes()).await?;
                    if let ReplicationAction::SendEmptyRdb = result.replication_action {
                        write_empty_rdb(&mut stream).await?;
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
                Err(_e) => {
                    anyhow::bail!("wait_response: not a valid format");
                }
            }
        }
    }
    anyhow::bail!("wait_response: not a valid format");
}
