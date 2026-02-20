use tokio::net::TcpStream;

use crate::{
    command::{
        parse::command_from_resp, parsed_command::ParsedCommand,
        replication::command::ReplicationCommand, router::execute_command,
    },
    net::resp_connection::{ReadFrameError, RespConnection},
    replication::{rdb::write_empty_rdb, worker::master_worker::spawn_master_worker},
    server::context::{AppContext, ConnectionContext},
};

pub async fn handle_connection(
    stream: TcpStream,
    app_ctx: AppContext,
    mut conn_ctx: ConnectionContext,
) -> anyhow::Result<()> {
    let mut connection = RespConnection::new(stream);

    loop {
        match connection.read_frame().await {
            Ok(Some(value)) => {
                let cmd = match command_from_resp(value) {
                    Ok(c) => c,
                    Err(e) => {
                        connection.write_resp(&e.to_resp()).await?;
                        continue;
                    }
                };
                let is_psync = matches!(
                    &cmd,
                    ParsedCommand::Replication(ReplicationCommand::Psync { .. })
                );

                let result = execute_command(cmd, &app_ctx, &mut conn_ctx).await;
                connection.write_resp(&result.response).await?;
                if is_psync {
                    let sent_fullresync = matches!(
                        &result.response,
                        crate::protocol::resp::value::RespValue::SimpleString(v) if v.starts_with("FULLRESYNC ")
                    );
                    if sent_fullresync {
                        write_empty_rdb(connection.stream_mut()).await?;
                    }
                    if let Some(registry) = &app_ctx.master_workers {
                        let stream = connection.into_stream();
                        spawn_master_worker(stream, registry.clone()).await?;
                        return Ok(());
                    }
                }
            }
            Ok(None) => break,
            Err(ReadFrameError::Io(e)) => return Err(e.into()),
            Err(ReadFrameError::Parse(e)) => {
                let msg = format!("Err Protocol error, {}", e.to_string());
                connection.write_bytes(msg.as_bytes()).await?;
                return Ok(());
            }
        }
    }
    Ok(())
}
