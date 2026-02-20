use crate::{
    command::{
        data::executor::execute_data_command, parse::command_from_resp,
        parsed_command::ParsedCommand,
    },
    net::resp_connection::ReadFrameError,
    protocol::resp::value::RespValue,
    replication::session::replica_session::ReplicaSession,
    server::context::AppContext,
};

pub fn spawn_replica_worker(mut session: ReplicaSession, app_ctx: AppContext) {
    tokio::spawn(async move {
        if let Err(e) = run_replica_worker(&mut session, &app_ctx).await {
            eprintln!("replica worker error: {:?}", e);
        }
    });
}

async fn run_replica_worker(
    session: &mut ReplicaSession,
    app_ctx: &AppContext,
) -> anyhow::Result<()> {
    let snapshot = session.read_one_frame().await?;
    match snapshot {
        RespValue::BulkString(_) => {}
        _ => anyhow::bail!("expected RDB bulk snapshot after FULLRESYNC"),
    }

    loop {
        match session.read_frame().await {
            Ok(Some(frame)) => apply_master_frame(frame, app_ctx).await?,
            Ok(None) => break,
            Err(ReadFrameError::Io(e)) => return Err(e.into()),
            Err(ReadFrameError::Parse(_)) => anyhow::bail!("replica worker received invalid RESP"),
        }
    }

    Ok(())
}

async fn apply_master_frame(frame: RespValue, app_ctx: &AppContext) -> anyhow::Result<()> {
    let parsed = command_from_resp(frame)
        .map_err(|_| anyhow::anyhow!("invalid replication command frame"))?;
    match parsed {
        ParsedCommand::Data(data_command) => {
            let _ = execute_data_command(data_command, app_ctx).await;
            Ok(())
        }
        ParsedCommand::Txn(_) => Ok(()),
        ParsedCommand::Replication(_) => Ok(()),
    }
}
