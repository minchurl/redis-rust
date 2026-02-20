use crate::{
    command::replication::command::ReplicationCommand, protocol::resp::value::RespValue,
    replication::manager::ReplicationRole, server::context::AppContext,
};

pub async fn execute_replication_command(
    command: ReplicationCommand,
    app: &AppContext,
) -> RespValue {
    match command {
        ReplicationCommand::ReplConf { key, value } => {
            let _ = (key, value);
            RespValue::SimpleString("OK".to_string())
        }
        ReplicationCommand::Psync { replid, offset } => {
            let _ = (replid, offset);
            match app.replication.role().await {
                ReplicationRole::Master(master_state) => RespValue::SimpleString(format!(
                    "FULLRESYNC {} {}",
                    master_state.replid, master_state.repl_offset
                )),
                ReplicationRole::Replica(_) => RespValue::SimpleError("ERR not master".to_string()),
            }
        }
    }
}
