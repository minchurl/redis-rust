use crate::{
    command::replication::command::ReplicationCommand, protocol::resp::value::RespValue,
    replication::manager::ReplicationRole, server::context::AppContext,
};

pub enum ReplicationAction {
    None,
    SendEmptyRdb,
}

pub struct ReplicationResult {
    pub response: RespValue,
    pub action: ReplicationAction,
}

pub async fn execute_replication_command(
    command: ReplicationCommand,
    app: &AppContext,
) -> ReplicationResult {
    match command {
        ReplicationCommand::ReplConf { key, value } => {
            let _ = (key, value);
            ReplicationResult {
                response: RespValue::SimpleString("OK".to_string()),
                action: ReplicationAction::None,
            }
        }
        ReplicationCommand::Psync { replid, offset } => {
            let _ = (replid, offset);
            match app.replication.role().await {
                ReplicationRole::Master(master_state) => ReplicationResult {
                    response: RespValue::SimpleString(format!(
                        "FULLRESYNC {} {}",
                        master_state.replid, master_state.repl_offset
                    )),
                    action: ReplicationAction::SendEmptyRdb,
                },
                ReplicationRole::Replica(_) => ReplicationResult {
                    response: RespValue::SimpleError("ERR not master".to_string()),
                    action: ReplicationAction::None,
                },
            }
        }
    }
}
