use crate::{
    command::{
        data::executor::execute_data_command,
        parsed_command::ParsedCommand,
        replication::executor::{execute_replication_command, ReplicationAction},
        txn::executor::execute_txn_command,
    },
    protocol::resp::value::RespValue,
    server::context::{AppContext, ConnectionContext},
};

pub struct ExecutionResult {
    pub response: RespValue,
    pub replication_action: ReplicationAction,
}

pub struct CommandExecutor;

impl CommandExecutor {
    pub async fn execute(
        parsed: ParsedCommand,
        app: &AppContext,
        conn: &mut ConnectionContext,
    ) -> ExecutionResult {
        match parsed {
            ParsedCommand::Txn(txn_command) => ExecutionResult {
                response: execute_txn_command(txn_command, app, conn).await,
                replication_action: ReplicationAction::None,
            },
            ParsedCommand::Data(data_command) => {
                if conn.is_queuing() {
                    conn.txn_queue.push_back(data_command);
                    ExecutionResult {
                        response: RespValue::SimpleString("QUEUED".to_string()),
                        replication_action: ReplicationAction::None,
                    }
                } else {
                    ExecutionResult {
                        response: execute_data_command(data_command, app).await,
                        replication_action: ReplicationAction::None,
                    }
                }
            }
            ParsedCommand::Replication(replication_command) => {
                let result = execute_replication_command(replication_command, app).await;
                ExecutionResult {
                    response: result.response,
                    replication_action: result.action,
                }
            }
        }
    }
}
