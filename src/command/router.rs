use crate::{
    command::{
        data::command::DataCommand, data::executor::execute_data_command,
        parsed_command::ParsedCommand, replication::executor::execute_replication_command,
        txn::executor::execute_txn_command,
    },
    protocol::resp::value::RespValue,
    server::context::{AppContext, ConnectionContext},
};

pub struct ExecutionResult {
    pub response: RespValue,
}

pub async fn execute_command(
    parsed: ParsedCommand,
    app: &AppContext,
    conn: &mut ConnectionContext,
) -> ExecutionResult {
    match parsed {
        ParsedCommand::Txn(txn_command) => ExecutionResult {
            response: execute_txn_command(txn_command, app, conn).await,
        },
        ParsedCommand::Data(data_command) => {
            if conn.is_queuing() {
                conn.txn_queue.push_back(data_command);
                ExecutionResult {
                    response: RespValue::SimpleString("QUEUED".to_string()),
                }
            } else {
                let replication_payload = data_command.to_replication_frame_bytes();
                ExecutionResult {
                    response: {
                        let response = execute_data_command(data_command, app).await;
                        if let (Some(payload), Some(master_workers)) =
                            (replication_payload, &app.master_workers)
                        {
                            if app.is_master().await && is_write_success(&response) {
                                master_workers.broadcast(payload).await;
                            }
                        }
                        response
                    },
                }
            }
        }
        ParsedCommand::Replication(replication_command) => ExecutionResult {
            response: execute_replication_command(replication_command, app).await,
        },
    }
}

fn is_write_success(response: &RespValue) -> bool {
    matches!(response, RespValue::SimpleString(v) if v == "OK")
}
