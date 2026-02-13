use crate::{
    command::{data::executor::execute_data_command, txn::command::TxnCommand},
    protocol::resp::value::RespValue,
    server::context::{AppContext, ConnectionContext, TxnState},
};

pub async fn execute_txn_command(
    command: TxnCommand,
    app: &AppContext,
    conn: &mut ConnectionContext,
) -> RespValue {
    match (command, conn.txn_state) {
        (TxnCommand::Multi, TxnState::None) => {
            conn.txn_state = TxnState::Queuing;
            RespValue::SimpleString("OK".into())
        }
        (TxnCommand::Exec, TxnState::Queuing) => {
            conn.txn_state = TxnState::None;
            let mut exec_res: Vec<RespValue> = Vec::new();
            while let Some(queued_cmd) = conn.txn_queue.pop_front() {
                exec_res.push(execute_data_command(queued_cmd, app).await);
            }
            RespValue::Array(exec_res)
        }
        (TxnCommand::Exec, TxnState::None) => {
            RespValue::SimpleError("ERR EXEC without MULTI".to_string())
        }
        (TxnCommand::Discard, TxnState::Queuing) => {
            conn.txn_state = TxnState::None;
            conn.txn_queue.clear();
            RespValue::SimpleString("OK".into())
        }
        (TxnCommand::Discard, TxnState::None) => {
            RespValue::SimpleError("ERR DISCARD without MULTI".to_string())
        }
        (TxnCommand::Multi, TxnState::Queuing) => {
            RespValue::SimpleError("ERR MULTI calls can not be nested".to_string())
        }
    }
}
