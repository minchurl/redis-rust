use crate::{
    protocol::resp::value::RespValue,
    server::context::{ServerContext, TxnState},
};

pub enum TxnCommand {
    Multi,
    Exec,
    Discard,
}

impl TxnCommand {
    pub async fn execute(self, ctx: &mut ServerContext) -> RespValue {
        match (self, ctx.txn_state) {
            (TxnCommand::Multi, TxnState::None) => {
                ctx.txn_state = TxnState::Queuing;
                RespValue::SimpleString("OK".into())
            }
            (TxnCommand::Exec, TxnState::Queuing) => {
                ctx.txn_state = TxnState::None;
                let mut exec_res: Vec<RespValue> = Vec::new();
                while let Some(queued_cmd) = ctx.txn_queue.pop_front() {
                    exec_res.push(queued_cmd.execute(&ctx.db).await);
                }
                RespValue::Array(exec_res)
            }
            (TxnCommand::Exec, TxnState::None) => {
                RespValue::SimpleError("ERR EXEC without MULTI".to_string())
            }
            (TxnCommand::Discard, TxnState::Queuing) => {
                ctx.txn_state = TxnState::None;
                ctx.txn_queue.clear();
                RespValue::SimpleString("OK".into())
            }
            (TxnCommand::Discard, TxnState::None) => {
                RespValue::SimpleError("ERR DISCARD without MULTI".to_string())
            }
            (_cmd, _state) => {
                todo!()
            }
        }
    }
}
