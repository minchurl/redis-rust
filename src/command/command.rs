use std::time::Duration;

use tokio::time::Instant;

use crate::{
    command::{data_command::DataCommand, txn_command::TxnCommand},
    protocol::resp::value::RespValue,
    server::context::ServerContext,
};

pub enum Command {
    Txn(TxnCommand),
    Data(DataCommand),
}

impl Command {
    pub async fn execute(self, ctx: &mut ServerContext) -> RespValue {
        match self {
            Command::Txn(txn_command) => txn_command.execute(ctx).await,
            Command::Data(data_command) => {
                if ctx.is_queuing() {
                    ctx.txn_queue.push_back(data_command);
                    RespValue::SimpleString("QUEUED".to_string())
                } else {
                    data_command.execute(&ctx.db).await
                }
            }
        }
    }
}

pub enum CommandError {
    InvalidFormat,
    UnknownCommand,
    NotSupported,
}
