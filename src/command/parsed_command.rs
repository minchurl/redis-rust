use crate::{
    command::{
        data::command::DataCommand, replication::command::ReplicationCommand,
        txn::command::TxnCommand,
    },
    protocol::resp::value::RespValue,
};

pub enum ParsedCommand {
    Txn(TxnCommand),
    Data(DataCommand),
    Replication(ReplicationCommand),
}

pub enum CommandError {
    InvalidFormat,
    UnknownCommand,
    NotSupported,
}

impl CommandError {
    pub fn to_resp(&self) -> RespValue {
        match self {
            CommandError::InvalidFormat => RespValue::SimpleError("invalid command".to_string()),
            CommandError::UnknownCommand => RespValue::SimpleError("unknown command".to_string()),
            CommandError::NotSupported => {
                RespValue::SimpleError("not supported command".to_string())
            }
        }
    }
}
