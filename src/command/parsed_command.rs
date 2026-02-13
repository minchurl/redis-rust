use crate::command::{
    data::command::DataCommand, replication::command::ReplicationCommand, txn::command::TxnCommand,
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
