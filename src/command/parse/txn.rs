use crate::{
    command::{
        parsed_command::{CommandError, ParsedCommand},
        txn::command::TxnCommand,
    },
    protocol::resp::value::RespValue,
};

pub(super) fn parse_multi_command(items: Vec<RespValue>) -> Result<ParsedCommand, CommandError> {
    if items.len() != 1 {
        return Err(CommandError::InvalidFormat);
    }
    Ok(ParsedCommand::Txn(TxnCommand::Multi))
}

pub(super) fn parse_exec_command(items: Vec<RespValue>) -> Result<ParsedCommand, CommandError> {
    if items.len() != 1 {
        return Err(CommandError::InvalidFormat);
    }
    Ok(ParsedCommand::Txn(TxnCommand::Exec))
}

pub(super) fn parse_discard_command(items: Vec<RespValue>) -> Result<ParsedCommand, CommandError> {
    if items.len() != 1 {
        return Err(CommandError::InvalidFormat);
    }
    Ok(ParsedCommand::Txn(TxnCommand::Discard))
}
