use crate::{
    command::{
        parsed_command::{CommandError, ParsedCommand},
        replication::command::ReplicationCommand,
    },
    protocol::resp::value::RespValue,
};

use super::common::bulk;

pub(super) fn parse_replconf_command(items: Vec<RespValue>) -> Result<ParsedCommand, CommandError> {
    if items.len() != 3 {
        return Err(CommandError::InvalidFormat);
    }
    let key = bulk(&items[1])?;
    let value = bulk(&items[2])?;
    Ok(ParsedCommand::Replication(ReplicationCommand::ReplConf {
        key,
        value,
    }))
}

pub(super) fn parse_psync_command(items: Vec<RespValue>) -> Result<ParsedCommand, CommandError> {
    if items.len() != 3 {
        return Err(CommandError::InvalidFormat);
    }
    let replid = bulk(&items[1])?;
    let offset_bytes = bulk(&items[2])?;
    let offset = std::str::from_utf8(&offset_bytes)
        .map_err(|_| CommandError::InvalidFormat)?
        .parse::<i64>()
        .map_err(|_| CommandError::InvalidFormat)?;
    Ok(ParsedCommand::Replication(ReplicationCommand::Psync {
        replid,
        offset,
    }))
}
