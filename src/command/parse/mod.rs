mod common;
mod data;
mod replication;
mod txn;

use crate::{
    command::parsed_command::{CommandError, ParsedCommand},
    protocol::resp::value::RespValue,
};

pub fn command_from_resp(value: RespValue) -> Result<ParsedCommand, CommandError> {
    let RespValue::Array(items): RespValue = value else {
        return Err(CommandError::InvalidFormat);
    };

    if items.is_empty() {
        return Err(CommandError::InvalidFormat);
    }

    let cmd = match &items[0] {
        RespValue::BulkString(b) => b,
        _ => return Err(CommandError::InvalidFormat),
    };

    match cmd.as_slice() {
        b"PING" => data::parse_ping_command(items),
        b"ECHO" => data::parse_echo_command(items),
        b"GET" => data::parse_get_command(items),
        b"SET" => data::parse_set_command(items),
        b"RPUSH" => data::parse_rpush_command(items),
        b"LRANGE" => data::parse_lrange_command(items),
        b"LPUSH" => data::parse_lpush_command(items),
        b"LLEN" => data::parse_llen_command(items),
        b"LPOP" => data::parse_lpop_command(items),
        b"BLPOP" => data::parse_blpop_command(items),
        b"TYPE" => data::parse_type_command(items),
        b"XADD" => data::parse_xadd_command(items),
        b"XRANGE" => data::parse_xrange_command(items),
        b"XREAD" => data::parse_xread_command(items),
        b"INCR" => data::parse_incr_command(items),
        b"MULTI" => txn::parse_multi_command(items),
        b"EXEC" => txn::parse_exec_command(items),
        b"DISCARD" => txn::parse_discard_command(items),
        b"INFO" => data::parse_info_command(items),
        b"REPLCONF" => replication::parse_replconf_command(items),
        b"PSYNC" => replication::parse_psync_command(items),
        _ => Err(CommandError::UnknownCommand),
    }
}
