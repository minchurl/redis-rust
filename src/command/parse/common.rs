use crate::{command::parsed_command::CommandError, protocol::resp::value::RespValue};

pub(super) fn bulk(v: &RespValue) -> Result<Vec<u8>, CommandError> {
    match v {
        RespValue::BulkString(b) => Ok(b.clone()),
        _ => Err(CommandError::InvalidFormat),
    }
}
