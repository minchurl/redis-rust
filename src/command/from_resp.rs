use crate::{
    command::command::{Command, CommandError},
    protocol::resp::value::RespValue,
};

pub fn command_from_resp(value: RespValue) -> Result<Command, CommandError> {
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
        b"PING" => {
            if items.len() != 1 {
                return Err(CommandError::InvalidFormat);
            }
            Ok(Command::Ping)
        }
        b"ECHO" => {
            if items.len() != 2 {
                return Err(CommandError::InvalidFormat);
            }
            let s = bulk(&items[1])?;
            Ok(Command::Echo { s })
        }
        b"GET" => {
            if items.len() != 2 {
                return Err(CommandError::InvalidFormat);
            }
            let key = bulk(&items[1])?;
            Ok(Command::Get { key })
        }
        b"SET" => {
            if items.len() != 3 {
                return Err(CommandError::InvalidFormat);
            }
            let key = bulk(&items[1])?;
            let value = bulk(&items[2])?;
            Ok(Command::Set { key, value })
        }
        _ => Err(CommandError::UnknownCommand),
    }
}

fn bulk(v: &RespValue) -> Result<Vec<u8>, CommandError> {
    match v {
        RespValue::BulkString(b) => Ok(b.clone()),
        _ => Err(CommandError::InvalidFormat),
    }
}
