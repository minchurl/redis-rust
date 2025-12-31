use crate::protocol::resp::value::RespValue;

pub enum Command {
    Ping,
    Echo { s: Vec<u8> },
    Get { key: Vec<u8> },
    Set { key: Vec<u8>, value: Vec<u8> },
}

pub enum CommandError {
    InvalidFormat,
    UnknownCommand,
}
