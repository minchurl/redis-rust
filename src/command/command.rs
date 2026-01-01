use tokio::time::Instant;

use crate::protocol::resp::value::RespValue;

pub enum Command {
    Ping,
    Echo {
        s: Vec<u8>,
    },
    Get {
        key: Vec<u8>,
    },
    Set {
        key: Vec<u8>,
        value: Vec<u8>,
        ttl_action: SetTtlAction,
    },
}

pub enum SetTtlAction {
    Keep,
    Set(Instant),
    Clear,
}

pub enum CommandError {
    InvalidFormat,
    UnknownCommand,
    NotSupported,
}
