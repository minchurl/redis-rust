use std::time::Duration;

use tokio::time::Instant;

use crate::{protocol::resp::value::RespValue, storage::core::stream::StreamEntryId};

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
    Rpush {
        key: Vec<u8>,
        elements: Vec<Vec<u8>>,
    },
    Lrange {
        key: Vec<u8>,
        start: i64,
        stop: i64,
    },
    Lpush {
        key: Vec<u8>,
        elements: Vec<Vec<u8>>,
    },
    Llen {
        key: Vec<u8>,
    },
    Lpop {
        key: Vec<u8>,
        count: i64,
    },
    Blpop {
        key: Vec<u8>,
        timeout: Option<Duration>,
    },
    Type {
        key: Vec<u8>,
    },
    Xadd {
        key: Vec<u8>,
        ms: Option<u64>,
        seq: Option<u64>,
        fields: Vec<(Vec<u8>, Vec<u8>)>,
    },
    Xrange {
        key: Vec<u8>,
        start_ms: u64,
        start_seq: u64,
        end_ms: u64,
        end_seq: u64,
    },
    Xread {
        streams: Vec<(Vec<u8>, StreamEntryId)>,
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
