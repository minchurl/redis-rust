use std::time::Duration;

use tokio::time::Instant;

use crate::{
    protocol::resp::value::RespValue,
    storage::model::stream_types::{StreamId, XreadStreamId},
};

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
        start_id: StreamId,
        end_id: StreamId,
    },
    Xread {
        streams: Vec<(Vec<u8>, XreadStreamId)>,
        block_ms: Option<Duration>,
    },
    Incr {
        key: Vec<u8>,
    },
    Multi,
    Exec,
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
