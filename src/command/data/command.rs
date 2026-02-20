use std::time::Duration;

use tokio::time::Instant;

use crate::storage::model::stream_types::{StreamId, XreadStreamId};

pub enum DataCommand {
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
    Info {
        replication: bool,
    },
}

pub enum SetTtlAction {
    Keep,
    Set(Instant),
    Clear,
}

impl DataCommand {
    pub fn to_replication_frame_bytes(&self) -> Option<Vec<u8>> {
        match self {
            DataCommand::Set {
                key,
                value,
                ttl_action,
            } => {
                let mut parts: Vec<&[u8]> = vec![b"SET", key.as_slice(), value.as_slice()];
                let ttl_ms_buf;
                match ttl_action {
                    SetTtlAction::Clear => {}
                    SetTtlAction::Keep => {
                        parts.push(b"KEEPTTL");
                    }
                    SetTtlAction::Set(expire_at) => {
                        let ttl_ms = expire_at
                            .checked_duration_since(Instant::now())
                            .unwrap_or_default()
                            .as_millis()
                            .to_string();
                        ttl_ms_buf = ttl_ms.into_bytes();
                        parts.push(b"PX");
                        parts.push(ttl_ms_buf.as_slice());
                    }
                }
                Some(Self::encode_resp_bulk_array_bytes(&parts))
            }
            // TODO: support other write commands (INCR, RPUSH, LPUSH, XADD, etc).
            _ => None,
        }
    }

    fn encode_resp_bulk_array_bytes(parts: &[&[u8]]) -> Vec<u8> {
        let mut out = Vec::with_capacity(64);
        out.extend_from_slice(format!("*{}\r\n", parts.len()).as_bytes());
        for part in parts {
            out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
            out.extend_from_slice(part);
            out.extend_from_slice(b"\r\n");
        }
        out
    }
}
