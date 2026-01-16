use std::time::Duration;

use tokio::time::Instant;

use crate::{
    protocol::resp::value::RespValue,
    server::context::{ReplicationRole, ServerContext},
    storage::{
        engine::MemoryStore,
        model::{
            error::EngineError,
            outcome::{BlpopOutcome, GetOutcome, PopOutcome, XrangeOutcome, XreadOutcome},
            stream_types::{StreamId, StreamReadItem, XreadStreamId},
            types::RedisType,
        },
    },
};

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
    pub async fn execute(self, ctx: &ServerContext) -> RespValue {
        let db = &ctx.db;
        let res: Result<RespValue, EngineError> = match self {
            DataCommand::Ping => Ok(RespValue::SimpleString("PONG".into())),
            DataCommand::Echo { s } => Ok(RespValue::BulkString(s)),
            DataCommand::Get { key } => db.kv_get(&key).await.map(|outcome| match outcome {
                GetOutcome::Hit(v) => RespValue::BulkString(v),
                GetOutcome::Miss => RespValue::NullBulkString,
            }),
            DataCommand::Set {
                key,
                value,
                ttl_action,
            } => match ttl_action {
                SetTtlAction::Keep => db
                    .kv_set_keep_ex(&key, value)
                    .await
                    .map(|_| RespValue::SimpleString("OK".into())),
                SetTtlAction::Set(expire_at) => db
                    .kv_set_ex(&key, value, expire_at)
                    .await
                    .map(|_| RespValue::SimpleString("OK".into())),
                SetTtlAction::Clear => db
                    .kv_set(&key, value)
                    .await
                    .map(|_| RespValue::SimpleString("OK".into())),
            },
            DataCommand::Rpush { key, elements } => db
                .list_rpush(&key, elements)
                .await
                .map(|outcome| RespValue::Integer(outcome.len as i64)),
            DataCommand::Lrange { key, start, stop } => {
                db.list_lrange(&key, start, stop).await.map(|outcome| {
                    RespValue::Array(
                        outcome
                            .items
                            .into_iter()
                            .map(RespValue::BulkString)
                            .collect(),
                    )
                })
            }
            DataCommand::Lpush { key, elements } => db
                .list_lpush(&key, elements)
                .await
                .map(|outcome| RespValue::Integer(outcome.len as i64)),
            DataCommand::Llen { key } => db
                .list_llen(&key)
                .await
                .map(|outcome| RespValue::Integer(outcome.len as i64)),
            DataCommand::Lpop { key, count } => {
                db.list_lpop(&key, count)
                    .await
                    .map(|outcome| match outcome {
                        PopOutcome::Empty => RespValue::NullBulkString,
                        PopOutcome::Items(items) => {
                            if items.len() == 1 {
                                RespValue::BulkString(items[0].clone())
                            } else {
                                RespValue::Array(
                                    items.into_iter().map(RespValue::BulkString).collect(),
                                )
                            }
                        }
                    })
            }
            DataCommand::Blpop { key, timeout } => {
                db.list_blpop(&key, timeout)
                    .await
                    .map(|outcome| match outcome {
                        BlpopOutcome::Timeout => RespValue::NullArray,
                        BlpopOutcome::Item { key, value } => RespValue::Array(vec![
                            RespValue::BulkString(key),
                            RespValue::BulkString(value),
                        ]),
                    })
            }
            DataCommand::Type { key } => Ok(type_to_resp(db.get_type(&key).await)),
            DataCommand::Xadd {
                key,
                ms,
                seq,
                fields,
            } => db
                .stream_xadd(&key, ms, seq, fields)
                .await
                .map(|outcome| stream_id_to_resp(&outcome.id)),
            DataCommand::Xrange {
                key,
                start_id,
                end_id,
            } => db
                .stream_xrange(&key, start_id, end_id)
                .await
                .map(xrange_to_resp),
            DataCommand::Xread { block_ms, streams } => {
                db.stream_xread(block_ms, streams).await.map(xread_to_resp)
            }
            DataCommand::Incr { key } => db
                .kv_incr(&key)
                .await
                .map(|outcome| RespValue::Integer(outcome.value)),
            DataCommand::Info { replication: _ } => {
                let replication_role = ctx.replication.lock().await.clone();
                match replication_role {
                    ReplicationRole::Master {
                        replid,
                        repl_offset,
                    } => {
                        let res = format!(
                            "role:master\r\nmaster_replid:{}\r\nmaster_repl_offset:{}",
                            replid, repl_offset
                        );
                        Ok(RespValue::BulkString(res.into_bytes()))
                    }
                    ReplicationRole::Replica {
                        master_host: _,
                        master_port: _,
                    } => Ok(RespValue::BulkString("role:slave".into())),
                }
            }
        };

        match res {
            Ok(v) => v,
            Err(err) => map_error(err),
        }
    }
}

fn map_error(err: EngineError) -> RespValue {
    match err {
        EngineError::WrongType => RespValue::SimpleError(
            "WRONGTYPE Operation against a key holding the wrong kind of value".to_string(),
        ),
        EngineError::StreamIdLessOrEqual => RespValue::SimpleError(
            "ERR The ID specified in XADD is equal or smaller than the target stream top item"
                .to_string(),
        ),
        EngineError::StreamIdZero => RespValue::SimpleError(
            "ERR The ID specified in XADD must be greater than 0-0".to_string(),
        ),
        EngineError::IncrNotIntegerOrOutOfRange => {
            RespValue::SimpleError("ERR value is not an integer or out of range".to_string())
        }
        EngineError::Internal => RespValue::SimpleError("ERR internal error".to_string()),
    }
}

fn type_to_resp(t: Option<RedisType>) -> RespValue {
    let s = match t {
        Some(RedisType::String) => "string",
        Some(RedisType::List) => "list",
        Some(RedisType::Stream) => "stream",
        None => "none",
    };
    RespValue::SimpleString(s.to_string())
}

fn xrange_to_resp(outcome: XrangeOutcome) -> RespValue {
    RespValue::Array(
        outcome
            .entries
            .into_iter()
            .map(stream_entry_to_resp)
            .collect(),
    )
}

fn stream_entry_to_resp(stream_entry: StreamReadItem) -> RespValue {
    let mut field_values = Vec::with_capacity(stream_entry.fields.len() * 2);
    for (field, value) in stream_entry.fields {
        field_values.push(RespValue::BulkString(field));
        field_values.push(RespValue::BulkString(value));
    }
    RespValue::Array(vec![
        stream_id_to_resp(&stream_entry.id),
        RespValue::Array(field_values),
    ])
}

fn stream_id_to_resp(id: &StreamId) -> RespValue {
    RespValue::BulkString(id.to_string_id().into())
}

fn xread_to_resp(outcome: XreadOutcome) -> RespValue {
    if outcome.streams.is_empty() {
        return RespValue::NullArray;
    }
    RespValue::Array(
        outcome
            .streams
            .into_iter()
            .map(|read| {
                let entries: Vec<RespValue> =
                    read.entries.into_iter().map(stream_entry_to_resp).collect();
                RespValue::Array(vec![
                    RespValue::BulkString(read.key),
                    RespValue::Array(entries),
                ])
            })
            .collect(),
    )
}
