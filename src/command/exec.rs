use crate::{
    command::command::{Command, SetTtlAction},
    protocol::resp::value::RespValue,
    server::context::{ServerContext, TransactionState},
    storage::{
        engine::MemoryStore,
        model::{
            error::EngineError,
            outcome::{BlpopOutcome, GetOutcome, PopOutcome, XrangeOutcome, XreadOutcome},
            stream_types::{StreamId, StreamReadItem, StreamReadResult},
            types::RedisType,
        },
    },
};
pub async fn execute(cmd: Command, ctx: &mut ServerContext) -> RespValue {
    match (cmd, ctx.transaction_state) {
        (Command::Multi, TransactionState::None) => {
            ctx.transaction_state = TransactionState::Queuing;
            RespValue::SimpleString("OK".into())
        }
        (Command::Exec, TransactionState::Queuing) => {
            ctx.transaction_state = TransactionState::None;
            let mut exec_res: Vec<RespValue> = Vec::new();
            while let Some(queued_cmd) = ctx.transaction_queue.pop_front() {
                exec_res.push(execute_without_transaction_considering(queued_cmd, &ctx.db).await);
            }
            RespValue::Array(exec_res)
        }
        (cmd, TransactionState::None) => {
            execute_without_transaction_considering(cmd, &ctx.db).await
        }
        (cmd, TransactionState::Queuing) => {
            ctx.transaction_queue.push_back(cmd);
            RespValue::SimpleString("QUEUED".into())
        }
        (_, _) => {
            todo!()
        }
    }
}

pub async fn execute_without_transaction_considering(cmd: Command, db: &MemoryStore) -> RespValue {
    let res: Result<RespValue, EngineError> = match cmd {
        Command::Ping => Ok(RespValue::SimpleString("PONG".into())),
        Command::Echo { s } => Ok(RespValue::BulkString(s)),
        Command::Get { key } => db.kv_get(&key).await.map(|outcome| match outcome {
            GetOutcome::Hit(v) => RespValue::BulkString(v),
            GetOutcome::Miss => RespValue::NullBulkString,
        }),
        Command::Set {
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
        Command::Rpush { key, elements } => db
            .list_rpush(&key, elements)
            .await
            .map(|outcome| RespValue::Integer(outcome.len as i64)),
        Command::Lrange { key, start, stop } => {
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
        Command::Lpush { key, elements } => db
            .list_lpush(&key, elements)
            .await
            .map(|outcome| RespValue::Integer(outcome.len as i64)),
        Command::Llen { key } => db
            .list_llen(&key)
            .await
            .map(|outcome| RespValue::Integer(outcome.len as i64)),
        Command::Lpop { key, count } => {
            db.list_lpop(&key, count)
                .await
                .map(|outcome| match outcome {
                    PopOutcome::Empty => RespValue::NullBulkString,
                    PopOutcome::Items(items) => {
                        if items.len() == 1 {
                            RespValue::BulkString(items[0].clone())
                        } else {
                            RespValue::Array(items.into_iter().map(RespValue::BulkString).collect())
                        }
                    }
                })
        }
        Command::Blpop { key, timeout } => {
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
        Command::Type { key } => Ok(type_to_resp(db.get_type(&key).await)),
        Command::Xadd {
            key,
            ms,
            seq,
            fields,
        } => db
            .stream_xadd(&key, ms, seq, fields)
            .await
            .map(|outcome| stream_id_to_resp(&outcome.id)),
        Command::Xrange {
            key,
            start_id,
            end_id,
        } => db
            .stream_xrange(&key, start_id, end_id)
            .await
            .map(xrange_to_resp),
        Command::Xread { block_ms, streams } => {
            db.stream_xread(block_ms, streams).await.map(xread_to_resp)
        }
        Command::Incr { key } => db
            .kv_incr(&key)
            .await
            .map(|outcome| RespValue::Integer(outcome.value)),
        _ => {
            todo!()
        }
    };

    match res {
        Ok(v) => v,
        Err(err) => map_error(err),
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
