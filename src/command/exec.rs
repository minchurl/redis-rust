use crate::{
    command::command::{Command, SetTtlAction},
    protocol::resp::value::RespValue,
    storage::{engine::MemoryStore, types::RedisType},
};

pub async fn execute(cmd: Command, db: &MemoryStore) -> RespValue {
    match cmd {
        Command::Ping => RespValue::SimpleString("PONG".into()),
        Command::Echo { s } => RespValue::BulkString(s),
        Command::Get { key } => db.kv_get(&key).await,
        Command::Set {
            key,
            value,
            ttl_action,
        } => match ttl_action {
            SetTtlAction::Keep => db.kv_set_keep_ex(&key, value).await,
            SetTtlAction::Set(expire_at) => db.kv_set_ex(&key, value, expire_at).await,
            SetTtlAction::Clear => db.kv_set(&key, value).await,
        },
        Command::Rpush { key, elements } => db.list_rpush(&key, elements).await,
        Command::Lrange { key, start, stop } => db.list_lrange(&key, start, stop).await,
        Command::Lpush { key, elements } => db.list_lpush(&key, elements).await,
        Command::Llen { key } => db.list_llen(&key).await,
        Command::Lpop { key, count } => db.list_lpop(&key, count).await,
        Command::Blpop { key, timeout } => db.list_blpop(&key, timeout).await,
        Command::Type { key } => db.get_type(&key).await,
        Command::Xadd {
            key,
            ms,
            seq,
            fields,
        } => db.stream_xadd(&key, ms, seq, fields).await,
        Command::Xrange {
            key,
            start_ms,
            start_seq,
            end_ms,
            end_seq,
        } => {
            db.stream_xrange(&key, start_ms, start_seq, end_ms, end_seq)
                .await
        }
    }
}
