use crate::{
    command::command::{Command, SetTtlAction},
    protocol::resp::value::RespValue,
    storage::{engine::MemoryStore, types::RedisType},
};

pub async fn execute(cmd: Command, db: &MemoryStore) -> RespValue {
    match cmd {
        Command::Ping => RespValue::SimpleString("PONG".into()),
        Command::Echo { s } => RespValue::BulkString(s),
        Command::Get { key } => match db.kv_get(&key).await {
            Some(v) => RespValue::BulkString(v),
            None => RespValue::NullBulkString,
        },
        Command::Set {
            key,
            value,
            ttl_action,
        } => match ttl_action {
            SetTtlAction::Keep => {
                db.kv_set_keep_ex(&key, value).await;
                RespValue::SimpleString("OK".into())
            }
            SetTtlAction::Set(expire_at) => {
                db.kv_set_ex(&key, value, expire_at).await;
                RespValue::SimpleString("OK".into())
            }
            SetTtlAction::Clear => {
                db.kv_set(&key, value).await;
                RespValue::SimpleString("OK".into())
            }
        },
        Command::Rpush { key, elements } => {
            let res = db.list_rpush(&key, elements).await;
            RespValue::Integer(res as i64)
        }
        Command::Lrange { key, start, stop } => {
            let res = db.list_lrange(&key, start, stop).await;
            RespValue::Array(res.into_iter().map(RespValue::BulkString).collect())
        }
        Command::Lpush { key, elements } => {
            let res = db.list_lpush(&key, elements).await;
            RespValue::Integer(res as i64)
        }
        Command::Llen { key } => {
            let res = db.list_llen(&key).await;
            RespValue::Integer(res as i64)
        }
        Command::Lpop { key, count } => {
            let res = db.list_lpop(&key, count).await;
            if res.is_empty() {
                RespValue::NullBulkString
            } else if res.len() == 1 {
                RespValue::BulkString(res[0].clone())
            } else {
                RespValue::Array(res.into_iter().map(RespValue::BulkString).collect())
            }
        }
        Command::Blpop { key, timeout } => {
            let res = db.list_blpop(&key, timeout).await;
            if let Some(v) = res {
                RespValue::Array(vec![RespValue::BulkString(key), RespValue::BulkString(v)])
            } else {
                RespValue::NullArray
            }
        }
        Command::Type { key } => RespValue::SimpleString(db.get_type(&key).await.to_string()),
        Command::Xadd {
            key,
            ms,
            seq,
            fields,
        } => {
            let res = db.stream_xadd(&key, ms, seq, fields).await;
            RespValue::BulkString(res.into())
        }
    }
}
