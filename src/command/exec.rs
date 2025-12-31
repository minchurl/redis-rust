use crate::{
    command::command::Command, protocol::resp::value::RespValue, storage::memory::MemoryStore,
};

pub async fn execute(cmd: Command, db: &MemoryStore) -> RespValue {
    match cmd {
        Command::Ping => RespValue::SimpleString("PONG".into()),
        Command::Echo { s } => RespValue::BulkString(s),
        Command::Get { key } => match db.get(&key).await {
            Some(v) => RespValue::BulkString(v),
            None => RespValue::NullBulkString,
        },
        Command::Set { key, value } => {
            db.set(key, value).await;
            RespValue::SimpleString("OK".into())
        }
    }
}
