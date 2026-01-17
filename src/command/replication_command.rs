use crate::{
    protocol::resp::value::RespValue,
    server::context::{ReplicationRole, ServerContext},
};

pub enum ReplicationCommand {
    ReplConf { key: Vec<u8>, value: Vec<u8> },
    Psync { replid: Vec<u8>, offset: i64 },
}

impl ReplicationCommand {
    pub async fn execute(self, ctx: &ServerContext) -> RespValue {
        match self {
            ReplicationCommand::ReplConf { .. } => RespValue::SimpleString("OK".to_string()),
            ReplicationCommand::Psync { .. } => {
                let replication_role = ctx.replication.lock().await.clone();
                match replication_role {
                    ReplicationRole::Master {
                        replid,
                        repl_offset,
                    } => RespValue::SimpleString(format!("FULLRESYNC {} {}", replid, repl_offset)),
                    ReplicationRole::Replica { .. } => {
                        RespValue::SimpleError("ERR not master".to_string())
                    }
                }
            }
        }
    }
}
