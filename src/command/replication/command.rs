pub enum ReplicationCommand {
    ReplConf { key: Vec<u8>, value: Vec<u8> },
    Psync { replid: Vec<u8>, offset: i64 },
}
