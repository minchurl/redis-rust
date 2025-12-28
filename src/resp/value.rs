#[derive(Clone, Debug)]
pub enum RespValue {
    SimpleString(String),
    SimpleError(String),
    Integer(i64),

    BulkString(Vec<u8>),
    NullBulkString,

    Array(Vec<RespValue>),
    NullArray,
}

impl RespValue {
    pub fn serialize(&self) -> String {
        match self {
            RespValue::SimpleString(s) => format!("+{}\r\n", s),
            RespValue::SimpleError(e) => format!("-{}\r\n", e),
            RespValue::Integer(i) => format!(":{}\r\n", i),
            RespValue::BulkString(s) => {
                let body = String::from_utf8_lossy(s);
                format!("${}\r\n{}\r\n", s.len(), body)
            }
            RespValue::NullBulkString => "$-1\r\n".to_string(),
            RespValue::Array(array) => {
                let body: String = array.iter().map(|e: &RespValue| e.serialize()).collect();
                format!("*{}\r\n{}", array.len(), body)
            }
            RespValue::NullArray => "*-1\r\n".to_string(),
        }
    }
}
