use std::vec::Vec;

use crate::storage::model::stream_types::{StreamId, StreamReadItem, StreamReadResult};

pub enum GetOutcome {
    Hit(Vec<u8>),
    Miss,
}

pub struct SetOutcome;

pub struct IncrOutcome {
    pub value: i64,
}

pub struct PushOutcome {
    pub len: usize,
}

pub enum PopOutcome {
    Empty,
    Items(Vec<Vec<u8>>),
}

pub enum BlpopOutcome {
    Timeout,
    Item { key: Vec<u8>, value: Vec<u8> },
}

pub struct RangeOutcome {
    pub items: Vec<Vec<u8>>,
}

pub struct LenOutcome {
    pub len: usize,
}

pub struct XaddOutcome {
    pub id: StreamId,
}

pub struct XrangeOutcome {
    pub entries: Vec<StreamReadItem>,
}

pub struct XreadOutcome {
    pub streams: Vec<StreamReadResult>,
}
