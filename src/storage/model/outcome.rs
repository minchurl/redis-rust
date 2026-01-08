use std::vec::Vec;

use crate::storage::core::stream::{StreamEntry, StreamEntryId};

pub enum GetOutcome {
    Hit(Vec<u8>),
    Miss,
}

pub struct SetOutcome;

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
    pub id: StreamEntryId,
}

pub struct XrangeOutcome {
    pub entries: Vec<StreamEntry>,
}

pub struct XreadOutcome {
    pub streams: Vec<StreamReadResult>,
}

pub struct StreamReadResult {
    pub key: Vec<u8>,
    pub entries: Vec<StreamEntry>,
}
