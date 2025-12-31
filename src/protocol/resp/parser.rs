use bytes::{Buf, BytesMut};

use crate::protocol::resp::{error::ParseError, value::RespValue};

enum DecodeState {
    Start,

    SimpleString,
    SimpleError,
    Integer,

    BulkStringLength,
    BulkStringData {
        remaining: usize,
        bulk_string: Vec<u8>,
    },

    ArrayLength,
}

struct ArrayFrame {
    remaining: usize,
    elements: Vec<RespValue>,
}

pub struct RespParser {
    state: DecodeState,
    stack: Vec<ArrayFrame>,
}

pub enum ParseStep {
    NeedMore,
    Emit(RespValue),
}

impl RespParser {
    pub fn new() -> Self {
        RespParser {
            state: DecodeState::Start,
            stack: vec![],
        }
    }
    pub fn step(&mut self, buf: &mut BytesMut) -> Result<ParseStep, ParseError> {
        loop {
            if buf.is_empty() {
                return Ok(ParseStep::NeedMore);
            }
            let mut resp_value = match &mut self.state {
                DecodeState::Start => {
                    let b = buf.split_to(1)[0];

                    self.state = match b {
                        b'+' => DecodeState::SimpleString,
                        b'-' => DecodeState::SimpleError,
                        b':' => DecodeState::Integer,
                        b'$' => DecodeState::BulkStringLength,
                        b'*' => DecodeState::ArrayLength,
                        _ => return Err(ParseError::InvalidType),
                    };
                    continue;
                }
                DecodeState::SimpleString => {
                    if let Some(s) = parse_utf8(buf)? {
                        self.state = DecodeState::Start;
                        RespValue::SimpleString(s)
                    } else {
                        return Ok(ParseStep::NeedMore);
                    }
                }
                DecodeState::SimpleError => {
                    if let Some(s) = parse_utf8(buf)? {
                        self.state = DecodeState::Start;
                        RespValue::SimpleError(s)
                    } else {
                        return Ok(ParseStep::NeedMore);
                    }
                }
                DecodeState::Integer => {
                    if let Some(i) = parse_i64(buf)? {
                        self.state = DecodeState::Start;
                        RespValue::Integer(i)
                    } else {
                        return Ok(ParseStep::NeedMore);
                    }
                }
                DecodeState::BulkStringLength => {
                    if let Some(i) = parse_i64(buf)? {
                        if i == -1 {
                            self.state = DecodeState::Start;
                            RespValue::NullBulkString
                        } else if i >= 0 {
                            self.state = DecodeState::BulkStringData {
                                remaining: i as usize,
                                bulk_string: vec![],
                            };
                            continue;
                        } else {
                            return Err(ParseError::InvalidBulkStringLength);
                        }
                    } else {
                        return Ok(ParseStep::NeedMore);
                    }
                }
                DecodeState::BulkStringData {
                    remaining,
                    bulk_string,
                } => {
                    let to_read = (*remaining).min(buf.len());
                    bulk_string.extend_from_slice(&buf[..to_read]);
                    buf.advance(to_read);

                    (*remaining) -= to_read;

                    if (*remaining) > 0 {
                        return Ok(ParseStep::NeedMore);
                    }

                    // means (*remaining) == 0 and waiting CLRF
                    if buf.len() < 2 {
                        return Ok(ParseStep::NeedMore);
                    }

                    if &buf[..2] != b"\r\n" {
                        return Err(ParseError::InvalidBulkStringLength);
                    }

                    buf.advance(2);
                    let res = std::mem::take(bulk_string);

                    self.state = DecodeState::Start;
                    RespValue::BulkString(res)
                }
                DecodeState::ArrayLength => {
                    if let Some(i) = parse_i64(buf)? {
                        if i == -1 {
                            RespValue::NullArray
                        } else if i > 0 {
                            self.stack.push(ArrayFrame {
                                remaining: i as usize,
                                elements: vec![],
                            });
                            self.state = DecodeState::Start;
                            continue;
                        } else if i == 0 {
                            self.state = DecodeState::Start;
                            RespValue::Array(vec![])
                        } else {
                            return Err(ParseError::InvalidArrayLength);
                        }
                    } else {
                        return Ok(ParseStep::NeedMore);
                    }
                }
            };
            loop {
                if let Some(array_frame) = self.stack.last_mut() {
                    array_frame.elements.push(resp_value);
                    array_frame.remaining -= 1;

                    if array_frame.remaining > 0 {
                        break;
                    }

                    let array_frame = self.stack.pop().unwrap();
                    resp_value = RespValue::Array(array_frame.elements)
                } else {
                    return Ok(ParseStep::Emit(resp_value));
                }
            }
        }
    }
}

// == helper function ==

/// Reads a CRLF-terminated line from `buf`.
/// Returns the line INCLUDING `\r\n`, and consumes it from `buf`.
/// Returns `None` if `\r\n` is not yet available.
fn read_line(buf: &mut BytesMut) -> Option<BytesMut> {
    let pos = buf.windows(2).position(|w| w == b"\r\n")?;
    let line = buf.split_to(pos);
    let _ = buf.split_to(2);

    Some(line)
}

fn parse_utf8(buf: &mut BytesMut) -> Result<Option<String>, ParseError> {
    if let Some(line) = read_line(buf) {
        let s = String::from_utf8(line.to_vec())?;
        Ok(Some(s))
    } else {
        Ok(None)
    }
}

fn parse_i64(buf: &mut BytesMut) -> Result<Option<i64>, ParseError> {
    if let Some(line) = read_line(buf) {
        let s = String::from_utf8(line.to_vec())?;
        let i: i64 = s.parse()?;
        Ok(Some(i))
    } else {
        Ok(None)
    }
}
