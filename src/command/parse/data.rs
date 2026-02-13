use std::time::Duration;

use tokio::time::Instant;

use crate::{
    command::{
        data::command::{DataCommand, SetTtlAction},
        parsed_command::{CommandError, ParsedCommand},
    },
    protocol::resp::value::RespValue,
    storage::model::stream_types::{StreamId, XreadStreamId},
};

use super::common::bulk;

pub(super) fn parse_ping_command(items: Vec<RespValue>) -> Result<ParsedCommand, CommandError> {
    if items.len() != 1 {
        return Err(CommandError::InvalidFormat);
    }
    Ok(ParsedCommand::Data(DataCommand::Ping))
}

pub(super) fn parse_echo_command(items: Vec<RespValue>) -> Result<ParsedCommand, CommandError> {
    if items.len() != 2 {
        return Err(CommandError::InvalidFormat);
    }
    let s = bulk(&items[1])?;
    Ok(ParsedCommand::Data(DataCommand::Echo { s }))
}

pub(super) fn parse_get_command(items: Vec<RespValue>) -> Result<ParsedCommand, CommandError> {
    if items.len() != 2 {
        return Err(CommandError::InvalidFormat);
    }
    let key = bulk(&items[1])?;
    Ok(ParsedCommand::Data(DataCommand::Get { key }))
}

pub(super) fn parse_set_command(items: Vec<RespValue>) -> Result<ParsedCommand, CommandError> {
    if items.len() < 3 {
        return Err(CommandError::InvalidFormat);
    }
    let key = bulk(&items[1])?;
    let value: Vec<u8> = bulk(&items[2])?;

    let len: usize = items.len();
    let mut i: usize = 3;

    let mut ttl_action: Option<SetTtlAction> = None;

    while i < len {
        let option = bulk(&items[i])?;
        match option.as_slice() {
            b"EX" | b"PX" | b"EXAT" | b"PXAT" | b"KEEPTTL" => {
                if ttl_action.is_some() {
                    return Err(CommandError::InvalidFormat);
                }

                match option.as_slice() {
                    b"EX" => {
                        i += 1;
                        if i >= items.len() {
                            return Err(CommandError::InvalidFormat);
                        }
                        let seconds_bytes = bulk(&items[i])?;

                        let seconds = std::str::from_utf8(&seconds_bytes)
                            .map_err(|_| CommandError::InvalidFormat)?
                            .parse::<u64>()
                            .map_err(|_| CommandError::InvalidFormat)?;
                        ttl_action = Some(SetTtlAction::Set(
                            Instant::now() + Duration::from_secs(seconds),
                        ));
                    }
                    b"PX" => {
                        i += 1;
                        if i >= items.len() {
                            return Err(CommandError::InvalidFormat);
                        }
                        let ms_bytes = bulk(&items[i])?;
                        let ms = std::str::from_utf8(&ms_bytes)
                            .map_err(|_| CommandError::InvalidFormat)?
                            .parse::<u64>()
                            .map_err(|_| CommandError::InvalidFormat)?;

                        ttl_action = Some(SetTtlAction::Set(
                            Instant::now() + Duration::from_millis(ms),
                        ));
                    }
                    b"EXAT" => {
                        return Err(CommandError::NotSupported);
                    }
                    b"PXAT" => {
                        return Err(CommandError::NotSupported);
                    }
                    b"KEEPTTL" => {
                        ttl_action = Some(SetTtlAction::Keep);
                    }
                    _ => {
                        panic!("what?");
                    }
                };
            }
            _ => {
                return Err(CommandError::InvalidFormat);
            }
        }
        i += 1;
    }

    Ok(ParsedCommand::Data(DataCommand::Set {
        key,
        value,
        ttl_action: ttl_action.unwrap_or(SetTtlAction::Clear),
    }))
}

pub(super) fn parse_rpush_command(items: Vec<RespValue>) -> Result<ParsedCommand, CommandError> {
    let len = items.len();
    if len < 3 {
        return Err(CommandError::InvalidFormat);
    }
    let key = bulk(&items[1])?;
    let mut elements: Vec<Vec<u8>> = vec![];

    for i in 2..len {
        let element = bulk(&items[i])?;
        elements.push(element);
    }
    Ok(ParsedCommand::Data(DataCommand::Rpush { key, elements }))
}

pub(super) fn parse_lrange_command(items: Vec<RespValue>) -> Result<ParsedCommand, CommandError> {
    let len = items.len();
    if len != 4 {
        return Err(CommandError::InvalidFormat);
    }
    let key = bulk(&items[1])?;

    let start_bytes: Vec<u8> = bulk(&items[2])?;
    let start = std::str::from_utf8(&start_bytes)
        .map_err(|_| CommandError::InvalidFormat)?
        .parse::<i64>()
        .map_err(|_| CommandError::InvalidFormat)?;

    let stop_bytes = bulk(&items[3])?;
    let stop = std::str::from_utf8(&stop_bytes)
        .map_err(|_| CommandError::InvalidFormat)?
        .parse::<i64>()
        .map_err(|_| CommandError::InvalidFormat)?;

    Ok(ParsedCommand::Data(DataCommand::Lrange {
        key,
        start,
        stop,
    }))
}

pub(super) fn parse_lpush_command(items: Vec<RespValue>) -> Result<ParsedCommand, CommandError> {
    let len = items.len();
    if len < 3 {
        return Err(CommandError::InvalidFormat);
    }
    let key = bulk(&items[1])?;
    let mut elements: Vec<Vec<u8>> = vec![];

    for i in 2..len {
        let element = bulk(&items[i])?;
        elements.push(element);
    }
    Ok(ParsedCommand::Data(DataCommand::Lpush { key, elements }))
}

pub(super) fn parse_llen_command(items: Vec<RespValue>) -> Result<ParsedCommand, CommandError> {
    let len = items.len();
    if len != 2 {
        return Err(CommandError::InvalidFormat);
    }
    let key = bulk(&items[1])?;

    Ok(ParsedCommand::Data(DataCommand::Llen { key }))
}

pub(super) fn parse_lpop_command(items: Vec<RespValue>) -> Result<ParsedCommand, CommandError> {
    let len = items.len();
    if len < 2 || len > 3 {
        return Err(CommandError::InvalidFormat);
    }
    let key = bulk(&items[1])?;
    let count = if len == 2 {
        1
    } else {
        let count_bytes: Vec<u8> = bulk(&items[2])?;
        std::str::from_utf8(&count_bytes)
            .map_err(|_| CommandError::InvalidFormat)?
            .parse::<i64>()
            .map_err(|_| CommandError::InvalidFormat)?
    };

    Ok(ParsedCommand::Data(DataCommand::Lpop { key, count }))
}

pub(super) fn parse_blpop_command(items: Vec<RespValue>) -> Result<ParsedCommand, CommandError> {
    let len = items.len();
    if len != 3 {
        return Err(CommandError::InvalidFormat);
    }

    let key = bulk(&items[1])?;

    let timeout: Option<Duration> = {
        let timeout_bytes: Vec<u8> = bulk(&items[2])?;
        let secs = std::str::from_utf8(&timeout_bytes)
            .map_err(|_| CommandError::InvalidFormat)?
            .parse::<f64>()
            .map_err(|_| CommandError::InvalidFormat)?;

        if secs < 0.0 {
            return Err(CommandError::InvalidFormat);
        }

        if secs == 0.0 {
            None
        } else {
            Some(Duration::from_secs_f64(secs))
        }
    };

    Ok(ParsedCommand::Data(DataCommand::Blpop { key, timeout }))
}

pub(super) fn parse_type_command(items: Vec<RespValue>) -> Result<ParsedCommand, CommandError> {
    let len = items.len();
    if len != 2 {
        return Err(CommandError::InvalidFormat);
    }
    let key = bulk(&items[1])?;

    Ok(ParsedCommand::Data(DataCommand::Type { key }))
}

pub(super) fn parse_xadd_command(items: Vec<RespValue>) -> Result<ParsedCommand, CommandError> {
    if items.len() < 5 {
        return Err(CommandError::InvalidFormat);
    }
    let key = bulk(&items[1])?;

    let id_bytes = bulk(&items[2])?;
    let id_str = std::str::from_utf8(&id_bytes).map_err(|_| CommandError::InvalidFormat)?;

    let (ms, seq) = if id_str == "*" {
        (None, None)
    } else {
        let mut parts = id_str.splitn(2, '-');
        let ms_part = parts.next().ok_or(CommandError::InvalidFormat)?;
        let seq_part = parts.next().ok_or(CommandError::InvalidFormat)?;

        let ms = ms_part
            .parse::<u64>()
            .map_err(|_| CommandError::InvalidFormat)?;

        let seq = if seq_part == "*" {
            None
        } else {
            Some(
                seq_part
                    .parse::<u64>()
                    .map_err(|_| CommandError::InvalidFormat)?,
            )
        };

        (Some(ms), seq)
    };

    let rest = &items[3..];

    if rest.len() % 2 != 0 {
        return Err(CommandError::InvalidFormat);
    }

    let mut fields: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(rest.len() / 2);
    let mut i = 0;
    while i < rest.len() {
        let field = bulk(&rest[i])?;
        let value = bulk(&rest[i + 1])?;
        fields.push((field, value));
        i += 2;
    }

    Ok(ParsedCommand::Data(DataCommand::Xadd {
        key,
        ms,
        seq,
        fields,
    }))
}

pub(super) fn parse_xrange_command(items: Vec<RespValue>) -> Result<ParsedCommand, CommandError> {
    let len = items.len();
    if len != 4 {
        return Err(CommandError::InvalidFormat);
    }
    let key = bulk(&items[1])?;

    let start_bytes = bulk(&items[2])?;
    let start_id = std::str::from_utf8(&start_bytes).map_err(|_| CommandError::InvalidFormat)?;
    let (start_ms, start_seq) = if start_id == "-" {
        (0, 0)
    } else {
        let mut parts = start_id.splitn(2, '-');
        let ms_part = parts.next().ok_or(CommandError::InvalidFormat)?;
        let seq_part = parts.next();
        let ms = ms_part
            .parse::<u64>()
            .map_err(|_| CommandError::InvalidFormat)?;
        let seq = match seq_part {
            Some(s) => s.parse::<u64>().map_err(|_| CommandError::InvalidFormat)?,
            None => 0,
        };
        (ms, seq)
    };

    let end_bytes = bulk(&items[3])?;
    let end_id = std::str::from_utf8(&end_bytes).map_err(|_| CommandError::InvalidFormat)?;
    let (end_ms, end_seq) = if end_id == "+" {
        (u64::MAX, u64::MAX)
    } else {
        let mut parts = end_id.splitn(2, '-');
        let ms_part = parts.next().ok_or(CommandError::InvalidFormat)?;
        let seq_part = parts.next();
        let ms = ms_part
            .parse::<u64>()
            .map_err(|_| CommandError::InvalidFormat)?;
        let seq = match seq_part {
            Some(s) => s.parse::<u64>().map_err(|_| CommandError::InvalidFormat)?,
            None => u64::MAX,
        };
        (ms, seq)
    };

    Ok(ParsedCommand::Data(DataCommand::Xrange {
        key,
        start_id: StreamId {
            ms: start_ms,
            seq: start_seq,
        },
        end_id: StreamId {
            ms: end_ms,
            seq: end_seq,
        },
    }))
}

pub(super) fn parse_xread_command(items: Vec<RespValue>) -> Result<ParsedCommand, CommandError> {
    let Some(RespValue::BulkString(keyword)) = items.get(1) else {
        return Err(CommandError::InvalidFormat);
    };

    let (block_ms, rest) = if keyword.eq_ignore_ascii_case(b"BLOCK") {
        let Some(RespValue::BulkString(ms_bytes)) = items.get(2) else {
            return Err(CommandError::InvalidFormat);
        };
        let ms = std::str::from_utf8(&ms_bytes)
            .map_err(|_| CommandError::InvalidFormat)?
            .parse::<u64>()
            .map_err(|_| CommandError::InvalidFormat)?;
        (Some(Duration::from_millis(ms)), &items[3..])
    } else {
        (None, &items[1..])
    };

    let Some(RespValue::BulkString(keyword)) = rest.get(0) else {
        return Err(CommandError::InvalidFormat);
    };

    if !keyword.eq_ignore_ascii_case(b"STREAMS") {
        return Err(CommandError::InvalidFormat);
    }

    let rest = &rest[1..];
    if rest.len() % 2 != 0 {
        return Err(CommandError::InvalidFormat);
    }
    let half = rest.len() / 2;
    if half == 0 {
        return Err(CommandError::InvalidFormat);
    }

    let mut streams: Vec<(Vec<u8>, XreadStreamId)> = Vec::with_capacity(half);

    for i in 0..half {
        let key = bulk(&rest[i])?;
        let id_bytes = bulk(&rest[half + i])?;
        let id = parse_xread_id(&id_bytes)?;
        streams.push((key, id));
    }

    Ok(ParsedCommand::Data(DataCommand::Xread {
        block_ms,
        streams,
    }))
}

fn parse_xread_id(raw: &[u8]) -> Result<XreadStreamId, CommandError> {
    if raw == b"$" {
        return Ok(XreadStreamId::Last);
    }
    let s = std::str::from_utf8(raw).map_err(|_| CommandError::InvalidFormat)?;
    if let Some((ms_part, seq_part)) = s.split_once('-') {
        let ms = ms_part
            .parse::<u64>()
            .map_err(|_| CommandError::InvalidFormat)?;
        let seq = if seq_part.is_empty() {
            0
        } else {
            seq_part
                .parse::<u64>()
                .map_err(|_| CommandError::InvalidFormat)?
        };
        Ok(XreadStreamId::Id(StreamId { ms, seq }))
    } else {
        let ms = s.parse::<u64>().map_err(|_| CommandError::InvalidFormat)?;
        Ok(XreadStreamId::Id(StreamId { ms, seq: 0 }))
    }
}

pub(super) fn parse_incr_command(items: Vec<RespValue>) -> Result<ParsedCommand, CommandError> {
    if items.len() != 2 {
        return Err(CommandError::InvalidFormat);
    }
    let key = bulk(&items[1])?;
    Ok(ParsedCommand::Data(DataCommand::Incr { key }))
}

pub(super) fn parse_info_command(items: Vec<RespValue>) -> Result<ParsedCommand, CommandError> {
    if items.len() == 1 {
        return Ok(ParsedCommand::Data(DataCommand::Info {
            replication: false,
        }));
    } else if items.len() == 2 {
        let option = bulk(&items[1])?;
        if option.eq_ignore_ascii_case(b"replication") {
            return Ok(ParsedCommand::Data(DataCommand::Info { replication: true }));
        }
    }
    Err(CommandError::InvalidFormat)
}
