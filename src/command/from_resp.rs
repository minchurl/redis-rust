use std::time::Duration;

use tokio::time::Instant;

use crate::{
    command::{
        command::{Command, CommandError},
        data_command::{DataCommand, SetTtlAction},
        replication_command::ReplicationCommand,
        txn_command::TxnCommand,
    },
    protocol::resp::value::RespValue,
    storage::model::stream_types::{StreamId, XreadStreamId},
};

pub fn command_from_resp(value: RespValue) -> Result<Command, CommandError> {
    let RespValue::Array(items): RespValue = value else {
        return Err(CommandError::InvalidFormat);
    };

    if items.is_empty() {
        return Err(CommandError::InvalidFormat);
    }

    let cmd = match &items[0] {
        RespValue::BulkString(b) => b,
        _ => return Err(CommandError::InvalidFormat),
    };

    match cmd.as_slice() {
        b"PING" => parse_ping_command(items),
        b"ECHO" => parse_echo_command(items),
        b"GET" => parse_get_command(items),
        b"SET" => parse_set_command(items),
        b"RPUSH" => parse_rpush_command(items),
        b"LRANGE" => parse_lrange_command(items),
        b"LPUSH" => parse_lpush_command(items),
        b"LLEN" => parse_llen_command(items),
        b"LPOP" => parse_lpop_command(items),
        b"BLPOP" => parse_blpop_command(items),
        b"TYPE" => parse_type_command(items),
        b"XADD" => parse_xadd_command(items),
        b"XRANGE" => parse_xrange_command(items),
        b"XREAD" => parse_xread_command(items),
        b"INCR" => parse_incr_command(items),
        b"MULTI" => parse_multi_command(items),
        b"EXEC" => parse_exec_command(items),
        b"DISCARD" => parse_discard_command(items),
        b"INFO" => parse_info_command(items),
        b"REPLCONF" => parse_replconf_command(items),
        b"PSYNC" => parse_psync_command(items),
        _ => Err(CommandError::UnknownCommand),
    }
}

fn bulk(v: &RespValue) -> Result<Vec<u8>, CommandError> {
    match v {
        RespValue::BulkString(b) => Ok(b.clone()),
        _ => Err(CommandError::InvalidFormat),
    }
}
fn parse_ping_command(items: Vec<RespValue>) -> Result<Command, CommandError> {
    if items.len() != 1 {
        return Err(CommandError::InvalidFormat);
    }
    Ok(Command::Data(DataCommand::Ping))
}

fn parse_echo_command(items: Vec<RespValue>) -> Result<Command, CommandError> {
    if items.len() != 2 {
        return Err(CommandError::InvalidFormat);
    }
    let s = bulk(&items[1])?;
    Ok(Command::Data(DataCommand::Echo { s }))
}

fn parse_get_command(items: Vec<RespValue>) -> Result<Command, CommandError> {
    if items.len() != 2 {
        return Err(CommandError::InvalidFormat);
    }
    let key = bulk(&items[1])?;
    Ok(Command::Data(DataCommand::Get { key }))
}

fn parse_set_command(items: Vec<RespValue>) -> Result<Command, CommandError> {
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

    Ok(Command::Data(DataCommand::Set {
        key,
        value,
        ttl_action: ttl_action.unwrap_or(SetTtlAction::Clear),
    }))
}

fn parse_rpush_command(items: Vec<RespValue>) -> Result<Command, CommandError> {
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
    Ok(Command::Data(DataCommand::Rpush { key, elements }))
}

fn parse_lrange_command(items: Vec<RespValue>) -> Result<Command, CommandError> {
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

    Ok(Command::Data(DataCommand::Lrange { key, start, stop }))
}

fn parse_lpush_command(items: Vec<RespValue>) -> Result<Command, CommandError> {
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
    Ok(Command::Data(DataCommand::Lpush { key, elements }))
}

fn parse_llen_command(items: Vec<RespValue>) -> Result<Command, CommandError> {
    let len = items.len();
    if len != 2 {
        return Err(CommandError::InvalidFormat);
    }
    let key = bulk(&items[1])?;

    Ok(Command::Data(DataCommand::Llen { key }))
}

fn parse_lpop_command(items: Vec<RespValue>) -> Result<Command, CommandError> {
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

    Ok(Command::Data(DataCommand::Lpop { key, count }))
}

fn parse_blpop_command(items: Vec<RespValue>) -> Result<Command, CommandError> {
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

        // Redis semantics:
        // timeout == 0  -> block indefinitely
        // timeout > 0   -> block up to that duration
        if secs == 0.0 {
            None
        } else {
            Some(Duration::from_secs_f64(secs))
        }
    };

    Ok(Command::Data(DataCommand::Blpop { key, timeout }))
}

fn parse_type_command(items: Vec<RespValue>) -> Result<Command, CommandError> {
    let len = items.len();
    if len != 2 {
        return Err(CommandError::InvalidFormat);
    }
    let key = bulk(&items[1])?;

    Ok(Command::Data(DataCommand::Type { key }))
}

fn parse_xadd_command(items: Vec<RespValue>) -> Result<Command, CommandError> {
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

    Ok(Command::Data(DataCommand::Xadd {
        key,
        ms,
        seq,
        fields,
    }))
}

fn parse_xrange_command(items: Vec<RespValue>) -> Result<Command, CommandError> {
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

    Ok(Command::Data(DataCommand::Xrange {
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

fn parse_xread_command(items: Vec<RespValue>) -> Result<Command, CommandError> {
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

    Ok(Command::Data(DataCommand::Xread { block_ms, streams }))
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

fn parse_incr_command(items: Vec<RespValue>) -> Result<Command, CommandError> {
    if items.len() != 2 {
        return Err(CommandError::InvalidFormat);
    }
    let key = bulk(&items[1])?;
    Ok(Command::Data(DataCommand::Incr { key }))
}

fn parse_multi_command(items: Vec<RespValue>) -> Result<Command, CommandError> {
    if items.len() != 1 {
        return Err(CommandError::InvalidFormat);
    }
    Ok(Command::Txn(TxnCommand::Multi))
}

fn parse_exec_command(items: Vec<RespValue>) -> Result<Command, CommandError> {
    if items.len() != 1 {
        return Err(CommandError::InvalidFormat);
    }
    Ok(Command::Txn(TxnCommand::Exec))
}

fn parse_discard_command(items: Vec<RespValue>) -> Result<Command, CommandError> {
    if items.len() != 1 {
        return Err(CommandError::InvalidFormat);
    }
    Ok(Command::Txn(TxnCommand::Discard))
}

fn parse_info_command(items: Vec<RespValue>) -> Result<Command, CommandError> {
    if items.len() == 1 {
        return Ok(Command::Data(DataCommand::Info { replication: false }));
    } else if items.len() == 2 {
        let option = bulk(&items[1])?;
        if option.eq_ignore_ascii_case(b"replication") {
            return Ok(Command::Data(DataCommand::Info { replication: true }));
        }
    }
    Err(CommandError::InvalidFormat)
}

fn parse_replconf_command(items: Vec<RespValue>) -> Result<Command, CommandError> {
    if items.len() != 3 {
        return Err(CommandError::InvalidFormat);
    }
    let key = bulk(&items[1])?;
    let value = bulk(&items[2])?;
    Ok(Command::Replication(ReplicationCommand::ReplConf {
        key,
        value,
    }))
}

fn parse_psync_command(items: Vec<RespValue>) -> Result<Command, CommandError> {
    if items.len() != 3 {
        return Err(CommandError::InvalidFormat);
    }
    let replid = bulk(&items[1])?;
    let offset_bytes = bulk(&items[2])?;
    let offset = std::str::from_utf8(&offset_bytes)
        .map_err(|_| CommandError::InvalidFormat)?
        .parse::<i64>()
        .map_err(|_| CommandError::InvalidFormat)?;
    Ok(Command::Replication(ReplicationCommand::Psync {
        replid,
        offset,
    }))
}
