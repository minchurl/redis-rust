use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

use crate::net::connection::wait_response;
use crate::protocol::resp::value::RespValue;

pub async fn replica_send_handshake(
    master_host: &str,
    master_port: u16,
    listening_port: u16,
) -> anyhow::Result<()> {
    let addr = format!("{}:{}", master_host, master_port);
    let mut stream = TcpStream::connect(addr).await?;

    stream.write_all(b"*1\r\n$4\r\nPING\r\n").await?;
    wait_simple_string(&mut stream, "PONG").await?;

    let port_str = listening_port.to_string();
    let replconf_port = format!(
        "*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n${}\r\n{}\r\n",
        port_str.len(),
        port_str
    );
    stream.write_all(replconf_port.as_bytes()).await?;
    wait_simple_string(&mut stream, "OK").await?;

    stream
        .write_all(b"*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n")
        .await?;
    wait_simple_string(&mut stream, "OK").await?;

    stream
        .write_all(b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n")
        .await?;
    wait_fullresync(&mut stream).await?;
    Ok(())
}

async fn wait_simple_string(stream: &mut TcpStream, expected: &str) -> anyhow::Result<()> {
    let res = wait_response(stream).await?;
    if let RespValue::SimpleString(v) = res {
        if v == expected {
            return Ok(());
        }
    }
    anyhow::bail!(
        "replica connection closed while waiting for {}",
        expected
    );
}

async fn wait_fullresync(stream: &mut TcpStream) -> anyhow::Result<(String, u64)> {
    let res = wait_response(stream).await?;
    let RespValue::SimpleString(v) = res else {
        anyhow::bail!("expected FULLRESYNC simple string");
    };

    let mut parts = v.split_whitespace();

    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some("FULLRESYNC"), Some(replid), Some(offset), None) => {
            let offset: u64 = offset.parse()?;
            Ok((replid.to_string(), offset))
        }
        _ => anyhow::bail!("invalid FULLRESYNC response: {}", v),
    }
}
