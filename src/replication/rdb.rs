use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

const EMPTY_RDB: &[u8] = b"REDIS0011\xFA\x09redis-ver\x053.2.0\xFA\x0Aredis-bits\xC0@\xFA\x05ctime\xC2m\x08\xBCe\xFA\x08used-mem\xC2\xB0\xC4\x10\x00\xFA\x08aof-base\xC0\x00\xFF\xF0n;\xFE\xC0\xFFZ\xA2";

pub async fn write_empty_rdb(stream: &mut TcpStream) -> anyhow::Result<()> {
    let header = format!("${}\r\n", EMPTY_RDB.len());
    stream.write_all(header.as_bytes()).await?;
    stream.write_all(EMPTY_RDB).await?;
    Ok(())
}
