#![allow(unused_imports)]
use std::collections::HashMap;
use std::env;
use std::sync::Arc;

use rand::distr::Alphanumeric;
use rand::Rng;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

use clap::Parser;

use crate::net::connection::handle_connection;
use crate::server::context::{ReplicationRole, ServerContext};
use crate::storage::{engine::MemoryStore, workers::expiration};

mod command;
mod net;
mod protocol;
mod server;
mod storage;

#[derive(Parser)]
struct Args {
    #[arg(long, default_value_t = 6379)]
    port: u16,

    #[arg(long)]
    replicaof: Option<String>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    println!("Logs from your program will appear here!");
    let args = Args::parse();
    let addr = format!("127.0.0.1:{}", args.port);
    let listener = TcpListener::bind(&addr).await.unwrap();

    let replication = replication_from_args(&args)?;
    let ctx = ServerContext::new(replication.clone());
    if let ReplicationRole::Replica {
        master_host,
        master_port,
    } = replication
    {
        replica_send_handshake(&master_host, master_port).await?;
    }

    execute_expiration_worker(&ctx).await;

    loop {
        let (stream, addr) = listener.accept().await?;
        let ctx = ctx.spawn();

        tokio::spawn(async move {
            if let Err(e) = handle_connection(stream, ctx).await {
                eprintln!("connection {} error: {:?}", addr, e);
            }
        });
    }
}

fn replication_from_args(args: &Args) -> anyhow::Result<ReplicationRole> {
    let replicaof = match &args.replicaof {
        Some(replicaof) => replicaof,
        None => {
            let replid: String = rand::rng()
                .sample_iter(&Alphanumeric)
                .take(40)
                .map(char::from)
                .collect();
            return Ok(ReplicationRole::Master {
                replid,
                repl_offset: 0,
            });
        }
    };

    let mut parts = replicaof.split_whitespace();
    let host = parts
        .next()
        .ok_or_else(|| anyhow::anyhow!("replicaof missing host"))?;
    let port = parts
        .next()
        .ok_or_else(|| anyhow::anyhow!("replicaof missing port"))?;
    if parts.next().is_some() {
        anyhow::bail!("replicaof should be formatted as \"<host> <port>\"");
    }
    let port = port.parse::<u16>()?;
    Ok(ReplicationRole::Replica {
        master_host: host.to_string(),
        master_port: port,
    })
}

async fn execute_expiration_worker(ctx: &ServerContext) {
    let db = ctx.db.clone();
    tokio::spawn(async move { expiration::run(db).await });
}

async fn replica_send_handshake(master_host: &str, master_port: u16) -> anyhow::Result<()> {
    let addr = format!("{}:{}", master_host, master_port);
    let mut stream = TcpStream::connect(addr).await?;
    stream.write_all(b"*1\r\n$4\r\nPING\r\n").await?;
    replica_waiting_pong(&mut stream).await?;
    stream
        .write_all(b"*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$4\r\n6380\r\n")
        .await?;
    replica_waiting_ok(&mut stream).await?;
    stream
        .write_all(b"*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n")
        .await?;
    replica_waiting_ok(&mut stream).await?;
    Ok(())
}

async fn replica_waiting_pong(stream: &mut TcpStream) -> anyhow::Result<()> {
    let mut buf = [0u8; 64];
    let mut window: Vec<u8> = Vec::with_capacity(7);

    loop {
        let n = stream.read(&mut buf).await?;
        if n == 0 {
            anyhow::bail!("replica connection closed while waiting for OK");
        }

        for &b in &buf[..n] {
            if window.len() == 7 {
                window.remove(0);
            }
            window.push(b);
            if window == b"+PONG\r\n" {
                return Ok(());
            }
        }
    }
}

async fn replica_waiting_ok(stream: &mut TcpStream) -> anyhow::Result<()> {
    let mut buf = [0u8; 64];
    let mut window: Vec<u8> = Vec::with_capacity(5);

    loop {
        let n = stream.read(&mut buf).await?;
        if n == 0 {
            anyhow::bail!("replica connection closed while waiting for OK");
        }

        for &b in &buf[..n] {
            if window.len() == 5 {
                window.remove(0);
            }
            window.push(b);
            if window == b"+OK\r\n" {
                return Ok(());
            }
        }
    }
}
