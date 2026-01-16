#![allow(unused_imports)]
use std::collections::HashMap;
use std::env;
use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

use crate::net::connection::handle_connection;
use crate::server::context::ServerContext;
use crate::storage::{engine::MemoryStore, workers::expiration};

mod command;
mod net;
mod protocol;
mod server;
mod storage;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    println!("Logs from your program will appear here!");
    let port = parse_port();
    let addr = format!("127.0.0.1:{}", port);
    let listener = TcpListener::bind(&addr).await.unwrap();

    let ctx = ServerContext::new();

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

async fn execute_expiration_worker(ctx: &ServerContext) {
    let db = ctx.db.clone();
    tokio::spawn(async move { expiration::run(db).await });
}

fn parse_port() -> u16 {
    let mut args = env::args().skip(1);

    while let Some(arg) = args.next() {
        if arg == "--port" {
            let port = args.next().expect("--port requires a value");
            return port.parse().expect("invalid port number");
        }
    }

    6379
}
