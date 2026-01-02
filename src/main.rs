#![allow(unused_imports)]
use std::collections::HashMap;
use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

use crate::net::connection::handle_connection;
use crate::server::context::ServerContext;
use crate::storage::memory::{run_expiration_worker, MemoryStore};

mod command;
mod net;
mod protocol;
mod server;
mod storage;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    println!("Logs from your program will appear here!");
    let listener = TcpListener::bind("127.0.0.1:6379").await.unwrap();

    let ctx = ServerContext {
        db: Arc::new(MemoryStore::new()),
    };

    execute_expiration_worker(&ctx);

    loop {
        let (stream, addr) = listener.accept().await?;
        let ctx = ctx.clone();

        tokio::spawn(async move {
            if let Err(e) = handle_connection(stream, ctx).await {
                eprintln!("connection {} error: {:?}", addr, e);
            }
        });
    }
}

async fn execute_expiration_worker(ctx: &ServerContext) {
    let db = ctx.db.clone();
    tokio::spawn(async move {
        run_expiration_worker(db).await;
    });
}
