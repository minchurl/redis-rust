#![allow(unused_imports)]
use std::collections::HashMap;
use std::env;
use std::sync::Arc;

use rand::distr::Alphanumeric;
use rand::Rng;
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use clap::Parser;

use crate::net::client_worker::handle_connection;
use crate::replication::manager::{MasterState, ReplicaState, ReplicationRole};
use crate::replication::session::replica_session::replica_send_handshake;
use crate::replication::worker::replica_worker::spawn_replica_worker;
use crate::server::context::AppContext;
use crate::storage::workers::expiration;

mod command;
mod net;
mod protocol;
mod replication;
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
    let app_ctx = AppContext::new(replication.clone());
    if let ReplicationRole::Replica(replica_state) = replication {
        let (session, fullresync) = replica_send_handshake(
            &replica_state.master_host,
            replica_state.master_port,
            args.port,
        )
        .await?;
        app_ctx
            .replication
            .set_replica_master_sync_state(fullresync.replid, fullresync.offset)
            .await;
        spawn_replica_worker(session, app_ctx.clone());
    }

    execute_expiration_worker(&app_ctx).await;

    loop {
        let (stream, addr) = listener.accept().await?;
        let app_ctx = app_ctx.clone();
        let conn_ctx = app_ctx.spawn_connection();

        tokio::spawn(async move {
            if let Err(e) = handle_connection(stream, app_ctx, conn_ctx).await {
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
            return Ok(ReplicationRole::Master(MasterState {
                replid,
                repl_offset: 0,
            }));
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
    Ok(ReplicationRole::Replica(ReplicaState {
        master_host: host.to_string(),
        master_port: port,
        master_replid: None,
        processed_offset: 0,
    }))
}

async fn execute_expiration_worker(app_ctx: &AppContext) {
    let db = app_ctx.db.clone();
    tokio::spawn(async move { expiration::run(db).await });
}
