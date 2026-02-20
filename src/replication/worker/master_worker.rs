use std::sync::Arc;

use tokio::{
    net::TcpStream,
    sync::{mpsc, Mutex},
};

use crate::{
    net::resp_connection::ReadFrameError, replication::session::master_session::MasterSession,
};

pub enum MasterWorkerInput {
    Propagate(Vec<u8>),
    Shutdown,
}

#[derive(Default)]
pub struct MasterWorkerRegistry {
    workers: Mutex<Vec<mpsc::UnboundedSender<MasterWorkerInput>>>,
}

impl MasterWorkerRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn register(&self, tx: mpsc::UnboundedSender<MasterWorkerInput>) {
        self.workers.lock().await.push(tx);
    }

    pub async fn broadcast(&self, payload: Vec<u8>) {
        let mut workers = self.workers.lock().await;
        workers.retain(|tx| {
            tx.send(MasterWorkerInput::Propagate(payload.clone()))
                .is_ok()
        });
    }

    pub async fn shutdown_all(&self) {
        let mut workers = self.workers.lock().await;
        workers.retain(|tx| tx.send(MasterWorkerInput::Shutdown).is_ok());
    }
}

pub async fn spawn_master_worker(
    stream: TcpStream,
    registry: Arc<MasterWorkerRegistry>,
) -> anyhow::Result<()> {
    let (tx, rx) = mpsc::unbounded_channel();
    registry.register(tx).await;

    tokio::spawn(async move {
        let mut session = MasterSession::from_stream(stream);
        if let Err(e) = run_master_worker(&mut session, rx).await {
            eprintln!("master worker error: {:?}", e);
        }
    });

    Ok(())
}

async fn run_master_worker(
    session: &mut MasterSession,
    mut rx: mpsc::UnboundedReceiver<MasterWorkerInput>,
) -> anyhow::Result<()> {
    loop {
        tokio::select! {
            incoming = session.read_frame() => {
                match incoming {
                    Ok(Some(_frame)) => {
                        // Placeholder for REPLCONF ACK / heartbeat handling.
                    }
                    Ok(None) => break,
                    Err(ReadFrameError::Io(e)) => return Err(e.into()),
                    Err(ReadFrameError::Parse(_)) => anyhow::bail!("master worker received invalid RESP"),
                }
            }
            message = rx.recv() => {
                match message {
                    Some(MasterWorkerInput::Propagate(bytes)) => {
                        session.write_bytes(&bytes).await?;
                    }
                    Some(MasterWorkerInput::Shutdown) | None => break,
                }
            }
        }
    }
    Ok(())
}
