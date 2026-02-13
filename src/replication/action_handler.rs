use tokio::net::TcpStream;

use crate::{command::replication::executor::ReplicationAction, replication::rdb::write_empty_rdb};

pub async fn handle_action(
    action: ReplicationAction,
    stream: &mut TcpStream,
) -> anyhow::Result<()> {
    match action {
        ReplicationAction::None => Ok(()),
        ReplicationAction::SendEmptyRdb => write_empty_rdb(stream).await,
    }
}
