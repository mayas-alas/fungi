use fungi_stream::IncomingStreams;
use futures::StreamExt;
use libp2p::{PeerId, Stream};
use std::net::SocketAddr;
use thiserror::Error;
use tokio::task::JoinSet;
use tokio_util::compat::FuturesAsyncReadCompatExt;
use tokio_util::sync::CancellationToken;

#[derive(Error, Debug)]
pub enum TcpTunnelingError {
    #[error("Failed to connect to target address {addr}: {source}")]
    TcpConnect {
        addr: SocketAddr,
        #[source]
        source: std::io::Error,
    },
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
}

type Result<T> = std::result::Result<T, TcpTunnelingError>;

pub(super) enum TunnelAdmission {
    Admin,
    Viewer(crate::viewer_leases::ViewerLease),
}

pub(super) async fn listen_p2p_to_port(
    mut incomings: IncomingStreams,
    target_addr: SocketAddr,
    cancellation_token: CancellationToken,
    authorize: impl Fn(PeerId) -> Option<TunnelAdmission>,
) -> Result<()> {
    // Dropping the listener must also stop its children, including when its task is aborted.
    let mut active = JoinSet::new();
    loop {
        tokio::select! {
            _ = cancellation_token.cancelled() => break,
            Some(_) = active.join_next(), if !active.is_empty() => {},
            stream_result = incomings.next() => {
                let Some(incoming) = stream_result else { break };
                // Recheck after the protocol upgrade: a lease can be revoked while queued.
                let Some(admission) = authorize(incoming.peer_id) else { continue };
                active.spawn(async move {
                    let tunnel = handle_incoming_stream(incoming.stream, target_addr);
                    match admission {
                        TunnelAdmission::Admin => tunnel.await,
                        TunnelAdmission::Viewer(lease) => tokio::select! {
                            biased;
                            _ = lease.ended() => {},
                            _ = tunnel => {},
                        },
                    }
                });
            }
        }
    }
    active.shutdown().await;
    Ok(())
}

async fn handle_incoming_stream(p2p_stream: Stream, target_addr: SocketAddr) {
    match handle_incoming_stream_inner(p2p_stream, target_addr).await {
        Ok(()) => log::debug!("Connection to {target_addr} closed successfully"),
        Err(e) => log::error!("Connection to {target_addr} failed: {e}"),
    }
}

async fn handle_incoming_stream_inner(p2p_stream: Stream, target_addr: SocketAddr) -> Result<()> {
    let mut target_stream =
        tokio::net::TcpStream::connect(target_addr)
            .await
            .map_err(|source| TcpTunnelingError::TcpConnect {
                addr: target_addr,
                source,
            })?;

    log::debug!("Established connection to {target_addr}");

    tokio::io::copy_bidirectional(&mut p2p_stream.compat(), &mut target_stream)
        .await
        .map_err(TcpTunnelingError::Io)?;

    log::debug!("Connection to {target_addr} closed");
    Ok(())
}
