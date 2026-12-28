use std::{
    collections::HashMap,
    io::ErrorKind,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Result, ensure};
use libp2p::PeerId;
use parking_lot::RwLock;
use serde::Deserialize;
use tokio::{io::AsyncReadExt, task::JoinHandle};
use tokio_util::sync::CancellationToken;

pub(crate) const VIEWER_ENTRY: &str = "viewer";
const MAX_BYTES: u64 = 256 * 1024;
const POLL_INTERVAL: Duration = Duration::from_millis(200);

/// Publication names contain the generation. Never reuse one for a reissue.
pub(crate) fn is_viewer_publication(name: &str) -> bool {
    name.strip_prefix("qtz-viewer-").is_some_and(|id| {
        id.len() == 32
            && id
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Grant {
    peer_id: String,
    publication: String,
    expires_unix: u64,
    #[serde(default)]
    owner: Option<Owner>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Owner {
    pid: u32,
    start_ticks: u64,
}

impl Owner {
    fn alive(self) -> bool {
        if !cfg!(target_os = "linux") {
            return false;
        }
        std::fs::read_to_string(format!("/proc/{}/stat", self.pid))
            .ok()
            .and_then(|record| {
                let mut fields = record.rsplit_once(") ")?.1.split_ascii_whitespace();
                (fields.next()? != "Z").then_some(())?;
                fields.nth(18)?.parse::<u64>().ok()
            })
            == Some(self.start_ticks)
    }
}

#[derive(Clone)]
pub(crate) struct ViewerLease {
    expires_unix: u64,
    owner: Option<Owner>,
    deadline: Instant,
    cancelled: CancellationToken,
}

impl ViewerLease {
    fn active(&self) -> bool {
        self.deadline > Instant::now()
            && self.expires_unix > unix_now().as_secs()
            && !self.cancelled.is_cancelled()
    }

    pub(crate) async fn ended(&self) {
        tokio::select! {
            _ = self.cancelled.cancelled() => {},
            _ = tokio::time::sleep_until(self.deadline.into()) => {},
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct ViewerLeases(Arc<RwLock<HashMap<PeerId, HashMap<String, ViewerLease>>>>);

impl ViewerLeases {
    pub(crate) fn for_publication(&self, peer: PeerId, publication: &str) -> Option<ViewerLease> {
        self.0
            .read()
            .get(&peer)?
            .get(publication)
            .filter(|lease| lease.active())
            .cloned()
    }

    pub(crate) fn can_discover(&self, peer: PeerId) -> bool {
        self.0
            .read()
            .get(&peer)
            .is_some_and(|leases| leases.values().any(ViewerLease::active))
    }

    /// Read a local administrator's atomic snapshots. A missing, unreadable or invalid
    /// file withdraws every lease; it never changes the node's administrative allowlist.
    pub(crate) fn watch(self, profile: PathBuf) -> JoinHandle<()> {
        tokio::spawn(async move {
            let path = profile.join("viewer-leases.json");
            let mut poll = tokio::time::interval(POLL_INTERVAL);
            poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut previous = None;
            loop {
                poll.tick().await;
                let mut bytes = Vec::new();
                let result = async {
                    let file = match tokio::fs::File::open(&path).await {
                        Ok(file) => file,
                        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
                        Err(error) => return Err(error.into()),
                    };
                    file.take(MAX_BYTES + 1).read_to_end(&mut bytes).await?;
                    ensure!(
                        (bytes.len() as u64) <= MAX_BYTES,
                        "viewer leases file too large"
                    );
                    Ok(())
                }
                .await;
                let snapshot = result.is_ok().then_some(bytes);
                if snapshot == previous {
                    let mut leases = self.0.write();
                    leases.retain(|_, rows| {
                        rows.retain(|_, lease| {
                            if lease.active() && lease.owner.is_none_or(Owner::alive) {
                                true
                            } else {
                                lease.cancelled.cancel();
                                false
                            }
                        });
                        !rows.is_empty()
                    });
                    continue;
                }
                let grants =
                    result.and_then(|()| parse_grants(snapshot.as_deref().unwrap_or_default()));
                if grants.is_err() {
                    log::warn!("Invalid or unreadable viewer leases snapshot; access withdrawn");
                }
                self.replace(grants.unwrap_or_default());
                previous = snapshot;
            }
        })
    }

    fn replace(&self, grants: GrantMap) {
        let now = unix_now();
        let instant = Instant::now();
        let mut old = self.0.write();
        let mut updated = HashMap::new();
        for (peer, publications) in grants {
            for (publication, (expires_unix, owner)) in publications {
                if owner.is_some_and(|owner| !owner.alive()) {
                    continue;
                }
                let Some(deadline) = Duration::from_secs(expires_unix)
                    .checked_sub(now)
                    .and_then(|ttl| instant.checked_add(ttl))
                    .filter(|deadline| *deadline > instant)
                else {
                    continue;
                };
                let retained = old
                    .get_mut(&peer)
                    .and_then(|leases| leases.remove(&publication))
                    .filter(|lease| {
                        if lease.expires_unix == expires_unix && lease.owner == owner {
                            true
                        } else {
                            lease.cancelled.cancel();
                            false
                        }
                    });
                updated.entry(peer).or_insert_with(HashMap::new).insert(
                    publication,
                    retained.unwrap_or_else(|| ViewerLease {
                        expires_unix,
                        owner,
                        deadline,
                        cancelled: CancellationToken::new(),
                    }),
                );
            }
        }
        for lease in old.values().flat_map(HashMap::values) {
            lease.cancelled.cancel();
        }
        *old = updated;
    }
}

fn unix_now() -> Duration {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
}

type GrantMap = HashMap<PeerId, HashMap<String, (u64, Option<Owner>)>>;

fn parse_grants(bytes: &[u8]) -> Result<GrantMap> {
    let mut result = HashMap::new();
    if bytes.is_empty() {
        return Ok(result);
    }
    for grant in serde_json::from_slice::<Vec<Grant>>(bytes)? {
        ensure!(
            is_viewer_publication(&grant.publication),
            "invalid viewer publication"
        );
        let peer = grant.peer_id.parse::<PeerId>()?;
        let previous = result
            .entry(peer)
            .or_insert_with(HashMap::new)
            .insert(grant.publication, (grant.expires_unix, grant.owner));
        ensure!(previous.is_none(), "duplicate viewer lease");
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "qtz-viewer-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const B: &str = "qtz-viewer-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    #[tokio::test]
    async fn a_lease_held_during_revocation_ends_without_cancelling_a_second_viewer() {
        let peer = PeerId::random();
        let other = PeerId::random();
        let expires = unix_now().as_secs() + 60;
        let leases = ViewerLeases::default();
        leases.replace(HashMap::from([(
            peer,
            HashMap::from([(A.into(), (expires, None)), (B.into(), (expires, None))]),
        )]));
        let opening_a = leases.for_publication(peer, A).unwrap();
        let opened_b = leases.for_publication(peer, B).unwrap();
        assert!(leases.for_publication(other, A).is_none());
        leases.replace(HashMap::from([(
            peer,
            HashMap::from([(B.into(), (expires, None))]),
        )]));
        tokio::time::timeout(Duration::from_millis(100), opening_a.ended())
            .await
            .unwrap();
        assert!(leases.for_publication(peer, A).is_none());
        assert!(leases.for_publication(peer, B).is_some());
        assert!(opened_b.active());
    }

    #[test]
    fn rejects_duplicate_or_non_generated_publications_and_never_admits_expired_leases() {
        let peer = PeerId::random();
        let row = |publication| serde_json::json!({"peer_id":peer.to_string(), "publication":publication, "expires_unix":1});
        assert!(parse_grants(&serde_json::to_vec(&[row("other")]).unwrap()).is_err());
        assert!(parse_grants(&serde_json::to_vec(&[row(A), row(A)]).unwrap()).is_err());
        let leases = ViewerLeases::default();
        leases.replace(parse_grants(&serde_json::to_vec(&[row(A)]).unwrap()).unwrap());
        assert!(!leases.can_discover(peer));
    }
}
