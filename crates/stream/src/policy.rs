use std::{collections::HashSet, fmt, sync::Arc};

use libp2p_identity::PeerId;
use parking_lot::RwLock;

pub type SharedPeerAllowList = Arc<RwLock<HashSet<PeerId>>>;

#[derive(Debug, Clone)]
pub(crate) enum GlobalAllowPolicy {
    AllowAll,
    PeerSet(SharedPeerAllowList),
}

impl GlobalAllowPolicy {
    pub(crate) fn allow_all() -> Self {
        Self::AllowAll
    }

    pub(crate) fn peer_set(peers: SharedPeerAllowList) -> Self {
        Self::PeerSet(peers)
    }
}

#[derive(Clone, Default)]
pub enum ProtocolAllowList {
    // `*` in config / API terms: reuse the outer global allow list as-is.
    #[default]
    InheritGlobal,
    PeerSet(SharedPeerAllowList),
    GlobalOr(Arc<dyn Fn(PeerId) -> bool + Send + Sync>),
}

impl fmt::Debug for ProtocolAllowList {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InheritGlobal => f.write_str("InheritGlobal"),
            Self::PeerSet(peers) => f.debug_tuple("PeerSet").field(peers).finish(),
            Self::GlobalOr(_) => f.write_str("GlobalOr(..)"),
        }
    }
}

impl ProtocolAllowList {
    /// Admit an additional, scoped role on this listener only. Never extends global trust.
    pub fn global_or(check: impl Fn(PeerId) -> bool + Send + Sync + 'static) -> Self {
        Self::GlobalOr(Arc::new(check))
    }

    pub fn inherit_global() -> Self {
        Self::InheritGlobal
    }

    pub fn peer_set(peers: SharedPeerAllowList) -> Self {
        Self::PeerSet(peers)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthorizationRejectReason {
    RejectedByGlobalAllowList,
    RejectedByProtocolAllowList,
}

pub(crate) fn authorize_inbound(
    global_allow_policy: &GlobalAllowPolicy,
    protocol_allow_list: &ProtocolAllowList,
    peer_id: PeerId,
) -> Result<(), AuthorizationRejectReason> {
    let globally_allowed = match global_allow_policy {
        GlobalAllowPolicy::AllowAll => true,
        GlobalAllowPolicy::PeerSet(peers) => peers.read().contains(&peer_id),
    };
    if !globally_allowed {
        return match protocol_allow_list {
            ProtocolAllowList::GlobalOr(check) if check(peer_id) => Ok(()),
            _ => Err(AuthorizationRejectReason::RejectedByGlobalAllowList),
        };
    }

    match protocol_allow_list {
        ProtocolAllowList::InheritGlobal | ProtocolAllowList::GlobalOr(_) => Ok(()),
        ProtocolAllowList::PeerSet(peers) => peers
            .read()
            .contains(&peer_id)
            .then_some(())
            .ok_or(AuthorizationRejectReason::RejectedByProtocolAllowList),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shared_allow_list(peers: impl IntoIterator<Item = PeerId>) -> SharedPeerAllowList {
        Arc::new(RwLock::new(peers.into_iter().collect()))
    }

    #[test]
    fn inherit_global_allows_when_peer_is_globally_allowed() {
        let peer = PeerId::random();
        let global = GlobalAllowPolicy::peer_set(shared_allow_list([peer]));

        assert_eq!(
            authorize_inbound(&global, &ProtocolAllowList::inherit_global(), peer),
            Ok(())
        );
    }

    #[test]
    fn global_allow_list_rejects_before_protocol_allow_list() {
        let peer = PeerId::random();
        let global = GlobalAllowPolicy::peer_set(shared_allow_list([]));
        let protocol = ProtocolAllowList::peer_set(shared_allow_list([peer]));

        assert_eq!(
            authorize_inbound(&global, &protocol, peer),
            Err(AuthorizationRejectReason::RejectedByGlobalAllowList)
        );
    }

    #[test]
    fn protocol_allow_list_can_be_stricter_than_global() {
        let peer = PeerId::random();
        let global = GlobalAllowPolicy::peer_set(shared_allow_list([peer]));
        let protocol = ProtocolAllowList::peer_set(shared_allow_list([]));

        assert_eq!(
            authorize_inbound(&global, &protocol, peer),
            Err(AuthorizationRejectReason::RejectedByProtocolAllowList)
        );
    }

    #[test]
    fn scoped_role_does_not_change_the_default_or_stricter_policy() {
        let guest = PeerId::random();
        let admin = PeerId::random();
        let policy = GlobalAllowPolicy::peer_set(shared_allow_list([admin]));
        let viewer = ProtocolAllowList::global_or(move |p| p == guest);
        assert!(authorize_inbound(&policy, &viewer, guest).is_ok());
        assert!(authorize_inbound(&policy, &viewer, admin).is_ok());
        assert!(authorize_inbound(&policy, &viewer, PeerId::random()).is_err());
        assert!(authorize_inbound(&policy, &ProtocolAllowList::inherit_global(), guest).is_err());
        assert!(
            authorize_inbound(
                &policy,
                &ProtocolAllowList::peer_set(shared_allow_list([])),
                admin
            )
            .is_err()
        );
    }

    #[test]
    fn allow_all_global_policy_skips_global_peer_check() {
        let peer = PeerId::random();

        assert_eq!(
            authorize_inbound(
                &GlobalAllowPolicy::allow_all(),
                &ProtocolAllowList::inherit_global(),
                peer,
            ),
            Ok(())
        );
    }
}
