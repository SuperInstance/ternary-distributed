#![forbid(unsafe_code)]

//! Distributed systems primitives for ternary protocols.
//!
//! Provides node management, gossip propagation, vector clocks, partition detection,
//! consensus, and anti-entropy synchronization — all built around the ternary value
//! space {-1, 0, +1}.
//!
//! # Example (mirrors the README Quick Start)
//!
//! ```
//! use ternary_distributed::*;
//!
//! // Build a 5-node cluster
//! let mut gossip = GossipProtocol::new();
//! for i in 1..=5u64 {
//!     let mut node = TernaryNode::new(i);
//!     for j in 1..=5u64 {
//!         if i != j {
//!             node.add_peer(j);
//!         }
//!     }
//!     gossip.add_node(node);
//! }
//!
//! // Seed node 1 with positive state
//! gossip.nodes.get_mut(&1).unwrap().set_state(Trit::Pos);
//!
//! // Run gossip until convergence
//! assert!(gossip.run_until_converged(20).is_some());
//! assert!(gossip.is_converged());
//!
//! // Consensus
//! let mut cp = ConsensusProtocol::new(&[1, 2, 3, 4, 5]);
//! let proposal = cp.prepare(1);
//! for i in 1..=5u64 {
//!     cp.promise(i, proposal);
//! }
//! cp.accept(1, proposal, Vote::Positive);
//! cp.accept(2, proposal, Vote::Positive);
//! cp.accept(3, proposal, Vote::Positive);
//! assert_eq!(cp.decide(), Some(Vote::Positive));
//!
//! // Partition detection
//! let mut pd = PartitionDetector::new(5, 3);
//! for i in 1..=5u64 {
//!     pd.heartbeat(i);
//! }
//! pd.advance_round();
//! assert!(pd.has_quorum());
//! ```

use std::collections::{HashMap, HashSet};

/// A ternary value: Negative (-1), Zero (0), or Positive (+1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Trit {
    Neg = -1,
    Zero = 0,
    Pos = 1,
}

impl Trit {
    pub fn from_i8(v: i8) -> Option<Self> {
        match v {
            -1 => Some(Trit::Neg),
            0 => Some(Trit::Zero),
            1 => Some(Trit::Pos),
            _ => None,
        }
    }

    pub fn to_i8(self) -> i8 {
        self as i8
    }
}

/// Unique identifier for a node in the distributed system.
pub type NodeId = u64;

/// A node in a ternary distributed system.
///
/// Each node holds a ternary state and participates in gossip, consensus,
/// and anti-entropy protocols.
#[derive(Debug, Clone)]
pub struct TernaryNode {
    pub id: NodeId,
    pub state: Trit,
    pub peers: HashSet<NodeId>,
    pub vector_clock: VectorClock,
    pub is_alive: bool,
}

impl TernaryNode {
    pub fn new(id: NodeId) -> Self {
        Self {
            id,
            state: Trit::Zero,
            peers: HashSet::new(),
            vector_clock: VectorClock::new(),
            is_alive: true,
        }
    }

    pub fn with_state(id: NodeId, state: Trit) -> Self {
        Self {
            id,
            state,
            peers: HashSet::new(),
            vector_clock: VectorClock::new(),
            is_alive: true,
        }
    }

    pub fn add_peer(&mut self, peer_id: NodeId) {
        if peer_id != self.id {
            self.peers.insert(peer_id);
        }
    }

    pub fn remove_peer(&mut self, peer_id: NodeId) {
        self.peers.remove(&peer_id);
    }

    pub fn set_state(&mut self, state: Trit) {
        self.state = state;
        self.vector_clock.increment(self.id);
    }
}

/// Gossip in which each node keeps the causally newest state it has seen.
///
/// A state with a later vector clock replaces an earlier one, `Zero` included.
/// States whose clocks are equal or concurrent are joined as
/// `Zero < Neg < Pos`, so an explicit opinion beats none and `Pos` wins a tie.
/// Dead nodes (`is_alive == false`) neither send nor receive.
#[derive(Debug, Clone)]
pub struct GossipProtocol {
    pub nodes: HashMap<NodeId, TernaryNode>,
    pub round: u64,
}

impl GossipProtocol {
    pub fn new() -> Self {
        Self {
            nodes: HashMap::new(),
            round: 0,
        }
    }

    pub fn add_node(&mut self, node: TernaryNode) {
        self.nodes.insert(node.id, node);
    }

    /// One synchronous round: every node pulls from its peers as they were at
    /// the start of the round. Returns how many nodes changed state or clock.
    pub fn run_round(&mut self) -> u32 {
        let seen: HashMap<NodeId, (Trit, VectorClock)> = self
            .nodes
            .iter()
            .filter(|(_, n)| n.is_alive)
            .map(|(id, n)| (*id, (n.state, n.vector_clock.clone())))
            .collect();

        let mut updates = 0u32;
        for node in self.nodes.values_mut().filter(|n| n.is_alive) {
            let mut changed = false;
            for (state, clock) in node.peers.iter().filter_map(|p| seen.get(p)) {
                changed |= absorb(&mut node.state, &mut node.vector_clock, *state, clock);
            }
            updates = updates.saturating_add(u32::from(changed));
        }

        self.round = self.round.saturating_add(1);
        updates
    }

    /// Runs rounds until nothing changes. `Some(rounds)` if all alive nodes then
    /// agree; `None` if they do not (the peers do not connect them) or
    /// `max_rounds` was not enough.
    pub fn run_until_converged(&mut self, max_rounds: u64) -> Option<u64> {
        for i in 0..max_rounds {
            if self.run_round() == 0 {
                return self.is_converged().then_some(i + 1);
            }
        }
        None
    }

    /// Whether all alive nodes hold the same state.
    pub fn is_converged(&self) -> bool {
        let states: HashSet<Trit> = self
            .nodes
            .values()
            .filter(|n| n.is_alive)
            .map(|n| n.state)
            .collect();
        states.len() <= 1
    }
}

impl Default for GossipProtocol {
    fn default() -> Self {
        Self::new()
    }
}

/// Merges another `(state, clock)` into this one. Returns whether it changed.
/// Each change raises the clock, or keeps it and raises the state's rank, so
/// repeated merging stops.
fn absorb(state: &mut Trit, clock: &mut VectorClock, other: Trit, seen: &VectorClock) -> bool {
    fn rank(t: Trit) -> u8 {
        match t {
            Trit::Zero => 0,
            Trit::Neg => 1,
            Trit::Pos => 2,
        }
    }
    if seen.happened_before(clock) {
        return false;
    }
    if clock.happened_before(seen) {
        *state = other;
        *clock = seen.clone();
        return true;
    }
    let merged = clock.merge(seen);
    let joined = if rank(other) > rank(*state) {
        other
    } else {
        *state
    };
    let changed = joined != *state || merged != *clock;
    *state = joined;
    *clock = merged;
    changed
}

/// Vector clock for tracking causal ordering in ternary distributed systems.
///
/// Maps node IDs to monotonically increasing counters. Two vector clocks can
/// be compared to determine happened-before, concurrent, or equal relationships.
#[derive(Debug, Clone)]
pub struct VectorClock {
    pub counters: HashMap<NodeId, u64>,
}

/// A missing counter and a counter of zero are the same.
impl PartialEq for VectorClock {
    fn eq(&self, other: &Self) -> bool {
        let covers = |a: &Self, b: &Self| a.counters.keys().all(|&k| a.get(k) == b.get(k));
        covers(self, other) && covers(other, self)
    }
}

impl Eq for VectorClock {}

impl VectorClock {
    pub fn new() -> Self {
        Self {
            counters: HashMap::new(),
        }
    }

    pub fn increment(&mut self, node_id: NodeId) -> u64 {
        let counter = self.counters.entry(node_id).or_insert(0);
        *counter = counter.saturating_add(1);
        *counter
    }

    pub fn get(&self, node_id: NodeId) -> u64 {
        *self.counters.get(&node_id).unwrap_or(&0)
    }

    pub fn merge(&self, other: &VectorClock) -> VectorClock {
        let mut merged = self.counters.clone();
        for (node_id, counter) in &other.counters {
            let entry = merged.entry(*node_id).or_insert(0);
            *entry = (*entry).max(*counter);
        }
        VectorClock { counters: merged }
    }

    /// Returns true if self happened-before other.
    pub fn happened_before(&self, other: &VectorClock) -> bool {
        let all_keys: HashSet<NodeId> = self
            .counters
            .keys()
            .chain(other.counters.keys())
            .copied()
            .collect();

        let mut at_least_one_less = false;
        for key in &all_keys {
            let s = self.get(*key);
            let o = other.get(*key);
            if s > o {
                return false;
            }
            if s < o {
                at_least_one_less = true;
            }
        }
        at_least_one_less
    }

    /// Returns true if self and other are concurrent (neither happened-before the other).
    pub fn is_concurrent(&self, other: &VectorClock) -> bool {
        !self.happened_before(other) && !other.happened_before(self) && self != other
    }
}

impl Default for VectorClock {
    fn default() -> Self {
        Self::new()
    }
}

impl PartialOrd for VectorClock {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        if self == other {
            Some(std::cmp::Ordering::Equal)
        } else if self.happened_before(other) {
            Some(std::cmp::Ordering::Less)
        } else if other.happened_before(self) {
            Some(std::cmp::Ordering::Greater)
        } else {
            None // concurrent
        }
    }
}

/// Partition detector identifies network splits by tracking node reachability.
///
/// Maintains a heartbeat map. Nodes that haven't been heard from within
/// `timeout_rounds` are considered partitioned. The detector then checks
/// if the remaining reachable nodes form a quorum.
#[derive(Debug, Clone)]
pub struct PartitionDetector {
    pub last_seen: HashMap<NodeId, u64>,
    pub timeout_rounds: u64,
    pub current_round: u64,
    pub total_nodes: usize,
}

impl PartitionDetector {
    pub fn new(total_nodes: usize, timeout_rounds: u64) -> Self {
        Self {
            last_seen: HashMap::new(),
            timeout_rounds,
            current_round: 0,
            total_nodes,
        }
    }

    pub fn heartbeat(&mut self, node_id: NodeId) {
        self.last_seen.insert(node_id, self.current_round);
    }

    pub fn advance_round(&mut self) {
        self.current_round = self.current_round.saturating_add(1);
    }

    pub fn is_alive(&self, node_id: NodeId) -> bool {
        self.last_seen
            .get(&node_id)
            .map(|&r| self.current_round.saturating_sub(r) <= self.timeout_rounds)
            .unwrap_or(false)
    }

    pub fn alive_nodes(&self) -> Vec<NodeId> {
        let mut ids: Vec<NodeId> = self
            .last_seen
            .keys()
            .filter(|&&id| self.is_alive(id))
            .copied()
            .collect();
        ids.sort_unstable();
        ids
    }

    pub fn partitioned_nodes(&self) -> Vec<NodeId> {
        let mut ids: Vec<NodeId> = self
            .last_seen
            .keys()
            .filter(|&&id| !self.is_alive(id))
            .copied()
            .collect();
        ids.sort_unstable();
        ids
    }

    pub fn has_quorum(&self) -> bool {
        // More distinct senders than `total_nodes` means the count is wrong,
        // so no majority can be claimed.
        self.last_seen.len() <= self.total_nodes && self.alive_nodes().len() > self.total_nodes / 2
    }

    pub fn is_partitioned(&self) -> bool {
        !self.has_quorum()
    }
}

/// A ternary vote: Negative (-1), Abstain (0), or Positive (+1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Vote {
    Negative,
    Abstain,
    Positive,
}

impl Vote {
    pub fn to_trit(self) -> Trit {
        match self {
            Vote::Negative => Trit::Neg,
            Vote::Abstain => Trit::Zero,
            Vote::Positive => Trit::Pos,
        }
    }

    pub fn from_trit(t: Trit) -> Self {
        match t {
            Trit::Neg => Vote::Negative,
            Trit::Zero => Vote::Abstain,
            Trit::Pos => Vote::Positive,
        }
    }
}

/// Single-decree Paxos rules applied to one in-memory table. There are no
/// messages, persistence or crashes: the caller plays every role. Once
/// [`Self::decide`] returns a value it never changes.
///
/// To propose: [`Self::prepare`] a number, collect [`Self::promise`] from a
/// majority, then [`Self::accept`]. A proposer must re-propose the value of the
/// highest-numbered proposal already accepted among those that promised
/// ([`Self::required_value`]); `accept` refuses anything else.
#[derive(Debug, Clone)]
pub struct ConsensusProtocol {
    nodes: HashSet<NodeId>,
    promised: HashMap<NodeId, u64>,
    accepted: HashMap<NodeId, (u64, Vote)>,
    promises: HashMap<u64, HashSet<NodeId>>,
    reported: HashMap<u64, (u64, Vote)>,
    /// The value of each proposal and everyone who has accepted it.
    proposed: HashMap<u64, (Vote, HashSet<NodeId>)>,
    chosen: Option<Vote>,
    proposal_counter: u64,
}

impl ConsensusProtocol {
    pub fn new(nodes: &[NodeId]) -> Self {
        Self {
            nodes: nodes.iter().copied().collect(),
            promised: HashMap::new(),
            accepted: HashMap::new(),
            promises: HashMap::new(),
            reported: HashMap::new(),
            proposed: HashMap::new(),
            chosen: None,
            proposal_counter: 0,
        }
    }

    /// A majority of the distinct nodes.
    pub fn quorum_size(&self) -> usize {
        self.nodes.len() / 2 + 1
    }

    /// A new proposal number, or 0 (refused) for an unknown proposer.
    pub fn prepare(&mut self, proposer: NodeId) -> u64 {
        if !self.nodes.contains(&proposer) {
            return 0;
        }
        match self.proposal_counter.checked_add(1) {
            Some(n) => {
                self.proposal_counter = n;
                n
            }
            None => 0,
        }
    }

    pub fn promise(&mut self, acceptor: NodeId, proposal_num: u64) -> bool {
        if proposal_num == 0
            || !self.nodes.contains(&acceptor)
            || self.promised.get(&acceptor) > Some(&proposal_num)
        {
            return false;
        }
        self.promised.insert(acceptor, proposal_num);
        self.proposal_counter = self.proposal_counter.max(proposal_num);
        self.promises
            .entry(proposal_num)
            .or_default()
            .insert(acceptor);
        // Fixed once the proposal has a value.
        if !self.proposed.contains_key(&proposal_num) {
            if let Some(&earlier) = self.accepted.get(&acceptor) {
                let best = self.reported.entry(proposal_num).or_insert(earlier);
                if earlier.0 > best.0 {
                    *best = earlier;
                }
            }
        }
        true
    }

    /// The value this proposal is bound to, if any.
    pub fn required_value(&self, proposal_num: u64) -> Option<Vote> {
        self.proposed
            .get(&proposal_num)
            .map(|p| p.0)
            .or_else(|| self.reported.get(&proposal_num).map(|r| r.1))
    }

    /// Refused without a majority of promises for the number, after a higher
    /// promise, or with a value other than [`Self::required_value`].
    pub fn accept(&mut self, acceptor: NodeId, proposal_num: u64, value: Vote) -> bool {
        let quorum = self.quorum_size();
        if !self.nodes.contains(&acceptor)
            || self.promises.get(&proposal_num).map_or(0, HashSet::len) < quorum
            || self.promised.get(&acceptor) > Some(&proposal_num)
            || self
                .required_value(proposal_num)
                .is_some_and(|v| v != value)
        {
            return false;
        }
        self.promised.insert(acceptor, proposal_num);
        self.accepted.insert(acceptor, (proposal_num, value));
        // An acceptance counts even if the acceptor later moves on.
        let (_, voters) = self
            .proposed
            .entry(proposal_num)
            .or_insert_with(|| (value, HashSet::new()));
        voters.insert(acceptor);
        if voters.len() >= quorum {
            self.chosen.get_or_insert(value);
        }
        true
    }

    pub fn decide(&self) -> Option<Vote> {
        self.chosen
    }
}

/// Anti-entropy synchronization for repairing state divergence between nodes.
///
/// Compares vector clocks to detect conflicts. If clocks are concurrent,
/// applies a merge strategy. Otherwise, the lagging node adopts the leader's state.
#[derive(Debug, Clone)]
pub struct AntiEntropySync {
    pub nodes: HashMap<NodeId, TernaryNode>,
}

impl AntiEntropySync {
    pub fn new() -> Self {
        Self {
            nodes: HashMap::new(),
        }
    }

    pub fn add_node(&mut self, node: TernaryNode) {
        self.nodes.insert(node.id, node);
    }

    /// Merges the two nodes by the gossip rule and shares their peer lists.
    /// `None` if either node is unknown; otherwise whether a state or clock
    /// changed. A dead node is left alone.
    pub fn sync_pair(&mut self, node_a: NodeId, node_b: NodeId) -> Option<bool> {
        let mut a = self.nodes.get(&node_a)?.clone();
        let mut b = self.nodes.get(&node_b)?.clone();
        if node_a == node_b || !a.is_alive || !b.is_alive {
            return Some(false);
        }
        let mut changed = absorb(&mut a.state, &mut a.vector_clock, b.state, &b.vector_clock);
        changed |= absorb(&mut b.state, &mut b.vector_clock, a.state, &a.vector_clock);
        let peers: Vec<NodeId> = a.peers.union(&b.peers).copied().collect();
        for p in peers {
            a.add_peer(p);
            b.add_peer(p);
        }
        self.nodes.insert(node_a, a);
        self.nodes.insert(node_b, b);
        Some(changed)
    }

    /// One pass over connected pairs; returns how many pairs changed. One pass
    /// may not bring all nodes into agreement.
    pub fn sync_all(&mut self) -> u32 {
        let mut node_ids: Vec<NodeId> = self.nodes.keys().copied().collect();
        node_ids.sort_unstable();
        let mut changes = 0u32;

        for (i, &a_id) in node_ids.iter().enumerate() {
            for &b_id in &node_ids[i + 1..] {
                let connected = self.nodes[&a_id].peers.contains(&b_id)
                    || self.nodes[&b_id].peers.contains(&a_id);
                if connected && self.sync_pair(a_id, b_id) == Some(true) {
                    changes = changes.saturating_add(1);
                }
            }
        }

        changes
    }
}

impl Default for AntiEntropySync {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_trit_from_i8() {
        assert_eq!(Trit::from_i8(-1), Some(Trit::Neg));
        assert_eq!(Trit::from_i8(0), Some(Trit::Zero));
        assert_eq!(Trit::from_i8(1), Some(Trit::Pos));
        assert_eq!(Trit::from_i8(2), None);
    }

    #[test]
    fn test_trit_to_i8() {
        assert_eq!(Trit::Neg.to_i8(), -1);
        assert_eq!(Trit::Zero.to_i8(), 0);
        assert_eq!(Trit::Pos.to_i8(), 1);
    }

    #[test]
    fn test_ternary_node_new() {
        let node = TernaryNode::new(1);
        assert_eq!(node.id, 1);
        assert_eq!(node.state, Trit::Zero);
        assert!(node.peers.is_empty());
        assert!(node.is_alive);
    }

    #[test]
    fn test_ternary_node_add_peer() {
        let mut node = TernaryNode::new(1);
        node.add_peer(2);
        node.add_peer(3);
        assert!(node.peers.contains(&2));
        assert!(node.peers.contains(&3));
        assert_eq!(node.peers.len(), 2);
    }

    #[test]
    fn test_ternary_node_no_self_peer() {
        let mut node = TernaryNode::new(1);
        node.add_peer(1);
        assert!(node.peers.is_empty());
    }

    #[test]
    fn test_ternary_node_set_state() {
        let mut node = TernaryNode::new(1);
        node.set_state(Trit::Pos);
        assert_eq!(node.state, Trit::Pos);
        assert_eq!(node.vector_clock.get(1), 1);
        node.set_state(Trit::Neg);
        assert_eq!(node.state, Trit::Neg);
        assert_eq!(node.vector_clock.get(1), 2);
    }

    #[test]
    fn test_vector_clock_increment() {
        let mut vc = VectorClock::new();
        assert_eq!(vc.increment(1), 1);
        assert_eq!(vc.increment(1), 2);
        assert_eq!(vc.increment(2), 1);
    }

    #[test]
    fn test_vector_clock_happened_before() {
        let mut vc1 = VectorClock::new();
        vc1.increment(1);
        let mut vc2 = VectorClock::new();
        vc2.increment(1);
        vc2.increment(1);
        assert!(vc1.happened_before(&vc2));
        assert!(!vc2.happened_before(&vc1));
    }

    #[test]
    fn test_vector_clock_concurrent() {
        let mut vc1 = VectorClock::new();
        vc1.increment(1);
        let mut vc2 = VectorClock::new();
        vc2.increment(2);
        assert!(vc1.is_concurrent(&vc2));
        assert!(vc2.is_concurrent(&vc1));
    }

    #[test]
    fn test_vector_clock_merge() {
        let mut vc1 = VectorClock::new();
        vc1.increment(1);
        let mut vc2 = VectorClock::new();
        vc2.increment(2);
        let merged = vc1.merge(&vc2);
        assert_eq!(merged.get(1), 1);
        assert_eq!(merged.get(2), 1);
    }

    #[test]
    fn test_vector_clock_partial_ord() {
        let mut vc1 = VectorClock::new();
        vc1.increment(1);
        let mut vc2 = VectorClock::new();
        vc2.increment(1);
        vc2.increment(2);
        assert!(vc1 < vc2);
        assert!(vc2 > vc1);
    }

    #[test]
    fn test_gossip_single_round() {
        let mut gossip = GossipProtocol::new();
        let mut n1 = TernaryNode::with_state(1, Trit::Pos);
        n1.add_peer(2);
        let mut n2 = TernaryNode::new(2);
        n2.add_peer(1);
        gossip.add_node(n1);
        gossip.add_node(n2);
        let updates = gossip.run_round();
        assert!(updates > 0);
        assert!(gossip.is_converged());
    }

    #[test]
    fn test_gossip_converged() {
        let mut gossip = GossipProtocol::new();
        let mut n1 = TernaryNode::with_state(1, Trit::Pos);
        n1.add_peer(2);
        let mut n2 = TernaryNode::with_state(2, Trit::Pos);
        n2.add_peer(1);
        gossip.add_node(n1);
        gossip.add_node(n2);
        let rounds = gossip.run_until_converged(10);
        assert_eq!(rounds, Some(1));
        assert!(gossip.is_converged());
    }

    #[test]
    fn test_partition_detector_alive() {
        let mut pd = PartitionDetector::new(3, 2);
        pd.heartbeat(1);
        pd.heartbeat(2);
        pd.heartbeat(3);
        assert!(pd.is_alive(1));
        assert!(pd.is_alive(2));
        assert!(pd.is_alive(3));
    }

    #[test]
    fn test_partition_detector_timeout() {
        let mut pd = PartitionDetector::new(3, 1);
        pd.heartbeat(1);
        pd.heartbeat(2);
        pd.heartbeat(3);
        pd.advance_round();
        pd.advance_round();
        assert!(!pd.is_alive(1));
        assert_eq!(pd.partitioned_nodes().len(), 3);
    }

    #[test]
    fn test_partition_detector_quorum() {
        let mut pd = PartitionDetector::new(3, 2);
        pd.heartbeat(1);
        pd.heartbeat(2);
        assert!(pd.has_quorum());
        assert!(!pd.is_partitioned());
    }

    #[test]
    fn test_partition_detector_no_quorum() {
        let mut pd = PartitionDetector::new(5, 2);
        pd.heartbeat(1);
        pd.heartbeat(2);
        assert!(!pd.has_quorum());
        assert!(pd.is_partitioned());
    }

    #[test]
    fn test_partition_detector_timeout_boundary() {
        // is_alive uses `current_round - last_seen <= timeout`. Verify the
        // exact boundary: alive at exactly `timeout_rounds`, dead one round
        // later. Also exercise alive_nodes() vs partitioned_nodes().
        let mut pd = PartitionDetector::new(3, 2);
        pd.heartbeat(1);
        pd.heartbeat(2);
        pd.heartbeat(3);

        // Advance to exactly the timeout: still alive.
        pd.advance_round(); // round 1
        pd.advance_round(); // round 2
        assert_eq!(pd.current_round, 2);
        assert!(pd.is_alive(1));
        assert_eq!(pd.alive_nodes().len(), 3);
        assert_eq!(pd.partitioned_nodes().len(), 0);

        // One more round: now timed out.
        pd.advance_round(); // round 3
        assert!(!pd.is_alive(1));
        assert_eq!(pd.alive_nodes().len(), 0);
        assert_eq!(pd.partitioned_nodes().len(), 3);
    }

    #[test]
    fn test_partition_detector_unknown_node_not_alive() {
        // A node we have never heard from is not alive and not counted.
        let pd = PartitionDetector::new(3, 2);
        assert!(!pd.is_alive(99));
        assert_eq!(pd.alive_nodes().len(), 0);
    }

    #[test]
    fn test_partition_detector_quorum_strict_majority() {
        // has_quorum requires a STRICT majority (alive*2 > total).
        let mut pd = PartitionDetector::new(4, 5);
        pd.heartbeat(1);
        pd.heartbeat(2);
        assert_eq!(pd.alive_nodes().len(), 2);
        assert!(!pd.has_quorum(), "2 of 4 is exactly half, not a quorum");
        pd.heartbeat(3);
        assert!(pd.has_quorum(), "3 of 4 is a strict majority");
    }

    #[test]
    fn test_consensus_prepare_promise() {
        let mut cp = ConsensusProtocol::new(&[1, 2, 3]);
        let proposal = cp.prepare(1);
        assert!(proposal > 0);
        assert!(cp.promise(1, proposal));
        assert!(cp.promise(2, proposal));
        assert!(cp.promise(3, proposal));
    }

    #[test]
    fn test_consensus_accept_decide() {
        let mut cp = ConsensusProtocol::new(&[1, 2, 3]);
        let proposal = cp.prepare(1);
        cp.promise(1, proposal);
        cp.promise(2, proposal);
        cp.promise(3, proposal);
        cp.accept(1, proposal, Vote::Positive);
        cp.accept(2, proposal, Vote::Positive);
        cp.accept(3, proposal, Vote::Positive);
        assert_eq!(cp.decide(), Some(Vote::Positive));
    }

    #[test]
    fn test_consensus_negative_decision() {
        let mut cp = ConsensusProtocol::new(&[1, 2, 3]);
        let p = cp.prepare(1);
        cp.promise(1, p);
        cp.promise(2, p);
        assert!(cp.accept(1, p, Vote::Negative));
        assert!(!cp.accept(2, p, Vote::Abstain));
        assert!(cp.accept(2, p, Vote::Negative));
        assert_eq!(cp.decide(), Some(Vote::Negative));
    }

    #[test]
    fn test_consensus_no_quorum() {
        let cp = ConsensusProtocol::new(&[1, 2, 3]);
        assert_eq!(cp.decide(), None);
    }

    #[test]
    fn test_consensus_decide_ignores_non_quorum_reproposal() {
        // Regression: an earlier proposal that reached quorum must still be
        // reported as chosen even if a later, higher-numbered proposal is
        // accepted by fewer than a quorum of acceptors. Previously decide()
        // keyed off the absolute max proposal number and returned None here.
        let mut cp = ConsensusProtocol::new(&[1, 2, 3, 4, 5]); // quorum = 3
        let p1 = cp.prepare(1);
        for i in 1..=5 {
            cp.promise(i, p1);
        }
        // Proposal 1 reaches a quorum of Positive accepts => value is chosen.
        cp.accept(1, p1, Vote::Positive);
        cp.accept(2, p1, Vote::Positive);
        cp.accept(3, p1, Vote::Positive);
        assert_eq!(cp.decide(), Some(Vote::Positive));

        // A re-proposal with a higher number that fails to reach quorum must
        // NOT mask the already-chosen value.
        let p2 = cp.prepare(1);
        assert!(p2 > p1);
        cp.accept(4, p2, Vote::Negative); // only 1 accept for proposal 2
        assert_eq!(cp.decide(), Some(Vote::Positive));
    }

    #[test]
    fn test_consensus_promise_rejects_lower_proposal() {
        // promise() must reject any proposal numbered lower than the highest
        // already promised (Paxos ballot invariant).
        let mut cp = ConsensusProtocol::new(&[1, 2, 3]);
        assert!(cp.promise(1, 5));
        assert!(!cp.promise(1, 3)); // lower => rejected
        assert!(cp.promise(1, 5)); // equal => allowed
        assert!(cp.promise(1, 7)); // higher => allowed
    }

    #[test]
    fn test_consensus_accept_rejects_below_promise() {
        let mut cp = ConsensusProtocol::new(&[1, 2, 3]);
        cp.promise(1, 5);
        assert!(!cp.accept(1, 5, Vote::Positive)); // no majority of promises
        cp.promise(2, 5);
        assert!(!cp.accept(1, 3, Vote::Positive)); // below promise
        assert!(cp.accept(1, 5, Vote::Positive));
    }

    #[test]
    fn test_anti_entropy_sync_pair() {
        // Construct an actual causal relationship: n2 has a tick on its own
        // counter, n1 has none, so vc(n1) happened-before vc(n2). Sync must
        // bring n1 forward to adopt n2's state and advance n1's clock.
        let mut sync = AntiEntropySync::new();
        let mut n1 = TernaryNode::with_state(1, Trit::Pos);
        n1.add_peer(2);
        let mut n2 = TernaryNode::with_state(2, Trit::Neg);
        n2.add_peer(1);
        n2.vector_clock.increment(2); // n2 is causally newer
        sync.add_node(n1);
        sync.add_node(n2);

        let changed = sync.sync_pair(1, 2);
        assert_eq!(changed, Some(true), "sync_pair should report a change");

        // n1 (behind) adopts n2's state; n2 (ahead) is unchanged.
        assert_eq!(sync.nodes.get(&1).unwrap().state, Trit::Neg);
        assert_eq!(sync.nodes.get(&2).unwrap().state, Trit::Neg);
        // Copying a state is not a new event.
        assert_eq!(sync.nodes[&1].vector_clock, sync.nodes[&2].vector_clock);
        assert!(sync.nodes.get(&1).unwrap().vector_clock.get(2) >= 1);
    }

    #[test]
    fn test_anti_entropy_sync_pair_concurrent() {
        // Two nodes with concurrent clocks (each ticked its own counter) must
        // reconcile to the dominant trit.
        let mut sync = AntiEntropySync::new();
        let mut n1 = TernaryNode::with_state(1, Trit::Pos);
        n1.add_peer(2);
        n1.vector_clock.increment(1);
        let mut n2 = TernaryNode::with_state(2, Trit::Neg);
        n2.add_peer(1);
        n2.vector_clock.increment(2);
        sync.add_node(n1);
        sync.add_node(n2);

        // Pos wins a tie.
        sync.sync_pair(1, 2);
        assert_eq!(sync.nodes.get(&1).unwrap().state, Trit::Pos);
        assert_eq!(sync.nodes.get(&2).unwrap().state, Trit::Pos);
    }

    #[test]
    fn test_anti_entropy_sync_pair_noop_when_equal() {
        // Identical state + clock: sync_pair must report no change and not
        // spuriously advance clocks.
        let mut sync = AntiEntropySync::new();
        let mut n1 = TernaryNode::with_state(1, Trit::Pos);
        n1.add_peer(2);
        n1.vector_clock.increment(1);
        let mut n2 = TernaryNode::with_state(2, Trit::Pos);
        n2.add_peer(1);
        n2.vector_clock.increment(1);
        sync.add_node(n1);
        sync.add_node(n2);

        let changed = sync.sync_pair(1, 2);
        assert_eq!(changed, Some(false));
    }

    #[test]
    fn test_vote_trit_conversion() {
        assert_eq!(Vote::Negative.to_trit(), Trit::Neg);
        assert_eq!(Vote::Abstain.to_trit(), Trit::Zero);
        assert_eq!(Vote::Positive.to_trit(), Trit::Pos);
        assert_eq!(Vote::from_trit(Trit::Neg), Vote::Negative);
        assert_eq!(Vote::from_trit(Trit::Zero), Vote::Abstain);
        assert_eq!(Vote::from_trit(Trit::Pos), Vote::Positive);
    }

    #[test]
    fn a_decision_never_changes() {
        let mut c = ConsensusProtocol::new(&[1, 2, 3]);
        let n = c.prepare(1);
        for a in 1..=3 {
            c.promise(a, n);
        }
        for a in 1..=3 {
            assert!(c.accept(a, n, Vote::Positive));
        }
        let m = c.prepare(2);
        for a in 1..=3 {
            c.promise(a, m);
        }
        assert!(!c.accept(1, m, Vote::Negative));
        assert_eq!(c.decide(), Some(Vote::Positive));
    }

    fn rng(mut seed: u64) -> impl FnMut(u64) -> u64 {
        move |m| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            (seed >> 33) % m
        }
    }

    /// Random schedules, with agreement checked by the test's own tally.
    #[test]
    fn random_schedules_choose_one_value() {
        let votes = [Vote::Negative, Vote::Abstain, Vote::Positive];
        let mut rnd = rng(3);
        let mut decided_runs = 0;
        for _ in 0..3000 {
            let mut c = ConsensusProtocol::new(&[0, 1, 2, 3, 4]);
            let mut taken: HashMap<u64, (Vote, HashSet<u64>)> = HashMap::new();
            let mut chosen = None;
            for _ in 0..80 {
                let (a, n) = (rnd(5), 1 + rnd(4));
                if rnd(2) == 0 {
                    c.promise(a, n);
                    continue;
                }
                let v = c.required_value(n).unwrap_or(votes[rnd(3) as usize]);
                if c.accept(a, n, v) {
                    let t = taken.entry(n).or_insert((v, HashSet::new()));
                    assert_eq!(t.0, v);
                    t.1.insert(a);
                    if t.1.len() >= 3 {
                        assert_eq!(*chosen.get_or_insert(v), v);
                    }
                }
                assert_eq!(c.decide(), chosen);
            }
            decided_runs += u32::from(chosen.is_some());
        }
        assert!(decided_runs > 100, "{decided_runs}");
    }

    #[test]
    fn gossip_converges_on_random_connected_graphs() {
        let trits = [Trit::Neg, Trit::Zero, Trit::Pos];
        let mut rnd = rng(11);
        for _ in 0..500 {
            let n = 2 + rnd(6);
            let mut g = GossipProtocol::new();
            for i in 0..n {
                let mut node = TernaryNode::with_state(i, trits[rnd(3) as usize]);
                node.add_peer((i + 1) % n); // a ring connects everyone
                node.add_peer(rnd(n));
                if rnd(2) == 0 {
                    node.set_state(trits[rnd(3) as usize]);
                }
                g.add_node(node);
            }
            assert!(g.run_until_converged(200).is_some());
            // A later Zero must reach everyone.
            g.nodes.get_mut(&0).unwrap().set_state(Trit::Zero);
            assert!(g.run_until_converged(200).is_some());
            assert!(g.nodes.values().all(|x| x.state == Trit::Zero));
        }
    }

    #[test]
    fn equal_clocks_still_sync_and_impossible_input_is_not_a_pass() {
        let mut s = AntiEntropySync::new();
        s.add_node(TernaryNode::with_state(1, Trit::Pos));
        s.add_node(TernaryNode::with_state(2, Trit::Neg));
        assert_eq!(s.sync_pair(1, 2), Some(true));
        assert_eq!(s.nodes[&1].state, s.nodes[&2].state);
        assert_eq!(s.sync_pair(1, 9), None);

        let mut pd = PartitionDetector::new(0, 1);
        pd.heartbeat(1);
        assert!(!pd.has_quorum());
    }
}
