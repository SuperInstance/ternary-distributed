# Ternary Distributed — Consensus, Gossip, and Synchronization over {−1, 0, +1}

**Ternary Distributed** provides distributed systems primitives — node management, gossip propagation, vector clocks, partition detection, single-decree Paxos rules, and anti-entropy synchronization — built natively on the ternary value space **T = {−1, 0, +1}**. Every node holds a ternary state, every protocol operates on trits, and every consensus decision is a ternary vote.

## Why It Matters

Standard distributed systems encode three-valued states (accept/reject/abstain, leader/follower/candidate, healthy/degraded/failed) into binary pairs or enums — an impedance mismatch that wastes bits and complicates wire protocols. Ternary distributed primitives eliminate this mismatch: three states are native, not emulated.

These are in-memory models for study and simulation. Nothing is sent over a network.

## How It Works

### Gossip Protocol (Epidemic Dissemination)

Each round, every node merges in what its peers held at the start of the round. A state with a later vector clock replaces an earlier one, `Zero` included. States with equal or concurrent clocks are joined as `Zero < Neg < Pos`, so ties go to **Pos**. Dead nodes neither send nor receive.

`run_until_converged` returns `Some(rounds)` when nothing changes and all alive nodes agree, and `None` otherwise. Nodes agree once the peer links connect them strongly and enough rounds have run. A round costs O(N × d) clock merges for average degree d.

### Vector Clocks (Causal Ordering)

Each node maintains a counter map. On every state change, the node increments its own counter:

```
VC[i] ← VC[i] + 1
```

Two vector clocks are compared element-wise:

```
A → B  (A happened-before B)  iff  ∀i: A[i] ≤ B[i]  and  ∃j: A[j] < B[j]
A ‖ B  (concurrent)            iff  ¬(A → B) ∧ ¬(B → A) ∧ A ≠ B
```

The vector clock defines a **partial order** on events. The dimensionality is O(N) — one counter per node. Comparison is O(N) in the worst case.

**Merge:** `merge(A, B)[i] = max(A[i], B[i])` — takes the causal history of both clocks.

**Complexity:** Increment O(1). Comparison O(N). Merge O(N).

### Partition Detection (Heartbeat Liveness)

Call `heartbeat` for each node you hear from. The detector marks a node as partitioned if:

```
current_round − last_seen[node] > timeout_rounds
```

A **quorum** exists when more than half the nodes are alive (`alive > N/2`, the crash-fault majority quorum implemented by `has_quorum()`). The Byzantine bound `⌈(2N + 1)/3⌉` is **not** implemented — this crate targets crash-fault tolerance only.

**Complexity:** O(1) per heartbeat update. O(N) to check all nodes.

### Consensus Protocol (Simplified Paxos)

Single-decree Paxos rules applied to one in-memory table; the caller plays every role.

1. `prepare` gives a proposal number.
2. `promise` must succeed on a majority. An acceptor refuses numbers below one it has promised.
3. `accept` must use `required_value` when there is one: the value already accepted under the highest number among those that promised.

`decide` returns a value once a majority has accepted it under one number, and never changes afterwards. Messages, persistence, crashes and Byzantine faults are not modelled.

### Anti-Entropy Synchronization

`sync_pair` merges two nodes by the gossip rule above and shares their peer lists. It returns `None` for an unknown node. One `sync_all` pass may not bring every node into agreement.

## Quick Start

```rust
use ternary_distributed::*;

// Build a 5-node cluster
let mut gossip = GossipProtocol::new();
for i in 1..=5 {
    let mut node = TernaryNode::new(i);
    for j in 1..=5 {
        if i != j { node.add_peer(j); }
    }
    gossip.add_node(node);
}

// Seed node 1 with positive state
gossip.nodes.get_mut(&1).unwrap().set_state(Trit::Pos);

// Run gossip until convergence
let rounds = gossip.run_until_converged(20);
assert!(gossip.is_converged());
println!("Converged in {} rounds", rounds.unwrap());

// Consensus
let mut cp = ConsensusProtocol::new(&[1, 2, 3, 4, 5]);
let proposal = cp.prepare(1);
for i in 1..=5 { cp.promise(i, proposal); }
cp.accept(1, proposal, Vote::Positive);
cp.accept(2, proposal, Vote::Positive);
cp.accept(3, proposal, Vote::Positive);
assert_eq!(cp.decide(), Some(Vote::Positive));

// Partition detection
let mut pd = PartitionDetector::new(5, 3);
for i in 1..=5 { pd.heartbeat(i); }
pd.advance_round();
assert!(pd.has_quorum());
```

```bash
cargo add ternary-distributed
```

## API

| Type | Complexity | Description |
|---|---|---|
| `Trit` | — | Enum: `Neg(−1)`, `Zero(0)`, `Pos(+1)` |
| `TernaryNode` | — | Node with state, peer set, vector clock |
| `GossipProtocol::run_round()` | O(N·d) | One epidemic dissemination round |
| `GossipProtocol::run_until_converged()` | O(R·N·d) | R rounds until convergence |
| `VectorClock::increment()` | O(1) | Local counter increment |
| `VectorClock::happened_before()` | O(N) | Causal ordering comparison |
| `VectorClock::merge()` | O(N) | Pointwise max merge |
| `PartitionDetector::is_alive()` | O(1) | Liveness check |
| `PartitionDetector::has_quorum()` | O(N) | Quorum verification |
| `ConsensusProtocol::prepare/promise/accept/decide` | O(N) | Single-decree Paxos rules |
| `AntiEntropySync::sync_pair()` | O(N) | Pairwise state repair |

## Architecture Notes

In the **SuperInstance** ecosystem, `ternary-distributed` is a model of fleet-wide state convergence: health signals as trits (Pos = optimal, Zero = degraded, Neg = failing) spreading through a gossip mesh, and ternary votes on fleet-wide decisions.

## References

1. Lamport, L. (1998). "The Part-Time Parliament." *ACM Transactions on Computer Systems*, 16(2), 133–169. — Paxos consensus algorithm.
2. Demers, A. et al. (1987). "Epidemic Algorithms for Replicated Database Maintenance." *PODC '87*, 1–12. — Gossip protocols.
3. Mattern, F. (1989). "Virtual Time and Global States of Distributed Systems." *Proceedings of the International Workshop on Parallel and Distributed Algorithms*. — Vector clocks.
4. Lynch, N. A. (1996). *Distributed Algorithms*. Morgan Kaufmann. — Comprehensive distributed systems theory.
5. Castro, M. & Liskov, B. (2002). "Practical Byzantine Fault Tolerance and Proactive Recovery." *ACM Transactions on Computer Systems*, 20(4), 398–461. — Byzantine fault tolerance.
6. Kleppmann, M. (2017). *Designing Data-Intensive Applications*. O'Reilly. Chapter 5: Replication. — Practical distributed systems patterns.

## Version history

- 0.2.0: decisions no longer change; gossip converges on concurrent states. See CHANGELOG.md and see crates.io.

## License

MIT
