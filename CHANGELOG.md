# Changelog

## 0.2.0

- Consensus follows the single-decree Paxos rules; a decision never changes. Its fields are private and `quorum_size` is a method. `decide` no longer sums mixed votes: a proposal has one value.
- Gossip and anti-entropy share one merge rule, so concurrent and equal clocks converge and `Zero` can spread. Dead nodes are skipped.
- `run_until_converged` returns `Option`; `sync_pair` returns `Option` instead of panicking on an unknown node.
- A missing vector-clock counter equals zero.
- No quorum when more nodes are heard from than the stated total.
