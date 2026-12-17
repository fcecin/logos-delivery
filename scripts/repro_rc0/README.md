# Local Repro Lab for v0.42.0-rc.0 Store Copies and IDONTWANT Analysis

This self-contained throwaway lab reproduces and isolates the GossipSub duplicate-copy and IDONTWANT behavior seen in the v0.42.0-rc.0 regression run, plus deterministic forced-saturation proofs for relay peer-limit state-machine edge cases.

## Layout

- `exp_repro_rc0.nim`: Self-tested harness supporting `exp1`, `exp2`, `combo`, `verify`, and `all`.
  - `exp1`: Deterministic forced-saturation proofs (FIFO mesh eviction in `pruneInRelayConns`, `/meshsub/*` codec escape hatch and `/meshsub/1.1.0` IDONTWANT disable, `selectOptimistic` rejection flap, and `freeRelaySlots` dead idle dial).
  - `exp2`: 44-node (40 Core + 4 Store) real `WakuRelay` (`GossipSub` 2.5.2) single-factor isolation matrix with synthetic LAN wire delay, per-message 100% delivery barriers, microsecond IDONTWANT race profiling, and start/end A/A controls.
  - `combo`: Head-to-head v0.41.1 vs v0.42.0-rc.0 factor combinations at 1 KB and 50 KB.
- `repro_hooks.nim`: Thread-local fault-injection and race-profiler hooks.
- `libp2p-2.5.2-hooks.patch`: Minimal diff applied to a temporary copy of `nim-libp2p` 2.5.2 under `build/repro_rc0/local_libp2p`.
- `run.sh`: Stages the patched local `nim-libp2p` copy, compiles `exp_repro_rc0.nim` with `-d:repro_rc0`, and runs the selected suite.

All changes to `logos_delivery/waku/node/peer_manager/peer_manager.nim` are gated behind `when defined(repro_rc0):`, so normal builds are unaffected.

## Usage

Ensure dependencies exist (`make deps`), then run:

```bash
bash scripts/repro_rc0/run.sh exp1    # forced-saturation state-machine proofs
bash scripts/repro_rc0/run.sh exp2    # full 44-node single-factor matrix
bash scripts/repro_rc0/run.sh combo   # 1 KB and 50 KB head-to-head combo matrix
bash scripts/repro_rc0/run.sh verify  # exp1 + combo
```
