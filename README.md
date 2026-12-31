# lachesis-base (VinuChain fork)

VinuChain's fork of [Fantom's lachesis-base](https://github.com/Fantom-foundation/lachesis-base), the core library implementing the Lachesis asynchronous DAG-based BFT consensus protocol.

The [VinuChain node](https://github.com/VinuChain/VinuChain) imports this library as a Go module.

## Why the fork?

The fork is based on upstream commit `22299068` (November 2022). It also includes the deciding-root test correction from `89da85c8`. Upstream's later KV store fixes (`356b05bd`, `cd5961d1`, `d1b91bc9` and `e8a73fe8`) are not included.

### P2P stream session hardening
- **Global session cap** — added `MaxGlobalSessions` to the stream seeder config, which limits how many stream sessions can be open across all peers (default 1000).
- **Backpressure** — `waitPendingResponsesBelowLimit` waits for `pendingSizeReduced` and handles peer disconnects and shutdown while it waits. The main loop and the backpressure handler both use `handleUnregister` for cleanup.

### Other changes in this fork
- **Vector clock** — `vecengine` limits each validator to 1,024 branches. At the limit, a new fork reuses that validator’s last branch ID.
- **Validator IDs** — `Cheaters.Validate` rejects zero, duplicate and, when a maximum is supplied, out-of-range IDs.
- **Stream leechers** — repeated termination no longer closes the same channel twice. The peer leecher reads and updates its completion flag atomically.
- **Event ordering buffer** — an optional `IsImportant` callback marks the events to retain until the buffer runs out of ordinary events to evict.
- **DAG processor** — on shutdown the inserter releases the current batch without waiting for pending checks.
- **Flushable store** — the write buffer is cleared only after the batch write succeeds. `NotFlushedSizeEst` reads the size under a read lock.
- **Data semaphore** — `Acquire` sets a timer for waiting callers. `Available` returns zero after termination.
- **`vecfc` index** — the `LowestAfterSeq` cache uses its own size limit instead of the `HighestBeforeSeq` one.

### Dependency alignment
This module replaces `go-ethereum` with [go-vinu](https://github.com/VinuChain/go-vinu) for local builds and tests. Downstream consumers select replacements in their own `go.mod`. The Go version and several direct dependencies are also newer than at the upstream base. See [go.mod](go.mod).

## Package structure

| Package | Purpose |
|---------|---------|
| `abft/` | Asynchronous BFT consensus: event processing, frame decision, Atropos election, epoch state |
| `abft/election/` | Byzantine agreement election algorithm |
| `abft/dagidx/` | DAG indexer for consensus |
| `common/` | Big-endian and little-endian conversions and a priority queue |
| `emitter/` | Helpers for emitting events: parent selection (`ancestor/`) and double-sign protection (`doublesign/`) |
| `eventcheck/` | Event validation rules (basic, epoch, parents) |
| `gossip/` | P2P gossip helpers: stream seeder/leecher, event ordering and processing, items fetcher |
| `hash/` | Hash types and utilities |
| `inter/` | Core data types: DAG events (`dag/`), index types (`idx/`), validators and stake (`pos/`) |
| `kvdb/` | Key-value database abstraction with LevelDB, Pebble, and in-memory backends |
| `lachesis/` | `Consensus` interface, its callbacks, `Block` and `Cheaters` |
| `utils/` | Shared utilities: caching, workers, piecewise functions, weighted median |
| `vecengine/` | Vector clock engine for DAG-based consensus |
| `vecfc/` | Forkless causality vector implementation |

## Usage

This module is consumed via a `replace` directive in VinuChain's `go.mod`:

```
replace github.com/Fantom-foundation/lachesis-base => github.com/VinuChain/lachesis-base <tag>
```

The module path remains `github.com/Fantom-foundation/lachesis-base` for compatibility with existing imports throughout the VinuChain codebase (inherited from the upstream go-opera fork).

### Building and testing

```shell
go test ./...
```

## Versioning

Releases are the `v*-elemont` [git tags](https://github.com/VinuChain/lachesis-base/tags).

## License

GNU Lesser General Public License v3.0 — see [COPYING](COPYING) and [COPYING.LESSER](COPYING.LESSER).
