# Quasar Driver for Kine (`quasar://`)

The `quasar` driver provides a zero-SQLite, zero-etcd, zero-Raft Kubernetes datastore backend for `kine` and `k3s`. It combines:

- **Durable MVCC storage**: Append-only **ZAP binary framed WAL** (`kine.zap.log` with `ZAP1` magic + IEEE CRC32 checksums, torn-tail crash recovery, and atomic snapshot/compaction rewrites) paired with an in-memory B-tree MVCC index (`CreateRevision`, `ModRevision`, `Version`, `Lease`, tombstones, compaction, `Watch`, and `ttl.Run`).
- **Quasar quorum consensus over native ZAP TCP**: Pure binary TCP framing between peers (no gRPC, no protobuf). Uses deterministic Quasar writer-pinning over a heartbeat alive set, Snowman-style monotonic term/epoch fencing, quorum lease fencing (preventing minority split-brain), transparent follower-to-writer write forwarding, `ReadIndex` linearizable reads, and automatic delta/snapshot catch-up for rejoining peers.

## DSN Format

```text
quasar://<data-dir>[?param=value&...]
```

Relative or absolute paths are supported:

```text
quasar://data-dir?node-id=node-1&listen=0.0.0.0:2380&peers=node-1@192.0.2.1:2380,node-2@192.0.2.2:2380,node-3@192.0.2.3:2380&quorum=2
quasar:///var/lib/kine-quasar?node-id=node-1&listen=0.0.0.0:2380&peers=node-1@192.0.2.1:2380,node-2@192.0.2.2:2380,node-3@192.0.2.3:2380&quorum=2
```

### Parameters

| Parameter | Default | Description |
|---|---|---|
| `node-id` | hostname | Stable unique node identifier. Deterministic writer-pinning selects the lexicographically smallest alive `node-id`. |
| `listen` | *(empty — single-node)* | TCP bind address for native ZAP peer replication (e.g. `0.0.0.0:2380`). Also falls back to `--peer-bind-address`. |
| `advertise` | peer entry or `listen` | Address peers use to dial this node. Auto-derived from the matching `node-id` in `peers` when present. |
| `peers` | *(empty)* | Comma-separated cluster members in `id@host:port` form (e.g. `node-1@192.0.2.1:2380,node-2@192.0.2.2:2380,node-3@192.0.2.3:2380`). |
| `quorum` | `len(peers)/2 + 1` (or `1` single-node) | Minimum number of alive peers required to commit writes and serve linearizable reads. |
| `heartbeat-interval` | `500ms` | Interval between peer ZAP heartbeat probes. |
| `lease-timeout` | `6 * heartbeat-interval` | Duration without a heartbeat before a peer is considered down and failover triggers. |
| `rpc-timeout` | `5s` | Per-RPC deadline for peer replication, forwarding, and catch-up sync. |
| `sync` | `true` | Whether to `fsync` `kine.zap.log` on every write. |

Peer mTLS is automatically enabled when `--ca-file`, `--cert-file`, and `--key-file` are supplied to `kine`.

## Connecting `k3s` to Quasar Kine

### Standalone `kine` + `k3s`

Run `kine` on each control-plane node (`node-1`, `node-2`, `node-3`):

```bash
# On node-1 (192.0.2.1):
kine \
  --listen-address=127.0.0.1:2379 \
  --endpoint="quasar:///var/lib/kine-quasar?node-id=node-1&listen=0.0.0.0:2380&peers=node-1@192.0.2.1:2380,node-2@192.0.2.2:2380,node-3@192.0.2.3:2380&quorum=2"

# On node-2 (192.0.2.2):
kine \
  --listen-address=127.0.0.1:2379 \
  --endpoint="quasar:///var/lib/kine-quasar?node-id=node-2&listen=0.0.0.0:2380&peers=node-1@192.0.2.1:2380,node-2@192.0.2.2:2380,node-3@192.0.2.3:2380&quorum=2"

# On node-3 (192.0.2.3):
kine \
  --listen-address=127.0.0.1:2379 \
  --endpoint="quasar:///var/lib/kine-quasar?node-id=node-3&listen=0.0.0.0:2380&peers=node-1@192.0.2.1:2380,node-2@192.0.2.2:2380,node-3@192.0.2.3:2380&quorum=2"
```

Then point `k3s server` on each node at its local `kine` endpoint:

```bash
k3s server --datastore-endpoint="http://127.0.0.1:2379"
```

### Embedded in `k3s`

When `k3s` is built against `hanzoai/kine`, pass the `quasar://` DSN directly:

```bash
k3s server \
  --datastore-endpoint="quasar:///var/lib/rancher/k3s/server/db/quasar?node-id=node-1&listen=0.0.0.0:2380&peers=node-1@192.0.2.1:2380,node-2@192.0.2.2:2380,node-3@192.0.2.3:2380&quorum=2"
```

### Single-Node Mode

```bash
kine --endpoint="quasar:///var/lib/kine-quasar?node-id=local"
```
