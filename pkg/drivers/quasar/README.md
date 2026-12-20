# Quasar Driver for Kine (`quasar://`)

The `quasar` driver provides a zero-SQLite, zero-etcd, zero-Raft Kubernetes datastore backend for `kine` and `k3s`. It combines:

- **Durable MVCC storage**: Append-only **ZAP binary framed WAL** (`kine.zap.log` with `ZAP1` magic + IEEE CRC32 checksums, torn-tail crash recovery, durable term fencing, and atomic zstd-compressed snapshot/compaction rewrites) paired with an in-memory B-tree MVCC index (`CreateRevision`, `ModRevision`, `Version`, `Lease`, tombstones, compaction, auto-compaction, `Watch`, and `ttl.Run`).
- **Quasar quorum consensus over Pure-PQ mTLS 1.3 ZAP TCP**: Pure binary TCP framing between peers (no gRPC, no protobuf) secured by default with `zap-proto.io/go` **Pure-PQ mTLS 1.3** (`TLS 1.3 + MLKEM1024 + ML-DSA-65`, rejecting classical/hybrid downgrades fail-closed). Uses deterministic Quasar writer-pinning over a heartbeat alive set with slow-`fsync` degradation detection and fast writer failover, monotonic persisted term/epoch fencing, quorum lease fencing (preventing minority split-brain), transparent follower-to-writer write forwarding, `ReadIndex` linearizable reads, and automatic delta/snapshot catch-up for rejoining peers.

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
| `node-id` | hostname | Stable unique node identifier. Deterministic writer-pinning selects the lexicographically smallest healthy alive `node-id`. |
| `listen` | *(empty — single-node)* | TCP bind address for Pure-PQ mTLS 1.3 ZAP peer replication (e.g. `0.0.0.0:2380`). Also falls back to `--peer-bind-address`. |
| `advertise` | peer entry or `listen` | Address peers use to dial this node. Auto-derived from the matching `node-id` in `peers` when present. |
| `peers` | *(empty)* | Comma-separated cluster members in `id@host:port` form (e.g. `node-1@192.0.2.1:2380,node-2@192.0.2.2:2380,node-3@192.0.2.3:2380`). |
| `quorum` | `len(peers)/2 + 1` (or `1` single-node) | Minimum number of alive peers required to commit writes and serve linearizable reads. |
| `heartbeat-interval` | `500ms` | Interval between peer ZAP heartbeat probes. |
| `lease-timeout` | `6 * heartbeat-interval` | Duration without a heartbeat before a peer is considered down and failover triggers. |
| `rpc-timeout` | `5s` | Per-RPC deadline for peer replication, forwarding, and catch-up sync. |
| `sync` | `true` | Whether to `fsync` `kine.zap.log` on every write. |
| `compact-interval` | `--compact-interval` (`0`) | Optional periodic background compaction interval (in addition to kube-apiserver compaction). |
| `compact-min-retain` | `--compact-min-retain` (`1000`) | Minimum number of revisions retained when auto-compacting. |
| `max-wal-bytes` | `268435456` (256 MiB) | WAL size ceiling that triggers automatic snapshot compaction to bound root disk usage. |
| `peer-ca`, `peer-cert`, `peer-key` | `--ca-file`, `--cert-file`, `--key-file` | FIPS 204 ML-DSA-65 CA and peer keypair for CA-pinned Pure-PQ mTLS 1.3. If omitted in clustered mode, a persistent ML-DSA-65 node identity is auto-provisioned in `<data-dir>`. Classical RSA/ECDSA/Ed25519 certs are rejected fail-closed. |

## Pure-PQ ML-DSA-65 PKI & Etcd Migration CLI (`cmd/kine-quasar-migrate`)

Generate a cluster ML-DSA-65 CA and per-node SAN certificates:

```bash
kine-quasar-migrate --gen-pq-pki \
  --pki-out-dir=/etc/kine-quasar/pki \
  --peers="node-1@192.0.2.1:2380,node-2@192.0.2.2:2380,node-3@192.0.2.3:2380"
```

Migrate an etcd v3 snapshot (`.db`) or live etcd v3 cluster into a verified Quasar WAL with 100% key-for-key SHA-256 parity:

```bash
kine-quasar-migrate \
  --etcd-snapshot=/var/backups/etcd-snapshot.db \
  --out-dir=/var/lib/kine-quasar
```

## Connecting `k3s` to Quasar Kine

Run `kine` on each control-plane node (`node-1`, `node-2`, `node-3`):

```bash
kine \
  --listen-address=127.0.0.1:2379 \
  --ca-file=/etc/kine-quasar/pki/ca.crt \
  --cert-file=/etc/kine-quasar/pki/node-1.crt \
  --key-file=/etc/kine-quasar/pki/node-1.key \
  --endpoint="quasar:///var/lib/kine-quasar?node-id=node-1&listen=0.0.0.0:2380&peers=node-1@192.0.2.1:2380,node-2@192.0.2.2:2380,node-3@192.0.2.3:2380&quorum=2"
```

Then point `k3s server` on each node at its local `kine` endpoint:

```bash
k3s server --datastore-endpoint="http://127.0.0.1:2379"
```

### Single-Node Mode

```bash
kine --endpoint="quasar:///var/lib/kine-quasar?node-id=local"
```
