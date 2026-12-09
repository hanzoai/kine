Kine (Kine is not etcd)
=======================

Kine is an etcdshim that provides an etcd-compatible API on top of various backend datastores:
- SQL ([SQLite](/pkg/drivers/sqlite), [MySQL/MariaDB](/pkg/drivers/mysql), [Postgres](/pkg/drivers/pgsql))
- [Memory](/pkg/drivers/memory) (ephemeral btree)
- [NATS](/pkg/drivers/nats) (embedded or external JetStream)
- [T4](/pkg/drivers/t4) (standalone or with S3)

## Features
- Can be ran standalone so any k8s (not just K3s) can use Kine
- Implements the subset of the etcd V3 API required by the Kubernetes API server - not intendend to be usable as a generic etcd server
  - [Lease](https://pkg.go.dev/go.etcd.io/etcd/client/v3#Lease): Grant
  - [Watcher](https://pkg.go.dev/go.etcd.io/etcd/client/v3#Watcher): Watch, RequestProgress, Close
  - [KV](https://pkg.go.dev/go.etcd.io/etcd/client/v3#KV): Put, Get, GetStream, Delete, Compact, Txn
  - [Cluster](https://pkg.go.dev/go.etcd.io/etcd/client/v3#Cluster): MemberList
  - [Maintenance](https://pkg.go.dev/go.etcd.io/etcd/client/v3#Maintenance): Status

See an [example](/examples/minimal.md).

## High Availability

If you want to run multiple Kine instances (or multiple K3s server nodes, using the Kine embedded in K3s) you must use an external SQL database, or NATS, or T4.
* The SQLite and Memory backends support only a single Kine instance.
* The SQLite backend does not support use of shared-cache mode without WAL journal.
* The SQLite backend does not support use of temporary or in-memory databases; use the Memory backend instead.
* The SQLite backend does not not support running multiple instances against a shared DB file; either on a single host, or on shared storage mounted by multiple hosts.

## Developer Documentation

A high level flow diagram and overview of code structure is available at [docs/flow.md](/docs/flow.md).

## Hanzo Consensus architecture

Hanzo Consensus (`hanzoai/consensus`, planned extraction) is the Quasar-backed coordination layer; Kine remains the Kubernetes etcd-compatible adapter. Preserve endpoint and log compatibility. The reported live 3-voter 2/3 CFT profile is distinct from the 7-voter 5/7 BFT target. Hanzo HA is a system property, not a daemon. See [HIP-0125](https://github.com/hanzoai/hips/blob/main/HIPs/hip-0125-consensus-plugin-placement-platform.md).
