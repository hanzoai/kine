package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"log"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	_ "modernc.org/sqlite"
)

func main() {
	srcPath := flag.String("sqlite", "", "path to k3s SQLite state.db snapshot")
	endpoints := flag.String("endpoints", "http://127.0.0.1:2379", "comma-separated hanzo-kine endpoints")
	flag.Parse()

	if *srcPath == "" {
		log.Fatal("-sqlite is required")
	}

	db, err := sql.Open("sqlite", "file:"+*srcPath+"?mode=ro")
	if err != nil {
		log.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()

	rows, err := db.Query(`
		SELECT k.name, k.value, k.lease
		FROM kine k
		INNER JOIN (SELECT name, MAX(id) AS max_id FROM kine GROUP BY name) m
		  ON k.id = m.max_id
		WHERE k.deleted = 0
		ORDER BY k.id ASC
	`)
	if err != nil {
		log.Fatalf("query kine: %v", err)
	}
	defer rows.Close()

	type item struct {
		key   string
		val   []byte
		lease int64
	}
	var items []item
	for rows.Next() {
		var it item
		if err := rows.Scan(&it.key, &it.val, &it.lease); err != nil {
			log.Fatalf("scan: %v", err)
		}
		// Skip internal kine SQLite compaction marker and health key (created by quasar.Start)
		if it.key == "compact_rev_key" || it.key == "/registry/health" {
			continue
		}
		items = append(items, it)
	}
	if err := rows.Err(); err != nil {
		log.Fatalf("rows: %v", err)
	}
	log.Printf("Loaded %d live keys from %s", len(items), *srcPath)

	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   strings.Split(*endpoints, ","),
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		log.Fatalf("etcd client: %v", err)
	}
	defer cli.Close()

	ctx := context.Background()
	start := time.Now()
	written := 0
	for _, it := range items {
		var opts []clientv3.OpOption
		if it.lease > 0 {
			// Grant a fresh lease with equivalent TTL so leased objects (e.g. events/endpoints) retain lease semantics
			ttl := it.lease
			if ttl < 60 {
				ttl = 60
			}
			if lr, err := cli.Grant(ctx, ttl); err == nil {
				opts = append(opts, clientv3.WithLease(lr.ID))
			}
		}
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		_, err := cli.Put(cctx, it.key, string(it.val), opts...)
		cancel()
		if err != nil {
			log.Fatalf("put %q failed after %d keys: %v", it.key, written, err)
		}
		written++
		if written%200 == 0 || written == len(items) {
			log.Printf("migrated %d/%d keys (%v)", written, len(items), time.Since(start).Round(time.Millisecond))
		}
	}

	// Verify readback count
	vctx, vcancel := context.WithTimeout(ctx, 10*time.Second)
	resp, err := cli.Get(vctx, "", clientv3.WithFromKey(), clientv3.WithCountOnly())
	vcancel()
	if err != nil {
		log.Fatalf("verify count: %v", err)
	}
	fmt.Printf("MIGRATE_OK written=%d verified_total_keys=%d rev=%d elapsed=%v\n",
		written, resp.Count, resp.Header.Revision, time.Since(start).Round(time.Millisecond))
}
