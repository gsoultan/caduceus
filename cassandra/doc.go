// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package cassandra is an Apache Cassandra and ScyllaDB driver written from
// the native protocol up, in pure Go, with no dependencies: the standard
// library only.
//
// It speaks version 4 of the native protocol, which Cassandra 2.2 through 5
// and every ScyllaDB release support:
//
//	s, err := cassandra.Connect(ctx, "cassandra://app:secret@10.0.0.1,10.0.0.2/shop?local_dc=dc1")
//	defer s.Close()
//	err = s.Exec(ctx, "INSERT INTO users (id, name) VALUES (?, ?)", cassandra.RandomUUID(), "Ada")
//	it := s.Query(ctx, "SELECT id, name FROM users")
//	for it.Next() {
//		var id cassandra.UUID
//		var name string
//		err = it.Scan(&id, &name)
//	}
//	err = it.Close()
//
// A Session finds the cluster's nodes in system.peers, keeps connections to
// each, multiplexing up to 32,768 requests over a connection, and follows
// the topology and status events the server pushes. A statement with
// arguments is prepared once on each connection and then executed by its
// id, re-prepared if a node forgets it; the partition key its arguments
// bind is hashed with Murmur3 to send the request to a replica, placed by
// the keyspace's replication as Cassandra places it. On ScyllaDB the session
// keeps a connection to each shard of a node and sends each request to the
// shard that owns its partition, follows tablets, and keeps lightweight
// transactions to one order of replicas. Reads, and
// writes marked Idempotent, fall over to the next node when a connection
// fails. Pages are fetched as Next reaches the end of each one.
//
// Every CQL type is supported, collections, user-defined types, tuples,
// durations and vectors included. compression=lz4 compresses frames both
// ways. WithTracing traces a statement, and Session.Trace reads the trace.
//
// Session.NewScyllaCDCSource reads ScyllaDB's change data capture, its CDC
// log tables, as a cdc.Source. Session.NewCommitLogSource reads Apache
// Cassandra's, the commit log segments a node with cdc_enabled keeps in
// cdc_raw, as one: commit log versions 6 to 8 (Cassandra 3.0 to 5.0),
// uncompressed or compressed with LZ4, Snappy or Deflate.
package cassandra
