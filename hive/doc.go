// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package hive is a client for HiveServer2 and the Spark Thrift Server,
// which speak the same TCLIService protocol over Thrift, written on the
// standard library alone.
//
// It connects over the binary transport, logging in with SASL PLAIN (the
// NONE, LDAP and CUSTOM authentication modes) or with no SASL (NOSASL),
// or over the HTTP transport with basic authentication, with or without
// TLS. Kerberos is not supported.
//
//	client, err := hive.Open(ctx, "hive://user:password@host:10000/default")
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//	rows, err := client.Query(ctx, "SELECT name, total FROM sales WHERE day = ?", day)
//	if err != nil {
//		return err
//	}
//	defer rows.Close()
//	for rows.Next() {
//		var name string
//		var total int64
//		if err := rows.Scan(&name, &total); err != nil {
//			return err
//		}
//	}
//	return rows.Err()
//
// Each pooled connection is one session. Statements run asynchronously on
// the server and are polled until they finish; cancelling the context
// cancels the statement. Results are fetched in batches by column as Next
// needs them. The servers take no parameters, so ? placeholders are
// replaced with SQL literals on the client; see Bind.
//
// Every reply is decoded within a size limit (MaxMessageSize, 256 MiB by
// default), and errors never quote the password.
package hive
