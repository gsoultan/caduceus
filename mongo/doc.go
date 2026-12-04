// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package mongo is a MongoDB driver written from the protocol up, in pure
// Go, with no dependencies: the standard library only. Package mongo/bson is
// its BSON.
//
//	client, err := mongo.Connect(ctx, "mongodb://app:secret@db1,db2,db3/?replicaSet=rs0")
//	if err != nil {
//		return err
//	}
//	defer client.Disconnect(ctx)
//
//	users := client.Database("shop").Collection("users")
//	_, err = users.InsertOne(ctx, bson.D{{"name", "ada"}})
//	var u User
//	err = users.FindOne(ctx, bson.D{{"name", "ada"}}).Decode(&u)
//
// Every command is OP_MSG, optionally zlib-compressed, to MongoDB 4.2 or
// later. A Client follows a standalone server, a replica set or a sharded
// cluster as the Server Discovery and Monitoring spec says, picks a server
// for each operation by its read preference, and keeps a pool of connections
// to each. Logins are SCRAM-SHA-256 (with SASLprep), SCRAM-SHA-1, PLAIN and
// MONGODB-X509; mongodb+srv:// is resolved from DNS.
//
// Every operation runs in a session: the one the context carries
// (NewSessionContext), or an implicit one. A write that changes at most one
// document per statement, and every read, is retried once after a network
// error or a failover, as the retryable writes and reads specs say.
// Session.WithTransaction runs a function in a multi-document transaction,
// retrying it on a transient error.
//
// Change data capture: Collection.Watch, Database.Watch and Client.Watch open
// a change stream, which resumes by itself after a failover, from its last
// resume token. Client.NewCDCSource reads the same events as a cdc.Source,
// the interface caduceus's other databases share.
package mongo
