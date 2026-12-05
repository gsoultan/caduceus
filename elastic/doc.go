// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package elastic is a client for Elasticsearch and OpenSearch, over their
// REST API, in pure Go, with no dependencies: the standard library only.
//
//	client, err := elastic.Connect(ctx, "https://elastic:secret@es1:9200,es2:9200")
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//
//	_, err = client.Index(ctx, "books", "1", Book{Title: "Dune"}, elastic.RefreshDefault)
//	res, err := client.Search(ctx, "books", map[string]any{
//		"query": map[string]any{"match": map[string]any{"title": "dune"}},
//	})
//	for _, hit := range res.Hits.Hits {
//		var b Book
//		err = hit.Decode(&b)
//	}
//
// A Client spreads requests over the nodes it is given, passing over one
// that failed for a while, and sends a request again to the next node when
// that cannot run it twice: always when it never reached a node, and for
// GET, HEAD, PUT and DELETE also on a 502, 503 or 504. Logins are basic, an
// API key or a bearer token; request bodies can be gzipped.
//
// Documents: Index, Create, Get, Update, Delete; Bulk for batches, with each
// item's outcome. Search, Count, a Scroll over every match, KNN for a
// vector search in whichever form the cluster takes it, and SQL through
// Elasticsearch SQL or the OpenSearch SQL plugin, read a page at a time.
// Do sends any other request.
package elastic
