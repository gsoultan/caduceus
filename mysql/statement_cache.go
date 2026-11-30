// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

// statementCache keeps prepared statements by their SQL, least recently used
// first out.
type statementCache struct {
	byText   map[string]*statement
	capacity int
	// head is the most recently used, tail the least.
	head, tail *statement
}

func newStatementCache(capacity int) *statementCache {
	return &statementCache{byText: make(map[string]*statement, min(capacity, 64)), capacity: capacity}
}

func (sc *statementCache) get(sql string) *statement {
	s := sc.byText[sql]
	if s != nil && s != sc.head {
		sc.unlink(s)
		sc.pushFront(s)
	}
	return s
}

// put adds s and returns the statement it pushed out, if any, which the caller
// closes on the server.
func (sc *statementCache) put(s *statement) *statement {
	sc.byText[s.sql] = s
	sc.pushFront(s)
	if len(sc.byText) <= sc.capacity {
		return nil
	}
	evicted := sc.tail
	sc.remove(evicted)
	return evicted
}

func (sc *statementCache) remove(s *statement) {
	if sc.byText[s.sql] != s {
		return
	}
	delete(sc.byText, s.sql)
	sc.unlink(s)
}

// all returns every statement and empties the cache.
func (sc *statementCache) all() []*statement {
	var list []*statement
	for s := sc.head; s != nil; s = s.next {
		list = append(list, s)
	}
	clear(sc.byText)
	sc.head, sc.tail = nil, nil
	return list
}

func (sc *statementCache) pushFront(s *statement) {
	s.prev, s.next = nil, sc.head
	if sc.head != nil {
		sc.head.prev = s
	}
	sc.head = s
	if sc.tail == nil {
		sc.tail = s
	}
}

func (sc *statementCache) unlink(s *statement) {
	if s.prev != nil {
		s.prev.next = s.next
	} else {
		sc.head = s.next
	}
	if s.next != nil {
		s.next.prev = s.prev
	} else {
		sc.tail = s.prev
	}
	s.prev, s.next = nil, nil
}
