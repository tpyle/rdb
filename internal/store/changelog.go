package store

import (
	"context"
	"database/sql/driver"
	"sort"

	"github.com/tpyle/rdb/internal/schema"
)

// The change log answers which rows changed after a sequence number. It
// has two parts. The rows changed by recent transactions are listed in
// memory, in the order of their sequence numbers. From time to time the
// holder of the write connection appends that list to the log tables (see
// package schema) in one transaction, which costs far less than keeping
// an index up to date with every write. Readers that are close behind are
// served from memory, readers further back from the log tables.
//
// After a stop that did not close the store, the entries that were only
// in memory are gone. They are then restored from the clock tables, which
// takes a scan of each of them.

// touch says that a row changed in the transaction with sequence number v.
type touch struct {
	v  uint64
	t  *table
	pk []any
}

const (
	// defaultFlushAt is the number of entries in memory at which they
	// are written to the log tables.
	defaultFlushAt = 2048
	// defaultKeepFlushed is the number of entries that stay in memory
	// after they were written, for readers that are a little behind.
	// Up to twice as many are held between two cuts.
	defaultKeepFlushed = 16384
)

// note records that a row changed in the current write transaction. The
// caller holds the write connection.
func (s *Store) note(t *table, pk []any) {
	s.stamp()
	s.pend = append(s.pend, touch{v: s.txSeq, t: t, pk: pk})
}

// flushLog writes the entries that are only in memory to the log tables.
// The caller holds the write connection outside a transaction.
func (s *Store) flushLog(ctx context.Context) error {
	entries := s.tail[s.flushedN:]
	if len(entries) == 0 {
		return nil
	}
	if err := s.wc.run(ctx, "BEGIN IMMEDIATE"); err != nil {
		return err
	}
	err := func() error {
		args := make([]driver.NamedValue, 0, 8)
		for i := range entries {
			e := &entries[i]
			args = append(args[:0], driver.NamedValue{Ordinal: 1, Value: int64(e.v)})
			for k, v := range e.pk {
				args = append(args, driver.NamedValue{Ordinal: k + 2, Value: v})
			}
			if _, err := s.wc.exec(ctx, e.t.sqlLog, args); err != nil {
				return err
			}
		}
		if err := s.setMeta(ctx, "logged", int64(s.last)); err != nil {
			return err
		}
		return s.wc.run(ctx, "COMMIT")
	}()
	if err != nil {
		_ = s.wc.run(context.Background(), "ROLLBACK")
		return err
	}

	s.logMu.Lock()
	s.flushedN = len(s.tail)
	// The list is cut back only once it holds twice what it should
	// keep, so that the copying stays cheap per entry.
	if cut := s.flushedN - s.keepFlushed; cut > s.keepFlushed {
		// Entries of one transaction stay or go together.
		for cut < len(s.tail) && s.tail[cut].v == s.tail[cut-1].v {
			cut++
		}
		s.tailFrom = s.tail[cut-1].v
		s.tail = append([]touch(nil), s.tail[cut:]...)
		s.flushedN -= cut
	}
	s.logMu.Unlock()
	return nil
}

// rebuildLog adds to the log tables the entries of every clock row that
// changed after sequence number logged.
func (s *Store) rebuildLog(ctx context.Context, logged uint64) error {
	for _, t := range s.order {
		if err := s.wc.run(ctx, schema.LogFromClock(t.Table), logged); err != nil {
			return err
		}
	}
	return s.setMeta(ctx, "logged", int64(s.last))
}

// recent returns the entries in memory for the changes after sequence
// number since: about limit of them, ending with a whole transaction, and
// the sequence number cut they reach. If memory does not go back as far as
// since, ok is false and from is the sequence number up to which the log
// tables are complete. hi is the newest committed sequence number.
func (s *Store) recent(since uint64, limit int) (hi, from, cut uint64, entries []touch, ok bool) {
	s.logMu.Lock()
	defer s.logMu.Unlock()
	// Entries reach the list before their sequence number is announced,
	// so the list holds everything up to hi.
	hi = s.seq.Load()
	if since < s.tailFrom {
		return hi, s.tailFrom, 0, nil, false
	}
	tail := s.tail
	i := sort.Search(len(tail), func(k int) bool { return tail[k].v > since })
	j := i
	for j < len(tail) && tail[j].v <= hi && j-i <= limit {
		j++
	}
	cut = hi
	if j-i > limit {
		// tail[i+limit] does not fit; end before its transaction.
		cut = tail[i+limit].v - 1
		if cut < tail[i].v {
			// The first transaction alone exceeds the limit; take it
			// whole.
			cut = tail[i].v
			for j < len(tail) && tail[j].v == cut {
				j++
			}
		}
		for j > i && tail[j-1].v > cut {
			j--
		}
	}
	return hi, s.tailFrom, cut, append([]touch(nil), tail[i:j]...), true
}

// CompactLog removes the entries of the log tables that no longer name
// the last change of a row, a share of each table at a time so that
// writers are not held up for long. It returns the number removed.
func (s *Store) CompactLog(ctx context.Context) (int64, error) {
	const chunk = 20000
	var total int64
	for _, t := range s.order {
		log := schema.Quote(t.Log())
		var from uint64
		for {
			if err := s.lock(ctx); err != nil {
				return total, err
			}
			to, more := s.last, false
			next, err := s.wc.all(ctx, "SELECT v FROM "+log+" WHERE v > ? ORDER BY v LIMIT 1 OFFSET ?", from, chunk-1)
			if err == nil && len(next) > 0 {
				to, more = uint64(next[0][0].(int64)), true
			}
			var n int64
			if err == nil {
				res, xerr := s.wc.exec(ctx, "DELETE FROM "+log+" WHERE v > ? AND v <= ? AND NOT EXISTS (SELECT 1 FROM "+
					schema.Quote(t.Clock())+" k WHERE "+t.matchLog("k.")+" AND k.__v = "+log+".v)", named([]any{from, to}))
				if err = xerr; err == nil {
					n, _ = res.RowsAffected()
				}
			}
			s.unlock(s.seq.Load())
			if err != nil {
				return total, err
			}
			total += n
			if !more {
				break
			}
			from = to
		}
	}
	return total, nil
}

// matchLog returns a condition that compares the key columns of the
// table's change log with those of another table, qualified by prefix.
func (t *table) matchLog(prefix string) string {
	cond := ""
	for i, c := range t.PK {
		if i > 0 {
			cond += " AND "
		}
		cond += prefix + schema.Quote(c) + " = " + schema.Quote(t.Log()) + "." + schema.Quote(c)
	}
	return cond
}
