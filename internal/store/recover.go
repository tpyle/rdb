package store

import (
	"context"
	"strings"

	"github.com/tpyle/rdb/internal/change"
	"github.com/tpyle/rdb/internal/schema"
)

// A node that stops without being closed, as in a power failure, can lose
// the transactions it committed last: commits do not wait for the disk
// unless FullSync is set. Other nodes may have read those transactions
// before they were lost. They do not normally send a node's own writes
// back to it, so the node would never see them again while everyone else
// has them.
//
// The store therefore records whether it was closed properly. If it was
// not, it works out the time of the last write of its own that survived
// and enters recovery: Recovering reports that time for every node that
// has not been read to the end since, and the replication layer passes it
// on so that those nodes send back the writes after it.
//
// What was lost is always the tail of what was committed. The node's
// reading positions are stored in the same database, so they fall back
// together with the data, to before the point where another node could
// have passed a lost write on. Reading on from the stored positions
// therefore reaches every lost write that another node holds.

// startRecovery loads the recovery state, enters recovery if the store
// was not closed properly, and marks the store as open. The mark is
// forced to disk so that it cannot be lost along with later writes.
func (s *Store) startRecovery(ctx context.Context, fresh bool, meta map[string]any) error {
	if limit, ok := meta["recover"].(int64); ok {
		s.recovering, s.recoverLimit = true, uint64(limit)
		rows, err := s.wc.all(ctx, `SELECT site FROM __rdb_recovered`)
		if err != nil {
			return err
		}
		for _, r := range rows {
			s.recovered[s.siteByOrd(r[0].(int64))] = true
		}
	}
	clean, _ := meta["clean"].(int64)
	unclean := !fresh && clean != 1
	if unclean {
		// The entries of the change log that were only in memory are
		// gone as well.
		logged, _ := meta["logged"].(int64)
		if err := s.rebuildLog(ctx, uint64(logged)); err != nil {
			return err
		}
		limit, err := s.lastOwnWrite(ctx)
		if err != nil {
			return err
		}
		s.recovering, s.recoverLimit = true, limit
		s.recovered = make(map[change.SiteID]bool)
	}

	if !s.fullSync {
		if err := s.wc.run(ctx, "PRAGMA synchronous = FULL"); err != nil {
			return err
		}
		defer func() { _ = s.wc.run(context.Background(), "PRAGMA synchronous = NORMAL") }()
	}
	if err := s.wc.run(ctx, "BEGIN IMMEDIATE"); err != nil {
		return err
	}
	err := s.setMeta(ctx, "clean", 0)
	if err == nil && unclean {
		err = s.setMeta(ctx, "recover", int64(s.recoverLimit))
		if err == nil {
			err = s.wc.run(ctx, `DELETE FROM __rdb_recovered`)
		}
	}
	if err != nil {
		_ = s.wc.run(context.Background(), "ROLLBACK")
		return err
	}
	return s.wc.run(ctx, "COMMIT")
}

func (s *Store) setMeta(ctx context.Context, key string, value int64) error {
	return s.wc.run(ctx, `INSERT INTO __rdb_meta VALUES(?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v`, key, value)
}

// markClean records that the store is being closed properly. The caller
// holds the write connection.
func (s *Store) markClean() error {
	return s.setMeta(context.Background(), "clean", 1)
}

// lastOwnWrite returns the latest timestamp among the writes of this node
// that its tables still hold.
func (s *Store) lastOwnWrite(ctx context.Context) (uint64, error) {
	var last uint64
	for _, t := range s.order {
		own := func(col string) string {
			return "max(CASE WHEN " + schema.Quote(col+"__s") + " = 1 THEN " + schema.Quote(col+"__h") + " END)"
		}
		exprs := []string{"max(CASE WHEN __s = 1 THEN __h END)"}
		for _, c := range t.Data {
			exprs = append(exprs, own(c))
		}
		rows, err := s.wc.all(ctx, "SELECT "+strings.Join(exprs, ", ")+" FROM "+schema.Quote(t.Clock()))
		if err != nil {
			return 0, err
		}
		for _, v := range rows[0] {
			if h, ok := v.(int64); ok && uint64(h) > last {
				last = uint64(h)
			}
		}
	}
	return last, nil
}

// Recovering reports whether this node may have lost writes of its own
// that the given node holds, and if so the timestamp up to which it
// still has its own writes.
func (s *Store) Recovering(site change.SiteID) (limit uint64, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.recovering || s.recovered[site] {
		return 0, false
	}
	return s.recoverLimit, true
}

// MarkRecovered records that everything the given node holds has been
// read since the store entered recovery.
func (s *Store) MarkRecovered(ctx context.Context, site change.SiteID) error {
	if err := s.lock(ctx); err != nil {
		return err
	}
	defer s.unlock(s.seq.Load())
	if err := s.ensureSites(ctx, []change.SiteID{site}); err != nil {
		return err
	}
	ord, _ := s.ordOf(site)
	if err := s.wc.run(ctx, `INSERT OR IGNORE INTO __rdb_recovered VALUES(?)`, ord); err != nil {
		return err
	}
	s.mu.Lock()
	s.recovered[site] = true
	s.mu.Unlock()
	return nil
}
