package store

import (
	"context"

	"github.com/tpyle/rdb/internal/change"
	"github.com/tpyle/rdb/internal/schema"
)

// Peers returns what this node remembers about reading from other nodes.
func (s *Store) Peers(ctx context.Context) ([]PeerState, error) {
	c, err := s.reader(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { s.readers <- c }()
	return s.peers(ctx, c)
}

// peers reads the reading positions on connection c.
func (s *Store) peers(ctx context.Context, c *conn) ([]PeerState, error) {
	raw, err := c.all(ctx, `SELECT site, cursor, base, mark, seen FROM __rdb_peers`)
	if err != nil {
		return nil, err
	}
	out := make([]PeerState, len(raw))
	for i, r := range raw {
		out[i] = PeerState{Site: s.siteByOrd(r[0].(int64)), Cursor: uint64(r[1].(int64)), Base: uint64(r[2].(int64)), Mark: uint64(r[3].(int64)), Seen: r[4].(int64)}
	}
	return out, nil
}

// ResetCursor forgets the reading position on a node, so that reading
// starts over from its first change.
func (s *Store) ResetCursor(ctx context.Context, site change.SiteID) error {
	ord, ok := s.ordOf(site)
	if !ok {
		return nil
	}
	if err := s.lock(ctx); err != nil {
		return err
	}
	defer s.unlock(s.seq.Load())
	return s.wc.run(ctx, `UPDATE __rdb_peers SET cursor = 0, base = 0 WHERE site = ?`, ord)
}

// SetAcked records that a node has merged this node's changes up to
// sequence number seq. The value is kept in memory until SaveAcks.
func (s *Store) SetAcked(site change.SiteID, seq uint64) {
	s.mu.Lock()
	if seq > s.acked[site] {
		s.acked[site] = seq
	}
	s.mu.Unlock()
}

// Acked returns the sequence number up to which site has confirmed this
// node's changes.
func (s *Store) Acked(site change.SiteID) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.acked[site]
}

// SaveAcks writes the confirmed positions to the database.
func (s *Store) SaveAcks(ctx context.Context) error {
	s.mu.Lock()
	acked := make(map[change.SiteID]uint64, len(s.acked))
	sites := make([]change.SiteID, 0, len(s.acked))
	for site, seq := range s.acked {
		acked[site] = seq
		sites = append(sites, site)
	}
	s.mu.Unlock()
	if len(acked) == 0 {
		return nil
	}
	if err := s.lock(ctx); err != nil {
		return err
	}
	defer s.unlock(s.seq.Load())
	if err := s.ensureSites(ctx, sites); err != nil {
		return err
	}
	for site, seq := range acked {
		ord, _ := s.ordOf(site)
		if err := s.wc.run(ctx, `INSERT INTO __rdb_peers(site, acked) VALUES(?, ?)
			ON CONFLICT(site) DO UPDATE SET acked = max(acked, excluded.acked)`, ord, seq); err != nil {
			return err
		}
	}
	return nil
}

// AckedAll returns the confirmed position of every node that has
// confirmed one.
func (s *Store) AckedAll() map[change.SiteID]uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[change.SiteID]uint64, len(s.acked))
	for site, seq := range s.acked {
		out[site] = seq
	}
	return out
}

// Forget removes everything remembered about a node that has left for
// good, and remembers that it was forgotten: records of deleted rows may
// from now on be dropped without that node having seen them, so it must
// not be allowed back with its old data.
func (s *Store) Forget(ctx context.Context, site change.SiteID) error {
	if err := s.lock(ctx); err != nil {
		return err
	}
	defer s.unlock(s.seq.Load())
	if err := s.ensureSites(ctx, []change.SiteID{site}); err != nil {
		return err
	}
	ord, _ := s.ordOf(site)
	if err := s.wc.run(ctx, `DELETE FROM __rdb_peers WHERE site = ?`, ord); err != nil {
		return err
	}
	if err := s.wc.run(ctx, `INSERT OR IGNORE INTO __rdb_forgotten VALUES(?)`, ord); err != nil {
		return err
	}
	s.mu.Lock()
	delete(s.acked, site)
	s.forgotten[site] = true
	s.mu.Unlock()
	return nil
}

// Forgotten reports whether Forget was called for site.
func (s *Store) Forgotten(site change.SiteID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.forgotten[site]
}

// DropTombstones removes the records of deleted rows whose deletion every
// node has seen. upto is a sequence number of this node that all members
// had confirmed some time ago; the delay lets changes that were on their
// way when the confirmation was sent arrive first. Records up to upto are
// removed, and the number of them is returned.
//
// A node that has not seen a deletion must never meet a node that has
// forgotten it, or the row would come back. The caller therefore passes
// only positions confirmed by every node that may still connect.
func (s *Store) DropTombstones(ctx context.Context, upto uint64) (int64, error) {
	if err := s.lock(ctx); err != nil {
		return 0, err
	}
	defer s.unlock(s.seq.Load())
	raw, err := s.wc.all(ctx, `SELECT v FROM __rdb_meta WHERE k = 'gc_floor'`)
	if err != nil {
		return 0, err
	}
	var floor uint64
	if len(raw) > 0 {
		floor = uint64(raw[0][0].(int64))
	}
	if upto <= floor {
		return 0, nil
	}
	// The rows are found through the log tables, which must therefore
	// hold every change up to upto.
	if err := s.flushLog(ctx); err != nil {
		return 0, err
	}
	if err := s.wc.run(ctx, "BEGIN IMMEDIATE"); err != nil {
		return 0, err
	}
	var total int64
	err = func() error {
		for _, t := range s.order {
			clock, log := schema.Quote(t.Clock()), schema.Quote(t.Log())
			keys := "(" + quoteList(t.PK) + ")"
			// Rows deleted here may be inserted again later, on this
			// node or on one that reads from it; they must then start
			// above the causal length that is forgotten now.
			dead := " FROM " + clock + " WHERE __cl % 2 = 0 AND __v > ? AND __v <= ? AND " + keys +
				" IN (SELECT " + quoteList(t.PK) + " FROM " + log + " WHERE v > ? AND v <= ?)"
			top, err := s.wc.all(ctx, "SELECT max(__cl)"+dead, floor, upto, floor, upto)
			if err != nil {
				return err
			}
			if cl, ok := top[0][0].(int64); ok {
				if err := s.raiseFloor(ctx, uint64(cl)); err != nil {
					return err
				}
			}
			res, err := s.wc.exec(ctx, "DELETE"+dead, named([]any{floor, upto, floor, upto}))
			if err != nil {
				return err
			}
			n, _ := res.RowsAffected()
			total += n
		}
		if err := s.wc.run(ctx, `INSERT INTO __rdb_meta VALUES('gc_floor', ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v`, upto); err != nil {
			return err
		}
		return s.wc.run(ctx, "COMMIT")
	}()
	if err != nil {
		_ = s.wc.run(ctx, "ROLLBACK")
		return 0, err
	}
	return total, nil
}
