package store

import (
	"context"
	"errors"
	"sort"
	"strings"

	"github.com/tpyle/rdb/internal/change"
	"github.com/tpyle/rdb/internal/schema"
)

// ErrCursorAhead is returned when a peer asks for changes after a sequence
// number this node has not reached, which means the node lost data since
// the peer last read from it. The peer must start over from zero.
var ErrCursorAhead = errors.New("store: cursor is ahead of this node")

// Filter says which values a receiver is known to have already.
type Filter struct {
	// Peer is the receiver. Values it wrote itself are not sent back,
	// unless Marks has an entry for the receiver itself: then it has
	// lost writes of its own and holds only those up to that timestamp.
	Peer change.SiteID
	// Marks holds, per site, a timestamp up to which the receiver has
	// seen every write of that site.
	Marks map[change.SiteID]uint64
}

// has reports whether the receiver already has the write st.
func (f *Filter) has(st change.Stamp) bool {
	if st.Site.IsZero() {
		return true
	}
	if st.Site == f.Peer {
		limit, limited := f.Marks[f.Peer]
		return !limited || st.H <= limit
	}
	return st.H <= f.Marks[st.Site]
}

// PeerState is what a node remembers about reading from another node.
//
// Changes are read in the order in which rows last changed. A row that
// changes again while a reader is catching up moves further back in that
// order, so only when the reader reaches the newest change does it hold
// everything up to a known point. Base is that point; Cursor is how far
// reading has come since.
type PeerState struct {
	Site change.SiteID
	// Cursor is the sequence number of that node up to which its rows
	// have been read.
	Cursor uint64
	// Base is the sequence number of that node up to which every one of
	// its changes has been merged here.
	Base uint64
	// Mark is a timestamp up to which every write made on that node has
	// been merged here.
	Mark uint64
	// Seen is when changes were last merged from that node, in Unix
	// milliseconds; 0 if never.
	Seen int64
}

// Extract is a batch of changes for one receiver.
type Extract struct {
	Batch *change.Batch
	// Upto is the sequence number the batch brings the receiver to.
	Upto uint64
	// Mark is set with Head: a timestamp up to which the batch range
	// holds every local write, or 0 if it holds none.
	Mark uint64
	// Head is set when the batch reaches the newest change.
	Head bool
	// Peers is set with Head: this node's own reading positions. A
	// receiver that is level with this node may take them over.
	Peers []PeerState
	// LocalOnly is set when every value in the batch was written here.
	LocalOnly bool
	// Floor is this node's floor (see Store.Floor), which the receiver
	// adopts if it is higher than its own.
	Floor uint64
}

// Update returns the record of having merged the batch, for Apply on the
// node that read it from site.
func (e *Extract) Update(site change.SiteID) PeerUpdate {
	up := PeerUpdate{Site: site, Upto: e.Upto, Mark: e.Mark, Inherit: e.Peers, Floor: e.Floor}
	if e.Head {
		up.Base = e.Upto
	}
	return up
}

// exRow is a clock row joined with its data row.
type exRow struct {
	t     *table
	pk    []any
	cl    uint64
	stamp change.Stamp
	v     uint64
	// Per data column.
	stamps []change.Stamp
	vers   []uint64
	vals   []any
	// extra marks a parent row added to complete a foreign key; all its
	// cells are sent.
	extra bool
}

// extractSQL returns the query for clock rows joined with their data,
// with cond as the WHERE clause over the clock table k.
func (t *table) extractSQL(cond string) string {
	var b strings.Builder
	b.WriteString("SELECT ")
	for _, c := range t.PK {
		b.WriteString("k." + schema.Quote(c) + ", ")
	}
	b.WriteString("k.__cl, k.__h, k.__s, k.__v")
	for _, c := range t.Data {
		b.WriteString(", k." + schema.Quote(c+"__h") + ", k." + schema.Quote(c+"__s") + ", k." + schema.Quote(c+"__v") + ", t." + schema.Quote(c))
	}
	b.WriteString(" FROM " + schema.Quote(t.Clock()) + " k LEFT JOIN " + schema.Quote(t.Name) + " t ON ")
	for i, c := range t.PK {
		if i > 0 {
			b.WriteString(" AND ")
		}
		b.WriteString("t." + schema.Quote(c) + " = k." + schema.Quote(c))
	}
	b.WriteString(" WHERE " + cond)
	return b.String()
}

// scan converts a result row of extractSQL.
func (s *Store) scan(t *table, r []any) *exRow {
	n := len(t.PK)
	row := &exRow{t: t, pk: r[:n:n], cl: uint64(r[n].(int64))}
	row.stamp = change.Stamp{H: uint64(r[n+1].(int64)), Site: s.siteByOrd(r[n+2].(int64))}
	row.v = uint64(r[n+3].(int64))
	rest := r[n+4:]
	row.stamps = make([]change.Stamp, len(t.Data))
	row.vers = make([]uint64, len(t.Data))
	row.vals = make([]any, len(t.Data))
	for i := range t.Data {
		row.stamps[i] = change.Stamp{H: uint64(rest[4*i].(int64)), Site: s.siteByOrd(rest[4*i+1].(int64))}
		row.vers[i] = uint64(rest[4*i+2].(int64))
		row.vals[i] = rest[4*i+3]
	}
	return row
}

// Extract returns the rows that changed after sequence number since, at
// most about limit of them, with the columns that changed after sequence
// number base, leaving out what the filter says the receiver has. The
// receiver passes its Cursor and Base for this node.
//
// Rows are taken in the order of their last change, and all rows of one
// transaction go into the same batch. A row that refers to a parent row
// which changed later than the batch reaches brings that parent along, so
// that the receiver never sees a child before its parent.
func (s *Store) Extract(ctx context.Context, since, base uint64, limit int, f Filter) (*Extract, error) {
	if base > since {
		base = since
	}
	// Everything up to hi is committed and therefore visible to the read
	// transaction started below.
	hi := s.seq.Load()
	if since > hi {
		return nil, ErrCursorAhead
	}
	c, err := s.reader(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { s.readers <- c }()
	if err := c.run(ctx, "BEGIN"); err != nil {
		return nil, err
	}
	defer func() { _ = c.run(context.Background(), "ROLLBACK") }()

	fetch := func(upto uint64, max int) ([][]*exRow, error) {
		lists := make([][]*exRow, len(s.order))
		for i, t := range s.order {
			raw, err := c.all(ctx, t.extractSQL("k.__v > ? AND k.__v <= ? ORDER BY k.__v LIMIT ?"), since, upto, max)
			if err != nil {
				return nil, err
			}
			for _, r := range raw {
				lists[i] = append(lists[i], s.scan(t, r))
			}
		}
		return lists, nil
	}
	lists, err := fetch(hi, limit+1)
	if err != nil {
		return nil, err
	}
	// A list that hit the limit is complete only below its last sequence
	// number.
	cut := hi
	for _, l := range lists {
		if len(l) > limit && l[limit].v-1 < cut {
			cut = l[limit].v - 1
		}
	}
	if cut <= since && cut < hi {
		// The next transaction alone exceeds the limit; take it whole.
		cut = 0
		for _, l := range lists {
			if len(l) > 0 && (cut == 0 || l[0].v < cut) {
				cut = l[0].v
			}
		}
		if lists, err = fetch(cut, -1); err != nil {
			return nil, err
		}
	}

	var rows []*exRow
	for _, l := range lists {
		for _, r := range l {
			if r.v <= cut {
				rows = append(rows, r)
			}
		}
	}
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].v < rows[j].v })

	out := &Extract{Upto: cut, Head: cut == hi, LocalOnly: true, Floor: s.floor.Load()}
	for _, r := range rows {
		if r.stamp.Site == s.site && r.stamp.H > out.Mark {
			out.Mark = r.stamp.H
		}
		for _, st := range r.stamps {
			if st.Site == s.site && st.H > out.Mark {
				out.Mark = st.H
			}
		}
	}

	rows, err = s.withParents(ctx, c, rows, cut)
	if err != nil {
		return nil, err
	}
	if !out.Head {
		// Rows that changed after cut may hold older local writes.
		out.Mark = 0
	}
	out.Batch, err = s.build(ctx, c, rows, base, &f, &out.LocalOnly)
	if err != nil {
		return nil, err
	}
	if out.Head {
		if out.Peers, err = s.peers(ctx, c); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// rowKey identifies a row within a batch.
func rowKey(t *table, pk []any) string {
	k, _ := change.EncodeKey(pk)
	return t.Name + "\x00" + string(k)
}

// withParents appends the parent rows that rows refer to and that changed
// after sequence number cut, and their parents in turn.
func (s *Store) withParents(ctx context.Context, c *conn, rows []*exRow, cut uint64) ([]*exRow, error) {
	seen := make(map[string]bool, len(rows))
	for _, r := range rows {
		seen[rowKey(r.t, r.pk)] = true
	}
	for i := 0; i < len(rows); i++ {
		r := rows[i]
		if r.cl%2 == 0 {
			continue
		}
		for k := range r.t.FKs {
			fk := &r.t.FKs[k]
			parent := s.tables[strings.ToLower(fk.Parent)]
			vals, ok := r.values(fk.Cols)
			if !ok || parent == nil {
				continue
			}
			var conds []string
			for _, pc := range fk.ParentCols {
				conds = append(conds, "t."+schema.Quote(pc)+" = ?")
			}
			raw, err := c.all(ctx, parent.extractSQL(strings.Join(conds, " AND ")+" AND k.__v > ?"), append(vals, cut)...)
			if err != nil {
				return nil, err
			}
			for _, pr := range raw {
				p := s.scan(parent, pr)
				if key := rowKey(parent, p.pk); !seen[key] {
					seen[key] = true
					p.extra = true
					rows = append(rows, p)
				}
			}
		}
	}
	return rows, nil
}

// values returns the row's values of cols, and false if one of them is
// NULL.
func (r *exRow) values(cols []string) ([]any, bool) {
	out := make([]any, len(cols))
	for i, c := range cols {
		if di, ok := r.t.dataIdx[c]; ok {
			out[i] = r.vals[di]
		} else {
			for k, pk := range r.t.PK {
				if pk == c {
					out[i] = r.pk[k]
				}
			}
		}
		if out[i] == nil {
			return nil, false
		}
	}
	return out, true
}

// build turns rows into a batch, keeping the cells that changed after
// base and that the receiver does not have.
func (s *Store) build(ctx context.Context, c *conn, rows []*exRow, base uint64, f *Filter, localOnly *bool) (*change.Batch, error) {
	b := &change.Batch{}
	tableIdx := map[*table]int{}
	note := func(st change.Stamp) {
		if st.Site != s.site {
			*localOnly = false
		}
	}
	for _, r := range rows {
		row := change.Row{PK: r.pk, CL: r.cl, Stamp: r.stamp}
		if row.Alive() {
			for i := range r.t.Data {
				if (r.vers[i] <= base && !r.extra) || f.has(r.stamps[i]) {
					continue
				}
				cell := change.Cell{Col: i, Val: r.vals[i], Stamp: r.stamps[i]}
				if r.t.counters[i] {
					var err error
					if cell.Counter, err = s.counterEntries(ctx, c, r.t, r.pk, r.t.Data[i]); err != nil {
						return nil, err
					}
				}
				note(cell.Stamp)
				row.Cells = append(row.Cells, cell)
			}
		}
		if len(row.Cells) == 0 && f.has(r.stamp) {
			continue
		}
		if !f.has(r.stamp) {
			note(r.stamp)
		}
		ti, ok := tableIdx[r.t]
		if !ok {
			ti = len(b.Tables)
			tableIdx[r.t] = ti
			b.Tables = append(b.Tables, change.TableDef{Name: r.t.Name, PK: r.t.PK, Cols: r.t.Data})
		}
		row.Table = ti
		b.Rows = append(b.Rows, row)
	}
	return b, nil
}

// counterEntries reads the per-site totals of a counter column.
func (s *Store) counterEntries(ctx context.Context, c *conn, t *table, pk []any, col string) ([]change.CounterEntry, error) {
	key, err := change.EncodeKey(pk)
	if err != nil {
		return nil, err
	}
	raw, err := c.all(ctx, `SELECT site, pos, neg FROM `+schema.CounterTable+` WHERE tbl = ? AND key = ? AND col = ? ORDER BY site`, t.Name, key, col)
	if err != nil {
		return nil, err
	}
	out := make([]change.CounterEntry, len(raw))
	for i, r := range raw {
		out[i] = change.CounterEntry{Site: s.siteByOrd(r[0].(int64)), Pos: r[1].(int64), Neg: r[2].(int64)}
	}
	return out, nil
}
