package store

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/tpyle/rdb/internal/change"
	"github.com/tpyle/rdb/internal/hlc"
	"github.com/tpyle/rdb/internal/schema"
)

// Kinds of conflict.
const (
	KindUnique     = "unique"
	KindForeignKey = "foreign_key"
	KindConstraint = "constraint"
)

// Conflict describes a row that a repair removed or changed because the
// merged data broke a constraint.
type Conflict struct {
	At    time.Time
	Table string
	// Key holds the primary key values of the row.
	Key []any
	// Kind is one of the Kind constants.
	Kind string
	// Detail says what happened in words.
	Detail string
	// Row holds the row's values before the repair, by column name.
	Row map[string]any
}

// PeerUpdate records where a batch came from.
type PeerUpdate struct {
	// Site is the node the batch was read from; zero if none.
	Site change.SiteID
	// Upto and Mark are the values of the Extract the batch came in.
	Upto, Mark uint64
	// Base is the sender's sequence number up to which this node holds
	// all of its changes once the batch is merged: the Upto of the last
	// Extract that had Head set. Zero leaves the stored value alone.
	Base uint64
	// Floor is the sender's floor (see Store.Floor).
	Floor uint64
	// Inherit holds the sender's own reading positions, sent with Head.
	// They are valid here once the batch is merged, because this node
	// then holds everything the sender holds.
	Inherit []PeerState
}

// ApplyResult counts what a merge did.
type ApplyResult struct {
	// Changed is the number of rows whose state changed.
	Changed int
	// Conflicts is the number of repairs.
	Conflicts int
}

// Apply merges a batch of changes into the database in one transaction
// and records the sender's position. Merging is idempotent and does not
// depend on the order in which batches arrive.
//
// The rules: of two versions of a row the one with the greater causal
// length wins as a whole; within the same causal length each column takes
// the value with the greater stamp, counters take the greater total per
// site, and columns with a merge function take its result. Rows that then
// break a unique index, a foreign key or another constraint are repaired
// by local writes, which replicate like any other write.
func (s *Store) Apply(ctx context.Context, b *change.Batch, from PeerUpdate) (ApplyResult, error) {
	a := &applier{s: s, ctx: context.WithoutCancel(ctx), live: ctx, from: from}
	if err := a.prepare(b); err != nil {
		return ApplyResult{}, err
	}
	if err := s.lock(ctx); err != nil {
		return ApplyResult{}, err
	}
	before := s.seq.Load()
	err := s.reserve(ctx)
	if err == nil {
		err = s.ensureSites(ctx, a.sites)
	}
	if err == nil {
		// Most batches keep every foreign key intact at every step, so
		// the first run checks them as each statement runs. If one
		// fails, the batch runs again with the checks put off to the
		// commit, so that rows may arrive in any order and the repairs
		// can deal with what stays broken.
		a.deferred = !a.hasForeignKeys()
		err = a.run(b, false)
		if !a.deferred && isForeignKey(err) {
			s.fkRetries++
			a.reset()
			a.deferred = true
			err = a.run(b, false)
		}
		if isForeignKey(err) {
			// A foreign key was still broken at commit. Run again and
			// check every foreign key of every table.
			a.reset()
			err = a.run(b, true)
		}
	}
	s.unlock(before)
	if err != nil {
		return ApplyResult{}, err
	}
	if s.opts.OnConflict != nil {
		for _, c := range a.conflicts {
			s.opts.OnConflict(c)
		}
	}
	return ApplyResult{Changed: a.changed, Conflicts: len(a.conflicts)}, nil
}

// applier holds the state of one Apply call.
type applier struct {
	s *Store
	// ctx is the context statements run with. It cannot be cancelled:
	// for one that can, the SQLite driver starts a goroutine per
	// statement. live is the caller's context, checked between rows.
	ctx  context.Context
	live context.Context
	from PeerUpdate

	// deferred is set when foreign keys are checked at commit rather
	// than by each statement. While it is not set, a foreign key that
	// fails ends the run.
	deferred bool

	// Scratch space, reused from row to row.
	nv   []driver.NamedValue
	dest []driver.Value
	key  []byte
	lc   clockRow

	// maps[i] translates table i of the batch.
	maps  []tableMap
	sites []change.SiteID
	maxH  uint64

	changed   int
	conflicts []Conflict
	// pending holds the keys of batch rows not applied yet.
	pending map[string]bool
	// touched lists rows whose foreign keys must be checked.
	touched []touchedRow
}

type tableMap struct {
	t *table
	// cols maps a column index of the batch to a data column index.
	cols []int
}

type touchedRow struct {
	t  *table
	pk []any
}

// prepare checks the batch against the schema and the clock.
func (a *applier) prepare(b *change.Batch) error {
	s := a.s
	a.maps = make([]tableMap, len(b.Tables))
	for i, def := range b.Tables {
		t := s.tables[strings.ToLower(def.Name)]
		if t == nil {
			return fmt.Errorf("%w: table %s", ErrSchema, def.Name)
		}
		if strings.Join(def.PK, "\x00") != strings.Join(t.PK, "\x00") {
			return fmt.Errorf("%w: primary key of table %s", ErrSchema, def.Name)
		}
		m := tableMap{t: t, cols: make([]int, len(def.Cols))}
		for k, c := range def.Cols {
			idx, ok := t.dataIdx[c]
			if !ok {
				return fmt.Errorf("%w: column %s.%s", ErrSchema, def.Name, c)
			}
			m.cols[k] = idx
		}
		a.maps[i] = m
	}
	seen := map[change.SiteID]bool{}
	note := func(st change.Stamp) {
		if st.H > a.maxH {
			a.maxH = st.H
		}
		if !seen[st.Site] {
			seen[st.Site] = true
			a.sites = append(a.sites, st.Site)
		}
	}
	for i := range b.Rows {
		r := &b.Rows[i]
		if r.Table < 0 || r.Table >= len(a.maps) || len(r.PK) != len(a.maps[r.Table].t.PK) {
			return fmt.Errorf("%w: malformed row", ErrSchema)
		}
		note(r.Stamp)
		for k := range r.Cells {
			c := &r.Cells[k]
			if c.Col < 0 || c.Col >= len(a.maps[r.Table].cols) {
				return fmt.Errorf("%w: malformed cell", ErrSchema)
			}
			note(c.Stamp)
			for _, ce := range c.Counter {
				note(change.Stamp{Site: ce.Site})
			}
		}
	}
	if !a.from.Site.IsZero() {
		note(change.Stamp{Site: a.from.Site})
	}
	for _, p := range a.from.Inherit {
		note(change.Stamp{Site: p.Site})
	}
	if ahead := s.clock.Ahead(hlc.Timestamp(a.maxH)); ahead > s.opts.MaxDrift {
		return fmt.Errorf("%w: by %v", ErrClockDrift, ahead.Round(time.Second))
	}
	return nil
}

func (a *applier) reset() {
	a.changed, a.conflicts, a.touched = 0, nil, nil
	a.nv = a.nv[:0]
}

// repairable reports whether err is a constraint failure that the caller
// should repair rather than pass on.
func (a *applier) repairable(err error) bool {
	return IsConstraint(err) && (a.deferred || !isForeignKey(err))
}

// run applies the batch in one transaction.
func (a *applier) run(b *change.Batch, checkAll bool) (err error) {
	s := a.s
	wc := s.wc
	if err := wc.run(a.ctx, "BEGIN IMMEDIATE"); err != nil {
		return err
	}
	s.applying = true
	defer func() {
		s.applying = false
		if err != nil {
			_ = wc.run(context.Background(), "ROLLBACK")
		}
	}()
	// This statement makes SQLite compile every cached statement of the
	// connection again, local writes included, which is why it only runs
	// when a batch needs it.
	if a.deferred && a.hasForeignKeys() {
		if err := wc.run(a.ctx, "PRAGMA defer_foreign_keys = ON"); err != nil {
			return err
		}
	}
	// Repairs are local writes and must be newer than what they react to.
	s.clock.Observe(hlc.Timestamp(a.maxH))

	// Only rows of tables with a unique index can clash with each other.
	a.pending = map[string]bool{}
	for i := range b.Rows {
		if t := a.maps[b.Rows[i].Table].t; len(t.Uniques) > 0 {
			a.pending[rowKey(t, b.Rows[i].PK)] = true
		}
	}
	var later []*change.Row
	for i := range b.Rows {
		if i%64 == 0 {
			if err := a.live.Err(); err != nil {
				return err
			}
		}
		r := &b.Rows[i]
		wait, err := a.row(r, true)
		if err != nil {
			return err
		}
		if wait {
			later = append(later, r)
			continue
		}
		if t := a.maps[r.Table].t; len(t.Uniques) > 0 {
			delete(a.pending, rowKey(t, r.PK))
		}
	}
	a.pending = nil
	for _, r := range later {
		if _, err := a.row(r, false); err != nil {
			return err
		}
	}

	for _, tr := range a.touched {
		if err := a.checkParents(tr.t, tr.pk); err != nil {
			return err
		}
	}
	if checkAll {
		if err := a.checkAllParents(); err != nil {
			return err
		}
	}
	if err := a.savePeers(); err != nil {
		return err
	}
	return wc.run(a.ctx, "COMMIT")
}

// hasForeignKeys reports whether a table of the batch refers to another
// table or is referred to.
func (a *applier) hasForeignKeys() bool {
	for i := range a.maps {
		if t := a.maps[i].t; len(t.FKs) > 0 || len(t.refs) > 0 {
			return true
		}
	}
	return false
}

// localStamp returns the stamp of a write made by this transaction.
func (a *applier) localStamp() change.Stamp {
	a.s.stamp()
	return change.Stamp{H: uint64(a.s.txH), Site: a.s.site}
}

// seq returns the sequence number of this transaction.
func (a *applier) seq() uint64 {
	a.s.stamp()
	return a.s.txSeq
}

// ord returns the site number of id, which ensureSites has assigned.
func (a *applier) ord(id change.SiteID) int64 {
	n, _ := a.s.ordOf(id)
	return n
}

// clockRow is the local clock state of a row.
type clockRow struct {
	exists bool
	cl     uint64
	stamp  change.Stamp
	cells  []change.Stamp
}

// bind appends arguments for the next statement.
func (a *applier) bind(vals ...any) {
	for _, v := range vals {
		switch x := v.(type) {
		case uint64:
			v = int64(x)
		case int:
			v = int64(x)
		}
		a.nv = append(a.nv, driver.NamedValue{Ordinal: len(a.nv) + 1, Value: v})
	}
}

// exec runs a statement with the bound arguments.
func (a *applier) exec(sql string) error {
	_, err := a.s.wc.exec(a.ctx, sql, a.nv)
	a.nv = a.nv[:0]
	return err
}

// execQuiet runs a statement that writes table t with the triggers of t
// skipped: the caller writes the clock row itself. Triggers of other
// tables, which foreign key actions may fire, run as usual.
func (a *applier) execQuiet(t *table, sql string) error {
	if !t.selfRef {
		a.s.skip = t.idx
	}
	err := a.exec(sql)
	a.s.skip = -1
	return err
}

// first runs a query with the bound arguments and stores its first row
// in dest.
func (a *applier) first(sql string, dest []driver.Value) (bool, error) {
	ok, err := a.s.wc.first(a.ctx, sql, a.nv, dest)
	a.nv = a.nv[:0]
	return ok, err
}

// scratch returns a buffer for a result row of n columns.
func (a *applier) scratch(n int) []driver.Value {
	if cap(a.dest) < n {
		a.dest = make([]driver.Value, n)
	}
	return a.dest[:n]
}

// readClock loads the clock row of a row into lc.
func (a *applier) readClock(t *table, pk []any, lc *clockRow) error {
	lc.exists, lc.cl, lc.stamp = false, 0, change.Stamp{}
	if cap(lc.cells) < len(t.Data) {
		lc.cells = make([]change.Stamp, len(t.Data))
	}
	lc.cells = lc.cells[:len(t.Data)]
	clear(lc.cells)
	r := a.scratch(3 + 2*len(t.Data))
	a.bind(pk...)
	ok, err := a.first(t.sqlClock, r)
	if err != nil || !ok {
		return err
	}
	lc.exists = true
	lc.cl = uint64(r[0].(int64))
	lc.stamp = change.Stamp{H: uint64(r[1].(int64)), Site: a.s.siteByOrd(r[2].(int64))}
	for i := range t.Data {
		lc.cells[i] = change.Stamp{H: uint64(r[3+2*i].(int64)), Site: a.s.siteByOrd(r[4+2*i].(int64))}
	}
	return nil
}

// readRow returns the values of the data columns of a row, or nil if the
// row does not exist.
func (a *applier) readRow(t *table, pk []any) ([]any, error) {
	r := a.scratch(max(len(t.Data), 1))
	a.bind(pk...)
	ok, err := a.first(t.sqlRow, r)
	if err != nil || !ok {
		return nil, err
	}
	out := make([]any, len(t.Data))
	for i := range out {
		out[i] = r[i]
	}
	return out, nil
}

func quoteList(names []string) string {
	parts := make([]string, len(names))
	for i, n := range names {
		parts[i] = schema.Quote(n)
	}
	return strings.Join(parts, ", ")
}

// row merges one row. With mayWait set it returns true, without doing
// anything, when the row clashes on a unique index with a row that comes
// later in the batch.
func (a *applier) row(r *change.Row, mayWait bool) (wait bool, err error) {
	m := &a.maps[r.Table]
	t := m.t
	lc := &a.lc
	if err := a.readClock(t, r.PK, lc); err != nil {
		return false, err
	}
	switch {
	case lc.exists && r.CL < lc.cl:
		return false, nil
	case !lc.exists || r.CL > lc.cl:
		if r.Alive() {
			return a.adopt(m, r, lc, mayWait)
		}
		return false, a.bury(t, r, lc)
	}
	// Same causal length: the row is in the same state on both sides.
	if r.Compare(lc.stamp) > 0 {
		a.bind(r.H, a.ord(r.Site), a.seq())
		a.bind(r.PK...)
		if err := a.exec(t.sqlStamp); err != nil {
			return false, err
		}
		a.s.note(t, r.PK)
		lc.stamp = r.Stamp
		a.changed++
	}
	if !r.Alive() || len(r.Cells) == 0 {
		return false, nil
	}
	return a.cells(m, r, lc, mayWait)
}

// adopt replaces whatever is known locally about a row by a newer
// incarnation of it.
func (a *applier) adopt(m *tableMap, r *change.Row, lc *clockRow, mayWait bool) (bool, error) {
	t := m.t
	// A row exists here only if its clock row says it is alive. Read
	// that before looking at other rows, which reuses lc.
	had := lc.exists && lc.cl%2 == 1
	lost := ""
	if len(t.Uniques) > 0 {
		vals := make(map[int]any, len(r.Cells))
		for i := range r.Cells {
			vals[m.cols[r.Cells[i].Col]] = r.Cells[i].Val
		}
		var wait bool
		var err error
		lost, wait, err = a.resolveUnique(t, r.PK, vals, r.Stamp, mayWait)
		if err != nil || wait {
			return wait, err
		}
	}
	if had {
		old, err := a.readRow(t, r.PK)
		if err != nil {
			return false, err
		}
		if old != nil {
			if err := a.deleteRow(t, r.PK, old, true); err != nil {
				return false, err
			}
		}
	}
	a.changed++
	st := a.adoptStmts(m, r)
	if lost == "" {
		a.bind(r.PK...)
		for i := range r.Cells {
			a.bind(r.Cells[i].Val)
		}
		err := a.execQuiet(t, st.data)
		switch {
		case err == nil:
		case a.repairable(err):
			lost = err.Error()
		default:
			return false, err
		}
	}
	if lost != "" {
		// The row cannot exist here. Record it as deleted, one step
		// later than the incarnation that was refused, so that the
		// delete reaches every node.
		row := map[string]any{}
		for i := range r.Cells {
			row[t.Data[m.cols[r.Cells[i].Col]]] = r.Cells[i].Val
		}
		kind := KindUnique
		if !strings.HasPrefix(lost, "unique:") {
			kind = KindConstraint
		}
		if err := a.conflict(t, r.PK, kind, strings.TrimPrefix(lost, "unique:"), row); err != nil {
			return false, err
		}
		return false, a.writeSentinel(t, r.PK, r.CL+1, a.localStamp())
	}

	// The clock row takes the stamps that came with the row. Where the
	// triggers ran (see execQuiet), this replaces what they wrote.
	seq := a.seq()
	a.bind(r.PK...)
	a.bind(r.CL, r.H, a.ord(r.Site), seq)
	for i := range r.Cells {
		c := &r.Cells[i]
		a.bind(c.H, a.ord(c.Site), seq)
	}
	if err := a.exec(st.clock); err != nil {
		return false, err
	}
	a.s.note(t, r.PK)
	for i := range r.Cells {
		c := &r.Cells[i]
		if t.counters[m.cols[c.Col]] {
			if err := a.writeCounter(t, r.PK, t.Data[m.cols[c.Col]], c.Counter); err != nil {
				return false, err
			}
		}
	}
	if len(t.FKs) > 0 {
		a.touched = append(a.touched, touchedRow{t, r.PK})
	}
	return false, nil
}

// maxStmts bounds the statements kept per table for the column sets that
// changes arrive with.
const maxStmts = 128

// adoptStmts returns the statements that insert r and its clock row.
func (a *applier) adoptStmts(m *tableMap, r *change.Row) adoptStmts {
	t := m.t
	a.key = a.key[:0]
	for i := range r.Cells {
		a.key = binary.AppendUvarint(a.key, uint64(m.cols[r.Cells[i].Col]))
	}
	if st, ok := t.adoptSQL[string(a.key)]; ok {
		return st
	}
	cols := append([]string{}, t.PK...)
	clock := append(append([]string{}, t.PK...), "__cl", "__h", "__s", "__v")
	for i := range r.Cells {
		name := t.Data[m.cols[r.Cells[i].Col]]
		cols = append(cols, name)
		clock = append(clock, name+"__h", name+"__s", name+"__v")
	}
	st := adoptStmts{
		data:  "INSERT INTO " + schema.Quote(t.Name) + "(" + quoteList(cols) + ") VALUES(" + placeholders(len(cols)) + ")",
		clock: "INSERT OR REPLACE INTO " + schema.Quote(t.Clock()) + "(" + quoteList(clock) + ") VALUES(" + placeholders(len(clock)) + ")",
	}
	if len(t.adoptSQL) >= maxStmts {
		clear(t.adoptSQL)
	}
	t.adoptSQL[string(a.key)] = st
	return st
}

func placeholders(n int) string {
	return strings.TrimSuffix(strings.Repeat("?, ", n), ", ")
}

// bury records that a row is deleted and removes its data.
func (a *applier) bury(t *table, r *change.Row, lc *clockRow) error {
	if lc.exists && lc.cl%2 == 1 {
		old, err := a.readRow(t, r.PK)
		if err != nil {
			return err
		}
		if old != nil {
			if err := a.deleteRow(t, r.PK, old, true); err != nil {
				return err
			}
		}
	}
	a.changed++
	return a.writeSentinel(t, r.PK, r.CL, r.Stamp)
}

// writeSentinel sets the causal length and the stamp of a row's clock
// row, creating it if needed.
func (a *applier) writeSentinel(t *table, pk []any, cl uint64, st change.Stamp) error {
	a.bind(pk...)
	a.bind(cl, st.H, a.ord(st.Site), a.seq())
	a.s.note(t, pk)
	return a.exec(t.sqlSentinel)
}

// cells merges the cells of a row that exists on both sides.
func (a *applier) cells(m *tableMap, r *change.Row, lc *clockRow, mayWait bool) (bool, error) {
	t := m.t
	type win struct {
		idx   int
		val   any
		stamp change.Stamp
		// counter is set for a counter column whose totals changed.
		counter []change.CounterEntry
		// sameValue is set when only the stamp changes.
		sameValue bool
	}
	var wins []win
	var current []any
	load := func() error {
		if current != nil {
			return nil
		}
		var err error
		if current, err = a.readRow(t, r.PK); err == nil && current == nil {
			current = make([]any, len(t.Data))
		}
		return err
	}
	for i := range r.Cells {
		c := &r.Cells[i]
		idx := m.cols[c.Col]
		cmp := c.Compare(lc.cells[idx])
		switch {
		case t.counters[idx]:
			merged, total, grew, covered, err := a.mergeCounter(t, r.PK, t.Data[idx], c.Counter)
			if err != nil {
				return false, err
			}
			// As with merge functions below, the stamp names the
			// content: equal totals must end up with equal stamps.
			switch {
			case grew && covered:
				wins = append(wins, win{idx: idx, val: total, stamp: c.Stamp, counter: merged})
			case grew:
				wins = append(wins, win{idx: idx, val: total, stamp: a.localStamp(), counter: merged})
			case covered && cmp > 0:
				wins = append(wins, win{idx: idx, val: total, stamp: c.Stamp, sameValue: true})
			case !covered && cmp > 0:
				// A newer write on the other side lacks totals known
				// here. Stamp the local totals anew so they travel back.
				wins = append(wins, win{idx: idx, val: total, stamp: a.localStamp(), sameValue: true})
			}
		case t.mergers[idx] != nil:
			if cmp == 0 {
				continue
			}
			if err := load(); err != nil {
				return false, err
			}
			merged := normalize(t.mergers[idx](current[idx], c.Val))
			switch {
			case equal(merged, c.Val):
				// Taking the remote stamp with the remote value makes
				// equal values end up with equal stamps on all nodes.
				if !equal(merged, current[idx]) || cmp > 0 {
					wins = append(wins, win{idx: idx, val: c.Val, stamp: c.Stamp, sameValue: equal(merged, current[idx])})
				}
			case equal(merged, current[idx]):
				// The local value already covers the remote one. If the
				// remote one is the newer write, its writer has not seen
				// the local value, or wrote over it: stamp the local
				// value anew so that it travels back.
				if cmp > 0 {
					wins = append(wins, win{idx: idx, val: merged, stamp: a.localStamp(), sameValue: true})
				}
			default:
				wins = append(wins, win{idx: idx, val: merged, stamp: a.localStamp()})
			}
		case cmp > 0:
			wins = append(wins, win{idx: idx, val: c.Val, stamp: c.Stamp})
		}
	}
	if len(wins) == 0 {
		return false, nil
	}

	// A new value in a unique column may clash with another row.
	needUnique := false
	for _, w := range wins {
		needUnique = needUnique || (t.uniqueCols[w.idx] && !w.sameValue)
	}
	if needUnique {
		if err := load(); err != nil {
			return false, err
		}
		vals := make(map[int]any, len(t.Data))
		for i, v := range current {
			vals[i] = v
		}
		for _, w := range wins {
			vals[w.idx] = w.val
		}
		lost, wait, err := a.resolveUnique(t, r.PK, vals, lc.stamp, mayWait)
		if err != nil || wait {
			return wait, err
		}
		if lost != "" {
			a.changed++
			return false, a.removeRow(t, r.PK, KindUnique, strings.TrimPrefix(lost, "unique:"))
		}
	}

	// The statements depend on which columns won and whether their
	// values change.
	a.key = a.key[:0]
	for _, w := range wins {
		n := uint64(w.idx) << 1
		if w.sameValue {
			n |= 1
		}
		a.key = binary.AppendUvarint(a.key, n)
	}
	st, ok := t.cellSQL[string(a.key)]
	if !ok {
		var set, clockSet []string
		for _, w := range wins {
			name := t.Data[w.idx]
			if !w.sameValue {
				set = append(set, schema.Quote(name)+" = ?")
			}
			clockSet = append(clockSet, schema.Quote(name+"__h")+" = ?", schema.Quote(name+"__s")+" = ?", schema.Quote(name+"__v")+" = ?")
		}
		if len(set) > 0 {
			st.data = "UPDATE " + schema.Quote(t.Name) + " SET " + strings.Join(set, ", ") + " WHERE " + t.Where("")
		}
		st.clock = "UPDATE " + schema.Quote(t.Clock()) + " SET __v = ?, " + strings.Join(clockSet, ", ") + " WHERE " + t.Where("")
		if len(t.cellSQL) >= maxStmts {
			clear(t.cellSQL)
		}
		t.cellSQL[string(a.key)] = st
	}

	seq := a.seq()
	a.changed++
	fk := false
	if st.data != "" {
		for _, w := range wins {
			if !w.sameValue {
				a.bind(w.val)
				fk = fk || t.fkCols[w.idx]
			}
		}
		a.bind(r.PK...)
		err := a.execQuiet(t, st.data)
		if a.repairable(err) {
			return false, a.removeRow(t, r.PK, KindConstraint, err.Error())
		}
		if err != nil {
			return false, err
		}
	}
	for _, w := range wins {
		if w.counter != nil {
			if err := a.writeCounter(t, r.PK, t.Data[w.idx], w.counter); err != nil {
				return false, err
			}
		}
	}
	a.bind(seq)
	for _, w := range wins {
		a.bind(w.stamp.H, a.ord(w.stamp.Site), seq)
	}
	a.bind(r.PK...)
	if err := a.exec(st.clock); err != nil {
		return false, err
	}
	a.s.note(t, r.PK)
	if fk {
		a.touched = append(a.touched, touchedRow{t, r.PK})
	}
	return false, nil
}

// normalize converts the result of a merge function to a value SQLite
// stores as is.
func normalize(v any) any {
	switch v := v.(type) {
	case int:
		return int64(v)
	case bool:
		if v {
			return int64(1)
		}
		return int64(0)
	}
	return v
}

// equal compares two column values.
func equal(a, b any) bool {
	ab, ok1 := a.([]byte)
	bb, ok2 := b.([]byte)
	if ok1 || ok2 {
		return ok1 && ok2 && bytes.Equal(ab, bb)
	}
	return a == b
}

// resolveUnique checks the values a row is about to take against the
// unique indexes of its table. Of two rows that claim the same value the
// one created first keeps it: a clashing row that was created later is
// removed here, and if the row at hand is the later one, the reason is
// returned in lost. With mayWait set, a clash with a row that comes later
// in the batch is reported as wait instead.
func (a *applier) resolveUnique(t *table, pk []any, vals map[int]any, created change.Stamp, mayWait bool) (lost string, wait bool, err error) {
	for _, u := range t.Uniques {
		var conds []string
		var args []any
		complete := true
		for _, c := range u.Cols {
			var v any
			if idx, ok := t.dataIdx[c]; ok {
				v, ok = vals[idx]
				complete = complete && ok
			} else {
				for k, name := range t.PK {
					if name == c {
						v = pk[k]
					}
				}
			}
			// NULL never clashes.
			complete = complete && v != nil
			conds = append(conds, schema.Quote(c)+" = ?")
			args = append(args, v)
		}
		if !complete {
			continue
		}
		raw, err := a.s.wc.all(a.ctx, "SELECT "+quoteList(t.PK)+" FROM "+schema.Quote(t.Name)+" WHERE "+
			strings.Join(conds, " AND ")+" AND NOT ("+t.Where("")+")", append(args, pk...)...)
		if err != nil {
			return "", false, err
		}
		for _, other := range raw {
			if mayWait && a.pending[rowKey(t, other)] {
				return "", true, nil
			}
			var oc clockRow
			if err := a.readClock(t, other, &oc); err != nil {
				return "", false, err
			}
			detail := fmt.Sprintf("another row has the same value for %s", strings.Join(u.Cols, ", "))
			if older(created, pk, oc.stamp, other) {
				a.changed++
				if err := a.removeRow(t, other, KindUnique, detail); err != nil {
					return "", false, err
				}
				continue
			}
			return "unique:" + detail, false, nil
		}
	}
	return "", false, nil
}

// older reports whether the row created at stamp a comes before the row
// created at stamp b. Rows created by the same write are ordered by key.
func older(a change.Stamp, apk []any, b change.Stamp, bpk []any) bool {
	if c := a.Compare(b); c != 0 {
		return c < 0
	}
	ak, _ := change.EncodeKey(apk)
	bk, _ := change.EncodeKey(bpk)
	return bytes.Compare(ak, bk) < 0
}

// removeRow deletes a row as a repair and records the conflict. The
// delete is a local write: the triggers stamp it and it replicates.
func (a *applier) removeRow(t *table, pk []any, kind, detail string) error {
	vals, err := a.readRow(t, pk)
	if err != nil || vals == nil {
		return err
	}
	row := make(map[string]any, len(vals))
	for i, v := range vals {
		row[t.Data[i]] = v
	}
	if err := a.conflict(t, pk, kind, detail, row); err != nil {
		return err
	}
	return a.deleteRow(t, pk, vals, false)
}

// deleteRow deletes a row whose data column values are vals. Children
// that would block the delete are removed first, as conflicts; SQLite
// carries out the other foreign key actions itself. With quiet set the
// caller writes the row's clock row, so the triggers of t are skipped.
func (a *applier) deleteRow(t *table, pk []any, vals []any, quiet bool) error {
	for _, ref := range t.refs {
		if !restricts(ref.fk) {
			continue
		}
		var conds []string
		var args []any
		for i, pc := range ref.fk.ParentCols {
			var v any
			if idx, ok := t.dataIdx[pc]; ok {
				v = vals[idx]
			} else {
				for k, name := range t.PK {
					if name == pc {
						v = pk[k]
					}
				}
			}
			conds = append(conds, schema.Quote(ref.fk.Cols[i])+" = ?")
			args = append(args, v)
		}
		kids, err := a.s.wc.all(a.ctx, "SELECT "+quoteList(ref.child.PK)+" FROM "+schema.Quote(ref.child.Name)+" WHERE "+strings.Join(conds, " AND "), args...)
		if err != nil {
			return err
		}
		for _, kid := range kids {
			if ref.child == t && equalKeys(kid, pk) {
				continue // a row that refers to itself
			}
			if err := a.removeRow(ref.child, kid, KindForeignKey, "the row it refers to in "+t.Name+" was deleted"); err != nil {
				return err
			}
		}
	}
	if !quiet || t.selfRef {
		a.bind(pk...)
		return a.exec(t.sqlDelete)
	}
	if t.hasCounters {
		// The trigger that is skipped would have done this.
		key, err := change.EncodeKey(pk)
		if err != nil {
			return err
		}
		a.bind(t.Name, key)
		if err := a.exec(`DELETE FROM ` + schema.CounterTable + ` WHERE tbl = ? AND key = ?`); err != nil {
			return err
		}
	}
	a.bind(pk...)
	return a.execQuiet(t, t.sqlDelete)
}

func equalKeys(a, b []any) bool {
	for i := range a {
		if !equal(a[i], b[i]) {
			return false
		}
	}
	return len(a) == len(b)
}

// checkParents repairs the foreign keys of one row whose parent is
// missing. A parent can only be missing because it was deleted, here or
// on the way, so the row is treated as the foreign key's ON DELETE action
// says.
func (a *applier) checkParents(t *table, pk []any) error {
	for i := range t.FKs {
		fk := &t.FKs[i]
		var conds []string
		for k, c := range fk.Cols {
			conds = append(conds, "c."+schema.Quote(c)+" IS NOT NULL")
			conds = append(conds, "p."+schema.Quote(fk.ParentCols[k])+" = c."+schema.Quote(c))
		}
		var notNull, join []string
		for k := 0; k < len(conds); k += 2 {
			notNull = append(notNull, conds[k])
			join = append(join, conds[k+1])
		}
		raw, err := a.s.wc.all(a.ctx, "SELECT 1 FROM "+schema.Quote(t.Name)+" c WHERE "+t.Where("c.")+" AND "+strings.Join(notNull, " AND ")+
			" AND NOT EXISTS (SELECT 1 FROM "+schema.Quote(fk.Parent)+" p WHERE "+strings.Join(join, " AND ")+")", pk...)
		if err != nil {
			return err
		}
		if len(raw) == 0 {
			continue
		}
		detail := "the row it refers to in " + fk.Parent + " does not exist"
		var set []string
		switch fk.OnDelete {
		case "SET NULL":
			for _, c := range fk.Cols {
				set = append(set, schema.Quote(c)+" = NULL")
			}
		case "SET DEFAULT":
			for _, c := range fk.Cols {
				def := t.Column(c).Default
				if def == "" {
					def = "NULL"
				}
				set = append(set, schema.Quote(c)+" = "+def)
			}
		}
		if set == nil {
			if err := a.removeRow(t, pk, KindForeignKey, detail); err != nil {
				return err
			}
			return nil
		}
		vals, err := a.readRow(t, pk)
		if err != nil {
			return err
		}
		row := make(map[string]any, len(vals))
		for k, v := range vals {
			row[t.Data[k]] = v
		}
		err = a.s.wc.run(a.ctx, "UPDATE "+schema.Quote(t.Name)+" SET "+strings.Join(set, ", ")+" WHERE "+t.Where(""), pk...)
		if a.repairable(err) {
			return a.removeRow(t, pk, KindForeignKey, detail)
		}
		if err != nil {
			return err
		}
		if err := a.conflict(t, pk, KindForeignKey, detail, row); err != nil {
			return err
		}
		if fk.OnDelete == "SET DEFAULT" {
			// The default may itself point at a missing row.
			raw, err := a.s.wc.all(a.ctx, "SELECT 1 FROM "+schema.Quote(t.Name)+" c WHERE "+t.Where("c.")+" AND "+strings.Join(notNull, " AND ")+
				" AND NOT EXISTS (SELECT 1 FROM "+schema.Quote(fk.Parent)+" p WHERE "+strings.Join(join, " AND ")+")", pk...)
			if err != nil {
				return err
			}
			if len(raw) > 0 {
				if err := a.removeRow(t, pk, KindForeignKey, detail); err != nil {
					return err
				}
				return nil
			}
		}
	}
	return nil
}

// checkAllParents checks the foreign keys of every row of every table.
func (a *applier) checkAllParents() error {
	for _, t := range a.s.order {
		if len(t.FKs) == 0 {
			continue
		}
		keys, err := a.s.wc.all(a.ctx, "SELECT "+quoteList(t.PK)+" FROM "+schema.Quote(t.Name))
		if err != nil {
			return err
		}
		for _, pk := range keys {
			if err := a.checkParents(t, pk); err != nil {
				return err
			}
		}
	}
	return nil
}

// conflict stores a conflict in rdb_conflicts and keeps it for the
// callback.
func (a *applier) conflict(t *table, pk []any, kind, detail string, row map[string]any) error {
	c := Conflict{At: a.s.clock.Now().Time(), Table: t.Name, Key: pk, Kind: kind, Detail: detail, Row: row}
	key, err := json.Marshal(pk)
	if err != nil {
		return err
	}
	data, err := json.Marshal(row)
	if err != nil {
		return err
	}
	a.conflicts = append(a.conflicts, c)
	return a.s.wc.run(a.ctx, `INSERT INTO rdb_conflicts(at, tbl, key, kind, detail, data) VALUES(?, ?, ?, ?, ?, ?)`,
		c.At.UnixMilli(), t.Name, string(key), kind, detail, string(data))
}

// mergeCounter combines the local totals of a counter column with remote
// ones, taking the greater total per site. It returns the merged totals,
// their sum, whether any local total grew, and whether the remote totals
// already cover the merged ones.
func (a *applier) mergeCounter(t *table, pk []any, col string, remote []change.CounterEntry) (merged []change.CounterEntry, total int64, grew, covered bool, err error) {
	merged, err = a.s.counterEntries(a.ctx, a.s.wc, t, pk, col)
	if err != nil {
		return nil, 0, false, false, err
	}
	at := make(map[change.SiteID]int, len(merged))
	for i, e := range merged {
		at[e.Site] = i
	}
	theirs := make(map[change.SiteID]change.CounterEntry, len(remote))
	for _, e := range remote {
		theirs[e.Site] = e
		i, ok := at[e.Site]
		if !ok {
			at[e.Site] = len(merged)
			merged = append(merged, e)
			grew = grew || e.Pos != 0 || e.Neg != 0
			continue
		}
		if e.Pos > merged[i].Pos {
			merged[i].Pos, grew = e.Pos, true
		}
		if e.Neg > merged[i].Neg {
			merged[i].Neg, grew = e.Neg, true
		}
	}
	covered = true
	for _, e := range merged {
		total += e.Pos - e.Neg
		if r := theirs[e.Site]; r.Pos != e.Pos || r.Neg != e.Neg {
			covered = false
		}
	}
	return merged, total, grew, covered, nil
}

// writeCounter replaces the stored totals of a counter column.
func (a *applier) writeCounter(t *table, pk []any, col string, entries []change.CounterEntry) error {
	key, err := change.EncodeKey(pk)
	if err != nil {
		return err
	}
	if err := a.s.wc.run(a.ctx, `DELETE FROM `+schema.CounterTable+` WHERE tbl = ? AND key = ? AND col = ?`, t.Name, key, col); err != nil {
		return err
	}
	for _, e := range entries {
		if err := a.s.wc.run(a.ctx, `INSERT INTO `+schema.CounterTable+` VALUES(?, ?, ?, ?, ?, ?)`, t.Name, key, col, a.ord(e.Site), e.Pos, e.Neg); err != nil {
			return err
		}
	}
	return nil
}

// savePeers records the sender's position and takes over its positions
// on other nodes.
func (a *applier) savePeers() error {
	if err := a.s.raiseFloor(a.ctx, a.from.Floor); err != nil {
		return err
	}
	if a.from.Site.IsZero() {
		return nil
	}
	now := a.s.clock.Now().Time().UnixMilli()
	if err := a.s.wc.run(a.ctx, `INSERT INTO __rdb_peers(site, cursor, base, mark, seen) VALUES(?, ?, ?, ?, ?)
		ON CONFLICT(site) DO UPDATE SET cursor = excluded.cursor, base = max(base, excluded.base),
		mark = max(mark, excluded.mark), seen = excluded.seen`,
		a.ord(a.from.Site), a.from.Upto, a.from.Base, a.from.Mark, now); err != nil {
		return err
	}
	for _, p := range a.from.Inherit {
		if p.Site == a.s.site || p.Site == a.from.Site || p.Site.IsZero() {
			continue
		}
		if err := a.s.wc.run(a.ctx, `INSERT INTO __rdb_peers(site, cursor, base, mark) VALUES(?, ?, ?, ?)
			ON CONFLICT(site) DO UPDATE SET cursor = max(cursor, excluded.cursor), base = max(base, excluded.base),
			mark = max(mark, excluded.mark)`,
			a.ord(p.Site), p.Base, p.Base, p.Mark); err != nil {
			return err
		}
	}
	return nil
}
