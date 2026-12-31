package change

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

// formatVersion is the first byte of an encoded batch.
const formatVersion = 1

// Value tags of the encoding.
const (
	tagNil = iota
	tagInt
	tagFloat
	tagText
	tagBlob
)

// ErrCorrupt is returned when encoded data cannot be decoded.
var ErrCorrupt = errors.New("change: corrupt data")

// Encode returns the binary form of b. Values other than nil, int64,
// float64, string and []byte are an error.
func Encode(b *Batch) ([]byte, error) {
	e := encoder{sites: map[SiteID]uint64{}}
	// Rows are encoded first so that the site table is known; the header
	// is put in front afterwards.
	var body encoder
	body.sites = e.sites
	body.uvarint(uint64(len(b.Rows)))
	for i := range b.Rows {
		r := &b.Rows[i]
		if r.Table < 0 || r.Table >= len(b.Tables) {
			return nil, fmt.Errorf("change: row %d refers to table %d of %d", i, r.Table, len(b.Tables))
		}
		t := &b.Tables[r.Table]
		if len(r.PK) != len(t.PK) {
			return nil, fmt.Errorf("change: row %d of %s has %d key values, want %d", i, t.Name, len(r.PK), len(t.PK))
		}
		body.uvarint(uint64(r.Table))
		for _, v := range r.PK {
			if err := body.value(v); err != nil {
				return nil, err
			}
		}
		body.uvarint(r.CL)
		body.stamp(r.Stamp, &e)
		body.uvarint(uint64(len(r.Cells)))
		for _, c := range r.Cells {
			if c.Col < 0 || c.Col >= len(t.Cols) {
				return nil, fmt.Errorf("change: row %d of %s refers to column %d of %d", i, t.Name, c.Col, len(t.Cols))
			}
			body.uvarint(uint64(c.Col))
			if err := body.value(c.Val); err != nil {
				return nil, err
			}
			body.stamp(c.Stamp, &e)
			body.uvarint(uint64(len(c.Counter)))
			for _, ce := range c.Counter {
				body.uvarint(e.site(ce.Site))
				body.varint(ce.Pos)
				body.varint(ce.Neg)
			}
		}
	}

	e.buf = append(e.buf, formatVersion)
	e.uvarint(uint64(len(e.order)))
	for _, s := range e.order {
		e.buf = append(e.buf, s[:]...)
	}
	e.uvarint(uint64(len(b.Tables)))
	for _, t := range b.Tables {
		e.text(t.Name)
		e.strings(t.PK)
		e.strings(t.Cols)
	}
	return append(e.buf, body.buf...), nil
}

type encoder struct {
	buf   []byte
	sites map[SiteID]uint64
	order []SiteID
}

func (e *encoder) uvarint(v uint64) { e.buf = binary.AppendUvarint(e.buf, v) }
func (e *encoder) varint(v int64)   { e.buf = binary.AppendVarint(e.buf, v) }

func (e *encoder) text(s string) {
	e.uvarint(uint64(len(s)))
	e.buf = append(e.buf, s...)
}

func (e *encoder) strings(list []string) {
	e.uvarint(uint64(len(list)))
	for _, s := range list {
		e.text(s)
	}
}

// site returns the index of id in the site table, adding it if needed.
func (e *encoder) site(id SiteID) uint64 {
	if i, ok := e.sites[id]; ok {
		return i
	}
	i := uint64(len(e.order))
	e.sites[id] = i
	e.order = append(e.order, id)
	return i
}

// stamp writes s, taking the site index from the header encoder.
func (e *encoder) stamp(s Stamp, header *encoder) {
	e.uvarint(s.H)
	e.uvarint(header.site(s.Site))
}

func (e *encoder) value(v any) error {
	switch v := v.(type) {
	case nil:
		e.buf = append(e.buf, tagNil)
	case int64:
		e.buf = append(e.buf, tagInt)
		e.varint(v)
	case float64:
		e.buf = append(e.buf, tagFloat)
		e.buf = binary.LittleEndian.AppendUint64(e.buf, math.Float64bits(v))
	case string:
		e.buf = append(e.buf, tagText)
		e.text(v)
	case []byte:
		e.buf = append(e.buf, tagBlob)
		e.uvarint(uint64(len(v)))
		e.buf = append(e.buf, v...)
	default:
		return fmt.Errorf("change: unsupported value type %T", v)
	}
	return nil
}

// Decode parses data produced by Encode. It never panics on bad input and
// returns an error wrapping ErrCorrupt instead.
func Decode(data []byte) (*Batch, error) {
	d := decoder{buf: data}
	if v := d.byte(); d.err == nil && v != formatVersion {
		return nil, fmt.Errorf("%w: unknown format version %d", ErrCorrupt, v)
	}
	sites := make([]SiteID, d.count(16))
	for i := range sites {
		copy(sites[i][:], d.bytes(16))
	}
	b := &Batch{Tables: make([]TableDef, d.count(3))}
	for i := range b.Tables {
		t := &b.Tables[i]
		t.Name = d.text()
		t.PK = d.strings()
		t.Cols = d.strings()
	}
	site := func() SiteID {
		i := d.uvarint()
		if d.err == nil && i >= uint64(len(sites)) {
			d.fail("site index out of range")
		}
		if d.err != nil {
			return SiteID{}
		}
		return sites[i]
	}
	b.Rows = make([]Row, d.count(4))
	for i := range b.Rows {
		r := &b.Rows[i]
		ti := d.uvarint()
		if d.err == nil && ti >= uint64(len(b.Tables)) {
			d.fail("table index out of range")
		}
		if d.err != nil {
			break
		}
		r.Table = int(ti)
		t := &b.Tables[r.Table]
		r.PK = make([]any, len(t.PK))
		for k := range r.PK {
			r.PK[k] = d.value()
		}
		r.CL = d.uvarint()
		r.H = d.uvarint()
		r.Site = site()
		if n := d.count(4); n > 0 {
			r.Cells = make([]Cell, n)
		}
		for k := range r.Cells {
			c := &r.Cells[k]
			ci := d.uvarint()
			if d.err == nil && ci >= uint64(len(t.Cols)) {
				d.fail("column index out of range")
			}
			c.Col = int(ci)
			c.Val = d.value()
			c.H = d.uvarint()
			c.Site = site()
			if n := d.count(3); n > 0 {
				c.Counter = make([]CounterEntry, n)
			}
			for j := range c.Counter {
				c.Counter[j] = CounterEntry{Site: site(), Pos: d.varint(), Neg: d.varint()}
			}
		}
		if d.err != nil {
			break
		}
	}
	if d.err == nil && len(d.buf) != 0 {
		d.fail("trailing bytes")
	}
	if d.err != nil {
		return nil, d.err
	}
	return b, nil
}

// decoder reads from buf and remembers the first error; after an error
// every read returns a zero value.
type decoder struct {
	buf []byte
	err error
}

func (d *decoder) fail(msg string) {
	if d.err == nil {
		d.err = fmt.Errorf("%w: %s", ErrCorrupt, msg)
	}
}

func (d *decoder) byte() byte {
	if d.err != nil || len(d.buf) == 0 {
		d.fail("unexpected end")
		return 0
	}
	v := d.buf[0]
	d.buf = d.buf[1:]
	return v
}

func (d *decoder) uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.buf)
	if n <= 0 {
		d.fail("bad varint")
		return 0
	}
	d.buf = d.buf[n:]
	return v
}

func (d *decoder) varint() int64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Varint(d.buf)
	if n <= 0 {
		d.fail("bad varint")
		return 0
	}
	d.buf = d.buf[n:]
	return v
}

// count reads a number of elements that each take at least minSize bytes,
// which bounds what a corrupt length can make the decoder allocate.
func (d *decoder) count(minSize int) int {
	n := d.uvarint()
	if d.err == nil && n > uint64(len(d.buf)/minSize) {
		d.fail("count exceeds data")
	}
	if d.err != nil {
		return 0
	}
	return int(n)
}

func (d *decoder) bytes(n int) []byte {
	if d.err != nil || n > len(d.buf) {
		d.fail("unexpected end")
		return make([]byte, n)
	}
	v := d.buf[:n]
	d.buf = d.buf[n:]
	return v
}

func (d *decoder) text() string { return string(d.bytes(d.count(1))) }

func (d *decoder) strings() []string {
	n := d.count(1)
	if n == 0 {
		return nil
	}
	list := make([]string, n)
	for i := range list {
		list[i] = d.text()
	}
	return list
}

func (d *decoder) value() any {
	switch tag := d.byte(); tag {
	case tagNil:
		return nil
	case tagInt:
		return d.varint()
	case tagFloat:
		return math.Float64frombits(binary.LittleEndian.Uint64(d.bytes(8)))
	case tagText:
		return d.text()
	case tagBlob:
		// Copied so that the batch does not pin the input buffer.
		return append([]byte{}, d.bytes(d.count(1))...)
	default:
		d.fail("unknown value tag")
		return nil
	}
}

// EncodeKey returns a canonical encoding of primary key values: equal keys
// give equal bytes. It is used to look rows up by key in side tables.
func EncodeKey(pk []any) ([]byte, error) {
	var e encoder
	for _, v := range pk {
		if err := e.value(v); err != nil {
			return nil, err
		}
	}
	return e.buf, nil
}
