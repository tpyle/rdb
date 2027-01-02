package replica

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/tpyle/rdb/internal/change"
	"github.com/tpyle/rdb/internal/store"
)

// protocolVersion is sent in every hello. Nodes with different versions
// refuse to talk rather than misread each other.
const protocolVersion = 1

// maxFrame bounds the size of a frame a node accepts.
const maxFrame = 256 << 20

// Frame types.
const (
	frameHello = iota + 1
	frameSubscribe
	frameBatch
	frameAck
	framePing
	frameError
)

// Error codes of an error frame.
const (
	codeOther = iota
	// codeReset: the reader's position is ahead of the sender, which
	// lost data; the reader must start from zero.
	codeReset
	// codeSchema: the sender's schema is newer than the reader's, or the
	// two differ.
	codeSchema
	// codeStale: the sender has dropped the reader from the cluster.
	codeStale
)

var errCorrupt = errors.New("replica: corrupt frame")

// writeFrame writes one frame: a type byte, the payload length and the
// payload.
func writeFrame(w io.Writer, typ byte, payload []byte) error {
	head := make([]byte, 5, 5+len(payload))
	head[0] = typ
	binary.BigEndian.PutUint32(head[1:], uint32(len(payload)))
	_, err := w.Write(append(head, payload...))
	return err
}

// readFrame reads one frame.
func readFrame(r io.Reader) (typ byte, payload []byte, err error) {
	var head [5]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return 0, nil, err
	}
	n := binary.BigEndian.Uint32(head[1:])
	if n > maxFrame {
		return 0, nil, fmt.Errorf("%w: frame of %d bytes", errCorrupt, n)
	}
	payload = make([]byte, n)
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, err
	}
	return head[0], payload, nil
}

// patient reads from a connection and gives every read its own deadline.
// A frame of any size gets through as long as data keeps arriving; only
// silence for the whole timeout ends the read.
type patient struct {
	conn    net.Conn
	timeout time.Duration
}

func (p patient) Read(b []byte) (int, error) {
	_ = p.conn.SetReadDeadline(time.Now().Add(p.timeout))
	return p.conn.Read(b)
}

// enc builds a payload.
type enc struct{ b []byte }

func (e *enc) u(v uint64)           { e.b = binary.AppendUvarint(e.b, v) }
func (e *enc) site(s change.SiteID) { e.b = append(e.b, s[:]...) }
func (e *enc) bytes(p []byte)       { e.u(uint64(len(p))); e.b = append(e.b, p...) }
func (e *enc) marks(m map[change.SiteID]uint64) {
	e.u(uint64(len(m)))
	for s, h := range m {
		e.site(s)
		e.u(h)
	}
}

// dec reads a payload and remembers the first error.
type dec struct {
	b   []byte
	err error
}

func (d *dec) u() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.err = errCorrupt
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *dec) site() (s change.SiteID) {
	if d.err != nil || len(d.b) < len(s) {
		d.err = errCorrupt
		return s
	}
	copy(s[:], d.b)
	d.b = d.b[len(s):]
	return s
}

func (d *dec) bytes() []byte {
	n := d.u()
	if d.err != nil || n > uint64(len(d.b)) {
		d.err = errCorrupt
		return nil
	}
	p := d.b[:n]
	d.b = d.b[n:]
	return p
}

func (d *dec) marks() map[change.SiteID]uint64 {
	n := d.u()
	if d.err != nil || n > uint64(len(d.b)/17) {
		d.err = errCorrupt
		return nil
	}
	m := make(map[change.SiteID]uint64, n)
	for i := uint64(0); i < n; i++ {
		s := d.site()
		m[s] = d.u()
	}
	return m
}

// done returns the first error, or one if bytes are left over.
func (d *dec) done() error {
	if d.err == nil && len(d.b) != 0 {
		d.err = errCorrupt
	}
	return d.err
}

// hello opens a connection in both directions.
type hello struct {
	Site   change.SiteID
	Schema int
	Hash   string
}

func (h hello) encode() []byte {
	var e enc
	e.u(protocolVersion)
	e.site(h.Site)
	e.u(uint64(h.Schema))
	e.bytes([]byte(h.Hash))
	return e.b
}

func decodeHello(p []byte) (h hello, err error) {
	d := dec{b: p}
	if v := d.u(); d.err == nil && v != protocolVersion {
		return h, fmt.Errorf("replica: peer speaks protocol version %d, this node %d", v, protocolVersion)
	}
	h.Site = d.site()
	h.Schema = int(d.u())
	h.Hash = string(d.bytes())
	return h, d.done()
}

// subscribe asks for the changes after a position.
type subscribe struct {
	Since, Base uint64
	Marks       map[change.SiteID]uint64
}

func (s subscribe) encode() []byte {
	var e enc
	e.u(s.Since)
	e.u(s.Base)
	e.marks(s.Marks)
	return e.b
}

func decodeSubscribe(p []byte) (s subscribe, err error) {
	d := dec{b: p}
	s.Since, s.Base = d.u(), d.u()
	s.Marks = d.marks()
	return s, d.done()
}

// batchMsg carries a store.Extract.
type batchMsg struct {
	Upto, Mark uint64
	Floor      uint64
	Head       bool
	Peers      []store.PeerState
	Data       []byte
}

func (b batchMsg) encode() []byte {
	var e enc
	e.u(b.Upto)
	e.u(b.Mark)
	e.u(b.Floor)
	if b.Head {
		e.u(1)
	} else {
		e.u(0)
	}
	e.u(uint64(len(b.Peers)))
	for _, p := range b.Peers {
		e.site(p.Site)
		e.u(p.Base)
		e.u(p.Mark)
	}
	e.bytes(b.Data)
	return e.b
}

func decodeBatch(p []byte) (b batchMsg, err error) {
	d := dec{b: p}
	b.Upto, b.Mark, b.Floor = d.u(), d.u(), d.u()
	b.Head = d.u() == 1
	n := d.u()
	if d.err == nil && n > uint64(len(d.b)/18) {
		d.err = errCorrupt
	}
	for i := uint64(0); i < n && d.err == nil; i++ {
		ps := store.PeerState{Site: d.site()}
		ps.Base, ps.Mark = d.u(), d.u()
		ps.Cursor = ps.Base
		b.Peers = append(b.Peers, ps)
	}
	b.Data = d.bytes()
	return b, d.done()
}

// ack tells the sender how far the reader has come.
type ack struct {
	// Base is the sender's sequence number up to which the reader holds
	// everything.
	Base  uint64
	Marks map[change.SiteID]uint64
	// Token asks for a ping with the same token once the reader has been
	// sent everything the sender had when the ack arrived.
	Token uint64
}

func (a ack) encode() []byte {
	var e enc
	e.u(a.Base)
	e.marks(a.Marks)
	e.u(a.Token)
	return e.b
}

func decodeAck(p []byte) (a ack, err error) {
	d := dec{b: p}
	a.Base = d.u()
	a.Marks = d.marks()
	a.Token = d.u()
	return a, d.done()
}

func encodePing(token uint64) []byte {
	var e enc
	e.u(token)
	return e.b
}

func decodePing(p []byte) (uint64, error) {
	d := dec{b: p}
	token := d.u()
	return token, d.done()
}

func encodeError(code int, text string) []byte {
	var e enc
	e.u(uint64(code))
	e.bytes([]byte(text))
	return e.b
}

func decodeError(p []byte) (code int, text string, err error) {
	d := dec{b: p}
	code = int(d.u())
	text = string(d.bytes())
	return code, text, d.done()
}
