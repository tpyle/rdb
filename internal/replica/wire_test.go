package replica

import (
	"bytes"
	"errors"
	"reflect"
	"testing"

	"github.com/tpyle/rdb/internal/change"
	"github.com/tpyle/rdb/internal/store"
)

func TestFrames(t *testing.T) {
	var buf bytes.Buffer
	if err := writeFrame(&buf, frameAck, []byte("payload")); err != nil {
		t.Fatal(err)
	}
	if err := writeFrame(&buf, framePing, nil); err != nil {
		t.Fatal(err)
	}
	typ, p, err := readFrame(&buf)
	if err != nil || typ != frameAck || string(p) != "payload" {
		t.Fatalf("got %d %q %v", typ, p, err)
	}
	typ, p, err = readFrame(&buf)
	if err != nil || typ != framePing || len(p) != 0 {
		t.Fatalf("got %d %q %v", typ, p, err)
	}
	if _, _, err := readFrame(&buf); err == nil {
		t.Fatal("read from an empty stream")
	}
	if _, _, err := readFrame(bytes.NewReader([]byte{1, 0xff, 0xff, 0xff, 0xff})); !errors.Is(err, errCorrupt) {
		t.Fatalf("oversized frame: %v", err)
	}
	if _, _, err := readFrame(bytes.NewReader([]byte{1, 0, 0, 0, 9, 1})); err == nil {
		t.Fatal("truncated frame accepted")
	}
}

func TestMessagesRoundTrip(t *testing.T) {
	s1, s2 := change.SiteID{1}, change.SiteID{2}
	marks := map[change.SiteID]uint64{s1: 5, s2: 1 << 60}

	h := hello{Site: s1, Schema: 3, Hash: "abc"}
	if got, err := decodeHello(h.encode()); err != nil || got != h {
		t.Fatalf("hello: %+v %v", got, err)
	}
	sub := subscribe{Since: 9, Base: 4, Marks: marks}
	if got, err := decodeSubscribe(sub.encode()); err != nil || !reflect.DeepEqual(got, sub) {
		t.Fatalf("subscribe: %+v %v", got, err)
	}
	b := batchMsg{Upto: 7, Mark: 8, Floor: 4, Head: true, Data: []byte{1, 2, 3},
		Peers: []store.PeerState{{Site: s2, Cursor: 6, Base: 6, Mark: 2}}}
	if got, err := decodeBatch(b.encode()); err != nil || !reflect.DeepEqual(got, b) {
		t.Fatalf("batch: %+v %v", got, err)
	}
	a := ack{Base: 11, Marks: marks, Token: 3}
	if got, err := decodeAck(a.encode()); err != nil || !reflect.DeepEqual(got, a) {
		t.Fatalf("ack: %+v %v", got, err)
	}
	if got, err := decodePing(encodePing(42)); err != nil || got != 42 {
		t.Fatalf("ping: %d %v", got, err)
	}
	if code, text, err := decodeError(encodeError(codeSchema, "why")); err != nil || code != codeSchema || text != "why" {
		t.Fatalf("error: %d %q %v", code, text, err)
	}
}

func TestDecodersRejectTruncatedAndPaddedInput(t *testing.T) {
	marks := map[change.SiteID]uint64{{1}: 5}
	msgs := map[string][]byte{
		"hello":     hello{Site: change.SiteID{1}, Schema: 3, Hash: "abc"}.encode(),
		"subscribe": subscribe{Since: 9, Base: 4, Marks: marks}.encode(),
		"batch":     batchMsg{Upto: 7, Peers: []store.PeerState{{Site: change.SiteID{2}}}, Data: []byte{1}}.encode(),
		"ack":       ack{Base: 11, Marks: marks, Token: 3}.encode(),
		"ping":      encodePing(300),
		"error":     encodeError(codeReset, "text"),
	}
	decode := func(name string, p []byte) error {
		var err error
		switch name {
		case "hello":
			_, err = decodeHello(p)
		case "subscribe":
			_, err = decodeSubscribe(p)
		case "batch":
			_, err = decodeBatch(p)
		case "ack":
			_, err = decodeAck(p)
		case "ping":
			_, err = decodePing(p)
		case "error":
			_, _, err = decodeError(p)
		}
		return err
	}
	for name, p := range msgs {
		for n := 0; n < len(p); n++ {
			if decode(name, p[:n]) == nil {
				t.Errorf("%s: prefix of %d bytes accepted", name, n)
			}
		}
		if decode(name, append(append([]byte{}, p...), 0)) == nil {
			t.Errorf("%s: trailing byte accepted", name)
		}
	}
	if _, err := decodeHello([]byte{99}); err == nil {
		t.Error("unknown protocol version accepted")
	}
}

func TestRemoteError(t *testing.T) {
	if err := remoteError(encodeError(codeSchema, "x")); !errors.Is(err, ErrNewerSchema) {
		t.Errorf("schema: %v", err)
	}
	if err := remoteError(encodeError(codeStale, "")); !errors.Is(err, ErrStale) {
		t.Errorf("stale: %v", err)
	}
	if err := remoteError(encodeError(codeReset, "")); !errors.Is(err, errReset) {
		t.Errorf("reset: %v", err)
	}
	if err := remoteError(encodeError(codeOther, "boom")); err == nil || !bytes.Contains([]byte(err.Error()), []byte("boom")) {
		t.Errorf("other: %v", err)
	}
	if err := remoteError([]byte{0xff}); err == nil {
		t.Error("corrupt error frame accepted")
	}
}

func TestMergeUpdates(t *testing.T) {
	s1, s2, s3 := change.SiteID{1}, change.SiteID{2}, change.SiteID{3}
	first := store.PeerUpdate{Site: s1, Upto: 5, Base: 5, Mark: 9, Inherit: []store.PeerState{{Site: s2, Base: 4, Cursor: 4, Mark: 1}, {Site: s3, Base: 1}}}
	got := mergeUpdates(nil, first)
	if !reflect.DeepEqual(*got, first) {
		t.Fatalf("first: %+v", got)
	}
	got = mergeUpdates(got, store.PeerUpdate{Site: s1, Upto: 8, Mark: 2, Inherit: []store.PeerState{{Site: s2, Base: 3, Cursor: 3, Mark: 7}}})
	want := store.PeerUpdate{Site: s1, Upto: 8, Base: 5, Mark: 9, Inherit: []store.PeerState{{Site: s2, Base: 4, Cursor: 4, Mark: 7}, {Site: s3, Base: 1}}}
	if !reflect.DeepEqual(*got, want) {
		t.Fatalf("merged: %+v\nwant %+v", *got, want)
	}
}

func FuzzDecoders(f *testing.F) {
	f.Add(hello{Site: change.SiteID{1}, Schema: 3, Hash: "abc"}.encode())
	f.Add(batchMsg{Upto: 7, Peers: []store.PeerState{{Site: change.SiteID{2}}}, Data: []byte{1}}.encode())
	f.Add(ack{Base: 11, Marks: map[change.SiteID]uint64{{1}: 5}}.encode())
	f.Fuzz(func(t *testing.T, p []byte) {
		_, _ = decodeHello(p)
		_, _ = decodeSubscribe(p)
		_, _ = decodeBatch(p)
		_, _ = decodeAck(p)
		_, _ = decodePing(p)
		_, _, _ = decodeError(p)
	})
}
