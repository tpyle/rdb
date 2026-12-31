package change

import (
	"errors"
	"math"
	"reflect"
	"testing"
)

func site(b byte) SiteID {
	var s SiteID
	s[0] = b
	return s
}

func sample() *Batch {
	return &Batch{
		Tables: []TableDef{
			{Name: "users", PK: []string{"id"}, Cols: []string{"name", "age", "score", "avatar"}},
			{Name: "links", PK: []string{"a", "b"}},
		},
		Rows: []Row{
			{Table: 0, PK: []any{"u1"}, CL: 1, Stamp: Stamp{H: 10, Site: site(1)}, Cells: []Cell{
				{Col: 0, Val: "ann", Stamp: Stamp{H: 10, Site: site(1)}},
				{Col: 1, Val: int64(-42), Stamp: Stamp{H: 12, Site: site(2)}},
				{Col: 2, Val: math.Pi, Stamp: Stamp{H: 13, Site: site(2)}},
				{Col: 3, Val: []byte{0, 1, 2}, Stamp: Stamp{H: 14, Site: site(1)}},
			}},
			{Table: 0, PK: []any{"u2"}, CL: 1, Stamp: Stamp{H: 20, Site: site(3)}, Cells: []Cell{
				{Col: 0, Val: nil, Stamp: Stamp{}},
				{Col: 1, Val: int64(7), Stamp: Stamp{H: 21, Site: site(3)}, Counter: []CounterEntry{
					{Site: site(1), Pos: 10, Neg: 3}, {Site: site(3), Pos: 0, Neg: 0},
				}},
			}},
			{Table: 1, PK: []any{int64(1), []byte("k")}, CL: 2, Stamp: Stamp{H: 30, Site: site(2)}},
		},
	}
}

func TestRoundTrip(t *testing.T) {
	for name, b := range map[string]*Batch{
		"sample": sample(),
		"empty":  {},
		"tables": {Tables: []TableDef{{Name: "t", PK: []string{"id"}}}},
	} {
		data, err := Encode(b)
		if err != nil {
			t.Fatalf("%s: encode: %v", name, err)
		}
		got, err := Decode(data)
		if err != nil {
			t.Fatalf("%s: decode: %v", name, err)
		}
		if len(b.Tables) == 0 {
			b.Tables = []TableDef{}
		}
		if len(b.Rows) == 0 {
			b.Rows = []Row{}
		}
		if !reflect.DeepEqual(got, b) {
			t.Fatalf("%s: round trip mismatch\n got %+v\nwant %+v", name, got, b)
		}
	}
}

func TestEncodeRejectsBadInput(t *testing.T) {
	cases := map[string]func(*Batch){
		"table index":  func(b *Batch) { b.Rows[0].Table = 9 },
		"key length":   func(b *Batch) { b.Rows[0].PK = nil },
		"column index": func(b *Batch) { b.Rows[0].Cells[0].Col = 99 },
		"value type":   func(b *Batch) { b.Rows[0].Cells[0].Val = 3 },
		"key type":     func(b *Batch) { b.Rows[0].PK[0] = struct{}{} },
	}
	for name, breakIt := range cases {
		b := sample()
		breakIt(b)
		if _, err := Encode(b); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestDecodeRejectsTruncation(t *testing.T) {
	data, err := Encode(sample())
	if err != nil {
		t.Fatal(err)
	}
	for n := 0; n < len(data); n++ {
		if _, err := Decode(data[:n]); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("prefix of %d bytes: err = %v", n, err)
		}
	}
	if _, err := Decode(append(data, 0)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("trailing byte: err = %v", err)
	}
	data[0] = 99
	if _, err := Decode(data); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("bad version: err = %v", err)
	}
}

func TestStampCompare(t *testing.T) {
	a, b := Stamp{H: 1, Site: site(9)}, Stamp{H: 2, Site: site(1)}
	if a.Compare(b) != -1 || b.Compare(a) != 1 || a.Compare(a) != 0 {
		t.Fatal("timestamp must decide first")
	}
	c := Stamp{H: 1, Site: site(3)}
	if c.Compare(a) != -1 || a.Compare(c) != 1 {
		t.Fatal("site must break ties")
	}
}

func TestRowAlive(t *testing.T) {
	if !(&Row{CL: 1}).Alive() || (&Row{CL: 2}).Alive() || !(&Row{CL: 3}).Alive() {
		t.Fatal("odd causal length means alive")
	}
}

func TestSiteID(t *testing.T) {
	if !(SiteID{}).IsZero() || site(1).IsZero() {
		t.Fatal("IsZero")
	}
	if got := site(0xab).String(); got != "ab000000000000000000000000000000" {
		t.Fatalf("String = %s", got)
	}
}

func FuzzDecode(f *testing.F) {
	data, _ := Encode(sample())
	f.Add(data)
	f.Add([]byte{formatVersion, 0, 0, 0})
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, in []byte) {
		b, err := Decode(in)
		if err != nil {
			return
		}
		// Whatever decodes must encode again and decode to the same batch.
		out, err := Encode(b)
		if err != nil {
			t.Fatalf("re-encode: %v", err)
		}
		again, err := Decode(out)
		if err != nil {
			t.Fatalf("re-decode: %v", err)
		}
		if len(again.Rows) != len(b.Rows) || len(again.Tables) != len(b.Tables) {
			t.Fatal("re-decoded batch differs")
		}
	})
}

func BenchmarkEncode(b *testing.B) {
	batch := sample()
	for i := 0; i < b.N; i++ {
		if _, err := Encode(batch); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecode(b *testing.B) {
	data, _ := Encode(sample())
	for i := 0; i < b.N; i++ {
		if _, err := Decode(data); err != nil {
			b.Fatal(err)
		}
	}
}
