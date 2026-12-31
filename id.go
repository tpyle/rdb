package rdb

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"sync"
	"time"
)

var idState struct {
	sync.Mutex
	ms  uint64
	seq uint16
}

// NewID returns a new UUID (version 7) in its usual text form, for use as
// a primary key. IDs made on different nodes do not clash, and IDs made
// on one node sort in the order they were made, which keeps inserts at
// the end of the table's index.
func NewID() string {
	var u [16]byte
	if _, err := rand.Read(u[:]); err != nil {
		panic("rdb: no random numbers: " + err.Error())
	}
	// The 12 bits after the timestamp count IDs made within the same
	// millisecond, starting from a random value, so that they sort in
	// order too.
	idState.Lock()
	ms := uint64(time.Now().UnixMilli())
	if ms <= idState.ms {
		ms = idState.ms
		idState.seq++
		if idState.seq > 0x0fff {
			ms++
			idState.seq = 0
		}
	} else {
		idState.seq = binary.BigEndian.Uint16(u[6:8]) & 0x07ff
	}
	idState.ms = ms
	seq := idState.seq
	idState.Unlock()

	binary.BigEndian.PutUint64(u[0:8], ms<<16)
	u[6] = 0x70 | byte(seq>>8)
	u[7] = byte(seq)
	u[8] = u[8]&0x3f | 0x80

	var out [36]byte
	hex.Encode(out[0:8], u[0:4])
	out[8] = '-'
	hex.Encode(out[9:13], u[4:6])
	out[13] = '-'
	hex.Encode(out[14:18], u[6:8])
	out[18] = '-'
	hex.Encode(out[19:23], u[8:10])
	out[23] = '-'
	hex.Encode(out[24:36], u[10:16])
	return string(out[:])
}
