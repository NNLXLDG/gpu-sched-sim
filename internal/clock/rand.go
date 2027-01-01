package clock

import (
	"crypto/rand"
	"encoding/binary"
)

func randomFloat64() float64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("clock: crypto/rand failed: " + err.Error())
	}
	// Use the top 53 bits for a uniform float in [0, 1).
	return float64(binary.BigEndian.Uint64(b[:])>>11) / float64(uint64(1)<<53)
}
