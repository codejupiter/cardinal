package engineclient

import (
	"encoding/binary"
	"math"
)

func le32(b []byte, v uint32) []byte {
	var tmp [4]byte
	binary.LittleEndian.PutUint32(tmp[:], v)
	return append(b, tmp[:]...)
}

func le64(b []byte, v uint64) []byte {
	var tmp [8]byte
	binary.LittleEndian.PutUint64(tmp[:], v)
	return append(b, tmp[:]...)
}

func fbits(f float64) uint64 { return math.Float64bits(f) }
func dbits(u uint64) float64 { return math.Float64frombits(u) }
