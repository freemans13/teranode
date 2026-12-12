package aerospike

import "encoding/binary"

// slotLaneBytes is one position as the slot bin holds it: eight little-endian bytes.
func slotLaneBytes(position uint64) []byte {
	b := make([]byte, slotLanePositionSize)
	binary.LittleEndian.PutUint64(b, position)

	return b
}
