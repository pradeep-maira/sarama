package sarama

// int32ArenaChunk is the number of int32s an arena allocates at a time. Sized so
// that a chunk (2KiB) serves the replica/ISR/offline-replica arrays of many
// partitions at once, while staying small enough that a single retained slice
// cannot pin an unreasonable amount of memory.
const int32ArenaChunk = 512

// int32Arena carves []int32 slices out of larger chunks. Decoding a full
// metadata response allocates three small int32 arrays per partition (replicas,
// ISR, offline replicas); on a cluster with hundreds of topics that is tens of
// thousands of tiny allocations, all with identical lifetimes. Serving them from
// an arena collapses that to one allocation per chunk.
//
// Slices handed out have their capacity clamped to their length, so a caller
// that appends to one gets a fresh backing array rather than scribbling over the
// next slice in the chunk.
//
// An arena is not safe for concurrent use; each decode should use its own.
type int32Arena struct {
	buf []int32
}

// alloc returns a slice of n int32s. A nil arena, or a request too large to be
// worth pooling, falls back to a dedicated allocation.
func (a *int32Arena) alloc(n int) []int32 {
	if n <= 0 {
		return []int32{}
	}
	if a == nil || n > int32ArenaChunk {
		return make([]int32, n)
	}
	if len(a.buf) < n {
		a.buf = make([]int32, int32ArenaChunk)
	}
	out := a.buf[:n:n]
	a.buf = a.buf[n:]
	return out
}

// getInt32Array decodes a non-nullable int32 array, backing it with the arena.
// It is equivalent to pd.getInt32Array(), including its error behaviour on a
// null array, but does not allocate per call.
func (a *int32Arena) getInt32Array(pd packetDecoder) ([]int32, error) {
	n, err := pd.getInt32ArrayLen()
	if err != nil {
		return nil, err
	}
	dst := a.alloc(n)
	pd.readInt32s(dst)
	return dst, nil
}
