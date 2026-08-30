package sarama

import (
	"math/rand"
	"testing"
)

func newArrayTestDecoder(buf []byte, flexible bool) packetDecoder {
	rd := &realDecoder{raw: buf}
	if flexible {
		return &realFlexibleDecoder{rd}
	}
	return rd
}

func encodeInt32Arrays(t *testing.T, arrays [][]int32, flexible bool) []byte {
	t.Helper()
	re := &realEncoder{raw: make([]byte, 8192)}
	var pe packetEncoder = re
	if flexible {
		pe = &realFlexibleEncoder{re}
	}
	for _, a := range arrays {
		if err := pe.putInt32Array(a); err != nil {
			t.Fatal(err)
		}
	}
	return re.raw[:re.off]
}

// The arena-backed array decode must be indistinguishable from getInt32Array:
// same values, same error, same bytes consumed -- on well-formed input and on
// every truncation and corruption of it.
func TestInt32ArenaMatchesGetInt32Array(t *testing.T) {
	rng := rand.New(rand.NewSource(1))

	for _, flexible := range []bool{false, true} {
		arrays := make([][]int32, 40)
		for i := range arrays {
			a := make([]int32, rng.Intn(6))
			for j := range a {
				a[j] = rng.Int31()
			}
			arrays[i] = a
		}
		full := encodeInt32Arrays(t, arrays, flexible)

		check := func(t *testing.T, buf []byte) {
			t.Helper()
			plain := newArrayTestDecoder(buf, flexible)
			arenaDec := newArrayTestDecoder(buf, flexible)
			arena := &int32Arena{}

			for range arrays {
				want, wantErr := plain.getInt32Array()
				got, gotErr := arena.getInt32Array(arenaDec)

				if (wantErr == nil) != (gotErr == nil) ||
					(wantErr != nil && wantErr.Error() != gotErr.Error()) {
					t.Fatalf("flexible=%v: err %v != %v", flexible, gotErr, wantErr)
				}
				if plain.remaining() != arenaDec.remaining() {
					t.Fatalf("flexible=%v: %d bytes left after arena decode, %d after plain",
						flexible, arenaDec.remaining(), plain.remaining())
				}
				if wantErr != nil {
					return
				}
				if len(got) != len(want) {
					t.Fatalf("flexible=%v: len %d != %d", flexible, len(got), len(want))
				}
				for i := range want {
					if got[i] != want[i] {
						t.Fatalf("flexible=%v: elem %d: %d != %d", flexible, i, got[i], want[i])
					}
				}
				// cap must equal len, so a caller that appends to one slice gets
				// a fresh array instead of scribbling over the next one
				if cap(got) != len(got) {
					t.Fatalf("flexible=%v: cap %d != len %d", flexible, cap(got), len(got))
				}
			}
		}

		t.Run("whole", func(t *testing.T) { check(t, full) })

		t.Run("truncated", func(t *testing.T) {
			for n := 0; n <= len(full); n++ {
				check(t, full[:n])
			}
		})

		t.Run("corrupted", func(t *testing.T) {
			for range 2000 {
				buf := make([]byte, len(full))
				copy(buf, full)
				for range 1 + rng.Intn(4) {
					buf[rng.Intn(len(buf))] = byte(rng.Intn(256))
				}
				check(t, buf)
			}
		})
	}
}

// A nil arena must behave like a real one: PartitionMetadata.decode takes that
// path when it is called outside a metadata response.
func TestInt32ArenaNilReceiver(t *testing.T) {
	buf := encodeInt32Arrays(t, [][]int32{{1, 2, 3}}, false)

	var nilArena *int32Arena
	got, err := nilArena.getInt32Array(newArrayTestDecoder(buf, false))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0] != 1 || got[2] != 3 {
		t.Fatalf("unexpected %v", got)
	}
}

// Slices carved out of one chunk must not alias each other, including under
// append.
func TestInt32ArenaSlicesAreDisjoint(t *testing.T) {
	arena := &int32Arena{}
	a := arena.alloc(3)
	b := arena.alloc(3)
	for i := range a {
		a[i] = 1
	}
	for i := range b {
		b[i] = 2
	}
	for i := range a {
		if a[i] != 1 {
			t.Fatalf("allocating b clobbered a: %v", a)
		}
	}

	a = append(a, 99)
	for i := range b {
		if b[i] != 2 {
			t.Fatalf("appending to a clobbered b: %v", b)
		}
	}
}

// Requests too large to pool fall back to a dedicated allocation, and must not
// disturb the current chunk.
func TestInt32ArenaOversizedAlloc(t *testing.T) {
	arena := &int32Arena{}

	small := arena.alloc(4)
	big := arena.alloc(int32ArenaChunk + 1)
	if len(big) != int32ArenaChunk+1 || cap(big) != int32ArenaChunk+1 {
		t.Fatalf("oversized alloc: len=%d cap=%d", len(big), cap(big))
	}
	if len(small) != 4 {
		t.Fatalf("small alloc: len=%d", len(small))
	}
	if got := arena.alloc(2); len(got) != 2 {
		t.Fatalf("post-oversize alloc: len=%d", len(got))
	}
	if got := arena.alloc(0); len(got) != 0 {
		t.Fatalf("zero alloc: len=%d", len(got))
	}
}
