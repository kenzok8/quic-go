package ringbuffer

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPushPeekPop(t *testing.T) {
	r := RingBuffer[int]{}
	require.Equal(t, 0, len(r.ring))
	require.Panics(t, func() { r.PopFront() })
	r.PushBack(1)
	r.PushBack(2)
	r.PushBack(3)
	require.Equal(t, 1, r.PeekFront())
	require.Equal(t, 1, r.PeekFront())
	require.Equal(t, 1, r.PopFront())
	require.Equal(t, 2, r.PeekFront())
	require.Equal(t, 2, r.PopFront())
	r.PushBack(4)
	r.PushBack(5)
	require.Equal(t, 3, r.Len())
	r.PushBack(6)
	require.Equal(t, 4, r.Len())
	require.Equal(t, 3, r.PopFront())
	require.Equal(t, 4, r.PopFront())
	require.Equal(t, 5, r.PopFront())
	require.Equal(t, 6, r.PopFront())
}

func TestPanicOnEmptyBuffer(t *testing.T) {
	r := RingBuffer[string]{}
	require.True(t, r.Empty())
	require.Zero(t, r.Len())
	require.Panics(t, func() { r.PeekFront() })
	require.Panics(t, func() { r.PopFront() })
}

func TestClear(t *testing.T) {
	r := RingBuffer[int]{}
	r.Init(2)
	r.PushBack(1)
	r.PushBack(2)
	require.True(t, r.full)
	r.Clear()
	require.False(t, r.full)
	require.Equal(t, 0, r.Len())
}

func TestCapFollowsInitAndGrowth(t *testing.T) {
	var r RingBuffer[int]
	if r.Cap() != 0 {
		t.Fatalf("Cap() = %d before Init, want 0", r.Cap())
	}
	if !r.Empty() || r.Len() != 0 {
		t.Fatal("an uninitialized ring buffer must read as empty")
	}
	r.Clear() // must be a no-op on an uninitialized ring buffer
	r.Init(4)
	if r.Cap() != 4 {
		t.Fatalf("Cap() = %d after Init(4), want 4", r.Cap())
	}
	for i := 0; i < 5; i++ {
		r.PushBack(i)
	}
	if r.Cap() != 8 {
		t.Fatalf("Cap() = %d after growing past 4, want 8", r.Cap())
	}
}
