package quic

import (
	"testing"
	"time"

	"github.com/olicesx/quic-go/internal/flowcontrol"
	"github.com/olicesx/quic-go/internal/mocks"
	"github.com/olicesx/quic-go/internal/protocol"
	"github.com/olicesx/quic-go/internal/wire"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

// newCapabilityCallbackTestMap returns a streams map whose capability callback
// is the given function.
func newCapabilityCallbackTestMap(callback func(n int64)) *outgoingStreamsMap[*mockGenericStream] {
	return newOutgoingStreamsMap[*mockGenericStream](
		protocol.StreamTypeBidi,
		func(num protocol.StreamNum) *mockGenericStream { return &mockGenericStream{num: num} },
		func(wire.Frame) {},
		callback,
	)
}

// The capability callback is documented to run while the streams map lock is
// held. TryLock is used to observe that fact: Go mutexes are not reentrant, so
// a failing TryLock proves that the lock is held (by this goroutine).
func TestCapabilityCallbackRunsWithTheStreamsMapLockHeld(t *testing.T) {
	var m *outgoingStreamsMap[*mockGenericStream]
	lockStates := []bool{}
	callback := func(int64) {
		if m.mutex.TryLock() {
			m.mutex.Unlock()
			lockStates = append(lockStates, false)
			return
		}
		lockStates = append(lockStates, true)
	}
	m = newCapabilityCallbackTestMap(callback)

	// processing a MAX_STREAMS frame (run loop)
	m.SetMaxStream(3)
	require.Len(t, lockStates, 1)
	require.True(t, lockStates[0], "callback must run with the streams map lock held")

	// opening a stream (application goroutine)
	_, err := m.OpenStream()
	require.NoError(t, err)
	require.Len(t, lockStates, 2)
	require.True(t, lockStates[1], "callback must run with the streams map lock held")
}

func TestCapabilityCallbackReportsRemainingBidirectionalStreams(t *testing.T) {
	var capabilities []int64
	m := newCapabilityCallbackTestMap(func(n int64) { capabilities = append(capabilities, n) })
	m.SetMaxStream(0)
	m.SetMaxStream(2)
	for range 2 {
		_, err := m.OpenStream()
		require.NoError(t, err)
	}
	_, err := m.OpenStream()
	require.ErrorIs(t, err, &StreamLimitReachedError{})
	m.SetMaxStream(3)
	require.Equal(t, []int64{0, 2, 1, 0, 1}, capabilities)
}

func TestCapabilityCallbackIgnoresUnidirectionalLimits(t *testing.T) {
	var capabilities []int64
	m := newStreamsMap(t.Context(), nil, func(wire.Frame) {}, nil, 0, 0,
		protocol.PerspectiveClient, func(n int64) { capabilities = append(capabilities, n) })
	m.HandleMaxStreamsFrame(&wire.MaxStreamsFrame{Type: protocol.StreamTypeBidi, MaxStreamNum: 64})
	m.HandleMaxStreamsFrame(&wire.MaxStreamsFrame{Type: protocol.StreamTypeUni, MaxStreamNum: 16})
	require.Equal(t, []int64{64}, capabilities)
}

// A 0-RTT rejection rebuilds the stream tables. The report that follows must
// describe the new table, not carry the 0-RTT usage over.
func TestCapabilityCallbackRebuildsAfter0RTTRejection(t *testing.T) {
	var capabilities []int64
	mockCtrl := gomock.NewController(t)
	m := newStreamsMap(t.Context(), NewMockStreamSender(mockCtrl), func(wire.Frame) {},
		func(protocol.StreamID) flowcontrol.StreamFlowController {
			return mocks.NewMockStreamFlowController(mockCtrl)
		},
		0, 0, protocol.PerspectiveClient, func(n int64) { capabilities = append(capabilities, n) })
	params := &wire.TransportParameters{MaxBidiStreamNum: 100, MaxUniStreamNum: 100}
	m.UpdateLimits(params)
	for range 30 {
		_, err := m.OpenStream()
		require.NoError(t, err)
	}

	m.ResetFor0RTT()
	m.UseResetMaps()
	m.UpdateLimits(params)

	require.Len(t, capabilities, 32)
	require.Equal(t, []int64{100, 70, 100}, []int64{capabilities[0], capabilities[30], capabilities[31]})
}

// The counterpart of the contract test: calling back into the connection from
// the callback deadlocks, because the callback holds the streams map lock.
// The documented misuse must not silently work, so this test pins it down.
func TestCapabilityCallbackMustNotCallBackIntoTheConnection(t *testing.T) {
	var m *outgoingStreamsMap[*mockGenericStream]
	returned := make(chan struct{})
	inCallback := false
	callback := func(int64) {
		if inCallback { // only the first invocation is interesting
			return
		}
		inCallback = true
		go func() {
			defer close(returned)
			// OpenStream needs the lock that the callback is holding.
			_, _ = m.OpenStream()
		}()
		select {
		case <-returned:
			t.Error("OpenStream returned from within the capability callback: the streams map lock is not held")
		case <-time.After(scaleDuration(20 * time.Millisecond)):
			// expected: the connection API is blocked
		}
	}
	m = newCapabilityCallbackTestMap(callback)

	m.SetMaxStream(1)
}
