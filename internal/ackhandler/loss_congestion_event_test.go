package ackhandler

import (
	"slices"
	"testing"
	"time"

	congestionExt "github.com/olicesx/quic-go/congestion"
	"github.com/olicesx/quic-go/internal/protocol"
	"github.com/olicesx/quic-go/internal/utils"
	"github.com/olicesx/quic-go/internal/wire"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

type recordedCongestionEvent struct {
	priorInFlight congestionExt.ByteCount
	time          time.Time
	acked         []congestionExt.AckedPacketInfo
	lost          []congestionExt.LostPacketInfo
}

type lossRecordingCongestionControl struct {
	snapshotCongestionControl
	losses []congestionExt.LostPacketInfo
	events []recordedCongestionEvent
	onLoss func(congestionExt.PacketNumber, congestionExt.ByteCount)
}

func (c *lossRecordingCongestionControl) OnCongestionEvent(pn congestionExt.PacketNumber, lost, priorInFlight congestionExt.ByteCount) {
	c.losses = append(c.losses, congestionExt.LostPacketInfo{PacketNumber: pn, BytesLost: lost})
	if c.onLoss != nil {
		c.onLoss(pn, priorInFlight)
	}
}

func (c *lossRecordingCongestionControl) OnCongestionEventEx(priorInFlight congestionExt.ByteCount, now time.Time, acked []congestionExt.AckedPacketInfo, lost []congestionExt.LostPacketInfo) {
	c.events = append(c.events, recordedCongestionEvent{priorInFlight, now, slices.Clone(acked), slices.Clone(lost)})
}

func newLossCongestionEventHandler(now time.Time) (*sentPacketHandler, *lossRecordingCongestionControl) {
	h := newSentPacketHandler(0, 1200, &utils.RTTStats{}, true, false, protocol.PerspectiveServer, nil, utils.DefaultLogger)
	h.appDataPackets.pns = newSequentialPacketNumberGenerator(0)
	h.DropPackets(protocol.EncryptionInitial, now)
	h.DropPackets(protocol.EncryptionHandshake, now)
	cc := &lossRecordingCongestionControl{}
	h.SetCongestionControl(cc)
	return h, cc
}

// A controller rebuilds its in-flight count as priorInFlight minus the bytes
// reported in the event. Probe losses are deducted from priorInFlight instead
// of being reported, so that count must still track the handler's.
func TestSentPacketHandlerProbeLossKeepsReportedInFlightConsistent(t *testing.T) {
	for _, viaTimer := range []bool{false, true} {
		name := "ack"
		if viaTimer {
			name = "timer"
		}
		t.Run(name, func(t *testing.T) {
			t0 := time.Unix(1000, 0)
			h, cc := newLossCongestionEventHandler(t0)
			send := func(size protocol.ByteCount, probe bool) protocol.PacketNumber {
				pn := h.PopPacketNumber(protocol.Encryption1RTT)
				h.SentPacket(t0, pn, protocol.InvalidPacketNumber, nil, []Frame{{Frame: &wire.PingFrame{}}},
					protocol.Encryption1RTT, protocol.ECNNon, size, probe)
				return pn
			}
			// The probe is lost with the first two packets, whichever path declares it.
			send(1450, true)
			p1, p2 := send(1200, false), send(1200, false)
			p3 := send(1200, false)
			acked := []protocol.PacketNumber{p1, p2, p3}
			if viaTimer {
				acked = []protocol.PacketNumber{p3}
			}
			_, err := h.ReceivedAck(&wire.AckFrame{AckRanges: ackRanges(acked...)}, protocol.Encryption1RTT, t0.Add(10*time.Millisecond))
			require.NoError(t, err)
			inFlightAfterAck := h.bytesInFlight
			if viaTimer {
				require.NoError(t, h.OnLossDetectionTimeout(h.GetLossDetectionTimeout()))
			}
			require.Zero(t, h.bytesInFlight)
			require.Len(t, cc.events, map[bool]int{false: 1, true: 2}[viaTimer])

			controllerInFlight := func(e recordedCongestionEvent) congestionExt.ByteCount {
				n := e.priorInFlight
				for _, a := range e.acked {
					n -= a.BytesAcked
				}
				for _, l := range e.lost {
					n -= l.BytesLost
					require.NotEqual(t, protocol.PacketNumber(0), l.PacketNumber, "probe reported as congestion loss")
				}
				return n
			}
			require.Equal(t, congestionExt.ByteCount(inFlightAfterAck), controllerInFlight(cc.events[0]))
			if viaTimer {
				require.Equal(t, congestionExt.ByteCount(h.bytesInFlight), controllerInFlight(cc.events[1]))
			}
		})
	}
}

func TestSentPacketHandlerPMTUProbeCongestionEvents(t *testing.T) {
	for _, viaTimer := range []bool{false, true} {
		name := "ack"
		if viaTimer {
			name = "timer"
		}
		t.Run(name, func(t *testing.T) {
			now := time.Unix(1000, 0)
			h, cc := newLossCongestionEventHandler(now)
			ecn := NewMockECNHandler(gomock.NewController(t))
			h.ecnTracker = ecn
			var packets packetTracker
			send := func(size protocol.ByteCount, mtuProbe bool) protocol.PacketNumber {
				pn := h.PopPacketNumber(protocol.Encryption1RTT)
				ecn.EXPECT().SentPacket(pn, protocol.ECT0)
				h.SentPacket(now, pn, protocol.InvalidPacketNumber, nil, []Frame{packets.NewPingFrame(pn)}, protocol.Encryption1RTT, protocol.ECT0, size, mtuProbe)
				return pn
			}
			probe := send(1450, true)
			var acked []protocol.PacketNumber
			var lost []congestionExt.LostPacketInfo
			if !viaTimer {
				pn := send(1200, false)
				lost = []congestionExt.LostPacketInfo{{PacketNumber: congestionExt.PacketNumber(pn), BytesLost: 1200}}
				ecn.EXPECT().LostPacket(pn)
				acked = append(acked, send(1000, false), send(1000, false))
			}
			acked = append(acked, send(1000, false))
			if viaTimer {
				// A PMTU probe alone doesn't keep the loss alarm armed.
				send(1100, false)
			}
			ecn.EXPECT().HandleNewlyAcked(gomock.Len(len(acked)), int64(len(acked)), int64(0), int64(0)).Return(false)
			ecn.EXPECT().LostPacket(probe)

			ackTime := now.Add(10 * time.Millisecond)
			priorInFlight := congestionExt.ByteCount(h.bytesInFlight)
			_, err := h.ReceivedAck(&wire.AckFrame{AckRanges: ackRanges(slices.Clone(acked)...), ECT0: uint64(len(acked))}, protocol.Encryption1RTT, ackTime)
			require.NoError(t, err)
			if viaTimer {
				require.Empty(t, packets.Lost)
				timeout := h.GetLossDetectionTimeout()
				require.NotZero(t, timeout)
				require.NoError(t, h.OnLossDetectionTimeout(timeout))
			}

			require.Equal(t, lost, cc.losses)
			require.Len(t, cc.events, 1)
			// In the ACK case the probe's bytes left in-flight in this event without
			// being reported in the vector; in the timer case they are still in flight.
			wantPrior := priorInFlight
			if !viaTimer {
				wantPrior -= 1450
			}
			require.Equal(t, wantPrior, cc.events[0].priorInFlight)
			require.Equal(t, ackTime, cc.events[0].time)
			require.Equal(t, lost, cc.events[0].lost)
			require.Len(t, cc.events[0].acked, len(acked))
			for i, pn := range acked {
				require.Equal(t, congestionExt.AckedPacketInfo{PacketNumber: congestionExt.PacketNumber(pn), BytesAcked: 1000}, cc.events[0].acked[i])
			}
			wantLost := []protocol.PacketNumber{probe}
			for _, p := range lost {
				wantLost = append(wantLost, protocol.PacketNumber(p.PacketNumber))
			}
			require.Equal(t, wantLost, packets.Lost)
			require.Equal(t, acked, packets.Acked)
			if viaTimer {
				require.Equal(t, protocol.ByteCount(1100), h.bytesInFlight)
				require.True(t, h.GetLossDetectionTimeout().After(ackTime))
			} else {
				require.Zero(t, h.bytesInFlight)
				require.Zero(t, h.GetLossDetectionTimeout())
			}
		})
	}
}

func TestSentPacketHandlerLossTimeoutCongestionEvent(t *testing.T) {
	now := time.Unix(1000, 0)
	h, cc := newLossCongestionEventHandler(now)
	var packets packetTracker
	send := func(size protocol.ByteCount) protocol.PacketNumber {
		pn := h.PopPacketNumber(protocol.Encryption1RTT)
		h.SentPacket(now, pn, protocol.InvalidPacketNumber, nil, []Frame{packets.NewPingFrame(pn)}, protocol.Encryption1RTT, protocol.ECNNon, size, false)
		return pn
	}
	ackLoss := send(1050)
	first, second, acked, outstanding := send(1200), send(1300), send(1000), send(1100)
	ack := func(at time.Time, pns ...protocol.PacketNumber) {
		_, err := h.ReceivedAck(&wire.AckFrame{AckRanges: ackRanges(pns...)}, protocol.Encryption1RTT, at)
		require.NoError(t, err)
	}
	ackTime := now.Add(10 * time.Millisecond)
	ack(ackTime, acked)
	// Only ackLoss is far enough behind acked to hit the packet threshold.
	wantAckLoss := []congestionExt.LostPacketInfo{{PacketNumber: congestionExt.PacketNumber(ackLoss), BytesLost: 1050}}
	require.Equal(t, wantAckLoss, cc.losses)
	require.Len(t, cc.events, 1)
	require.Equal(t, wantAckLoss, cc.events[0].lost)

	// The first legacy loss callback replaces the controller during this event.
	replacement := &lossRecordingCongestionControl{}
	cc.onLoss = func(pn congestionExt.PacketNumber, priorInFlight congestionExt.ByteCount) {
		require.Equal(t, congestionExt.ByteCount(3600), priorInFlight)
		if pn == congestionExt.PacketNumber(first) {
			h.SetCongestionControl(replacement)
		}
	}
	timeout := h.GetLossDetectionTimeout()
	require.Equal(t, now.Add(10*time.Millisecond*9/8), timeout)
	require.NoError(t, h.OnLossDetectionTimeout(timeout.Add(-time.Nanosecond)))
	require.Len(t, cc.events, 1)
	require.Equal(t, wantAckLoss, cc.losses)
	require.NoError(t, h.OnLossDetectionTimeout(timeout))
	wantLost := []congestionExt.LostPacketInfo{
		{PacketNumber: congestionExt.PacketNumber(first), BytesLost: 1200},
		{PacketNumber: congestionExt.PacketNumber(second), BytesLost: 1300},
	}
	require.Equal(t, append(wantAckLoss, wantLost...), cc.losses)
	require.Len(t, cc.events, 2)
	require.Equal(t, recordedCongestionEvent{priorInFlight: 3600, time: timeout, lost: wantLost}, cc.events[1])
	require.Equal(t, []protocol.PacketNumber{ackLoss, first, second}, packets.Lost)
	require.Equal(t, protocol.ByteCount(1100), h.bytesInFlight)

	// PTO and a late or duplicate ACK must not replay the loss event.
	pto := h.GetLossDetectionTimeout()
	require.True(t, pto.After(timeout))
	require.NoError(t, h.OnLossDetectionTimeout(pto))
	ack(pto, ackLoss, first, second, acked)
	require.Len(t, cc.events, 2)
	require.Empty(t, replacement.losses)
	require.Empty(t, replacement.events)

	ack(pto, outstanding)
	require.Len(t, replacement.events, 1)
	require.Equal(t, congestionExt.ByteCount(1100), replacement.events[0].priorInFlight)
	require.Equal(t, []congestionExt.AckedPacketInfo{{PacketNumber: congestionExt.PacketNumber(outstanding), BytesAcked: 1100}}, replacement.events[0].acked)
	require.Empty(t, replacement.events[0].lost)
	require.Equal(t, []protocol.PacketNumber{acked, outstanding}, packets.Acked)
	require.Zero(t, h.bytesInFlight)
}
