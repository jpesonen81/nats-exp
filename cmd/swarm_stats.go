package cmd

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// swarmStats holds live telemetry counters for a swarm run. All
// counters are atomic; lastEvent is a mutex-guarded latest-event
// message (the dashboard that renders it arrives in a later phase).
type swarmStats struct {
	ActivePubs atomic.Int32
	ActiveSubs atomic.Int32

	StreamsProvisioned atomic.Uint64
	StreamErrors       atomic.Uint64

	JSPubOK    atomic.Uint64
	JSPubErr   atomic.Uint64
	CorePubOK  atomic.Uint64
	CorePubErr atomic.Uint64
	RogueCore  atomic.Uint64

	SubAck    atomic.Uint64
	SubNak    atomic.Uint64
	SubAckErr atomic.Uint64

	ChaosPurges atomic.Uint64
	ChaosNukes  atomic.Uint64
	ChaosErr    atomic.Uint64

	mu        sync.Mutex
	lastEvent string
}

func (s *swarmStats) logEvent(msg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastEvent = fmt.Sprintf("[%s] %s", time.Now().Format("15:04:05"), msg)
}

func (s *swarmStats) LastEvent() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastEvent
}

// swarmStatsSnapshot is a plain-value copy of the counters for
// final reporting (and tests).
type swarmStatsSnapshot struct {
	ActivePubs         int32
	ActiveSubs         int32
	StreamsProvisioned uint64
	StreamErrors       uint64
	JSPubOK            uint64
	JSPubErr           uint64
	CorePubOK          uint64
	CorePubErr         uint64
	RogueCore          uint64
	SubAck             uint64
	SubNak             uint64
	SubAckErr          uint64
	ChaosPurges        uint64
	ChaosNukes         uint64
	ChaosErr           uint64
	LastEvent          string
}

func (s *swarmStats) snapshot() swarmStatsSnapshot {
	return swarmStatsSnapshot{
		ActivePubs:         s.ActivePubs.Load(),
		ActiveSubs:         s.ActiveSubs.Load(),
		StreamsProvisioned: s.StreamsProvisioned.Load(),
		StreamErrors:       s.StreamErrors.Load(),
		JSPubOK:            s.JSPubOK.Load(),
		JSPubErr:           s.JSPubErr.Load(),
		CorePubOK:          s.CorePubOK.Load(),
		CorePubErr:         s.CorePubErr.Load(),
		RogueCore:          s.RogueCore.Load(),
		SubAck:             s.SubAck.Load(),
		SubNak:             s.SubNak.Load(),
		SubAckErr:          s.SubAckErr.Load(),
		ChaosPurges:        s.ChaosPurges.Load(),
		ChaosNukes:         s.ChaosNukes.Load(),
		ChaosErr:           s.ChaosErr.Load(),
		LastEvent:          s.LastEvent(),
	}
}
