package veritystream

import (
	"sync/atomic"
	"time"
)

// SupportMetricsSnapshot is a point-in-time view of support counters.
type SupportMetricsSnapshot struct {
	TicketsCreated      int64         `json:"tickets_created"`
	TicketsUpdated      int64         `json:"tickets_updated"`
	TicketsClosed       int64         `json:"tickets_closed"`
	RepliesPublished    int64         `json:"replies_published"`
	SLABreaches         int64         `json:"sla_breaches"`
	Escalations         int64         `json:"escalations"`
	NotificationsSent   int64         `json:"notifications_sent"`
	NotificationsFailed int64         `json:"notifications_failed"`
	Searches            int64         `json:"searches"`
	SearchLatency       time.Duration `json:"search_latency_ns"`
}

// SupportMetrics collects opt-in counters for support operations. It is safe for concurrent use.
type SupportMetrics struct {
	ticketsCreated      atomic.Int64
	ticketsUpdated      atomic.Int64
	ticketsClosed       atomic.Int64
	repliesPublished    atomic.Int64
	slaBreaches         atomic.Int64
	escalations         atomic.Int64
	notificationsSent   atomic.Int64
	notificationsFailed atomic.Int64
	searches            atomic.Int64
	searchLatency       atomic.Int64
}

func (m *SupportMetrics) recordTicketCreated() {
	if m != nil {
		m.ticketsCreated.Add(1)
	}
}

func (m *SupportMetrics) recordTicketUpdated() {
	if m != nil {
		m.ticketsUpdated.Add(1)
	}
}

func (m *SupportMetrics) recordTicketClosed() {
	if m != nil {
		m.ticketsClosed.Add(1)
	}
}

func (m *SupportMetrics) recordReply() {
	if m != nil {
		m.repliesPublished.Add(1)
	}
}

func (m *SupportMetrics) recordSLABreach() {
	if m != nil {
		m.slaBreaches.Add(1)
	}
}

func (m *SupportMetrics) recordEscalation() {
	if m != nil {
		m.escalations.Add(1)
	}
}

func (m *SupportMetrics) recordNotificationSent() {
	if m != nil {
		m.notificationsSent.Add(1)
	}
}

func (m *SupportMetrics) recordNotificationFailed() {
	if m != nil {
		m.notificationsFailed.Add(1)
	}
}

// RecordSearch records one search and its latency.
func (m *SupportMetrics) RecordSearch(elapsed time.Duration) {
	if m == nil {
		return
	}
	m.searches.Add(1)
	if elapsed > 0 {
		m.searchLatency.Add(int64(elapsed))
	}
}

// Snapshot returns a consistent-enough view for observability exporters.
func (m *SupportMetrics) Snapshot() SupportMetricsSnapshot {
	if m == nil {
		return SupportMetricsSnapshot{}
	}
	return SupportMetricsSnapshot{
		TicketsCreated:      m.ticketsCreated.Load(),
		TicketsUpdated:      m.ticketsUpdated.Load(),
		TicketsClosed:       m.ticketsClosed.Load(),
		RepliesPublished:    m.repliesPublished.Load(),
		SLABreaches:         m.slaBreaches.Load(),
		Escalations:         m.escalations.Load(),
		NotificationsSent:   m.notificationsSent.Load(),
		NotificationsFailed: m.notificationsFailed.Load(),
		Searches:            m.searches.Load(),
		SearchLatency:       time.Duration(m.searchLatency.Load()),
	}
}
