package veritystream

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// SupportSLASweepReport summarizes one SLA evaluation pass.
type SupportSLASweepReport struct {
	Scanned   int `json:"scanned"`
	Breached  int `json:"breached"`
	Escalated int `json:"escalated"`
	Errors    int `json:"errors"`
}

// SupportSLAWorkerConfig configures the SLA evaluation worker.
type SupportSLAWorkerConfig struct {
	Service   *SupportService
	Store     SupportTicketStore
	Clock     SupportClock
	Interval  time.Duration
	BatchSize int
	// OnError receives sweep errors. When nil, Run returns the first sweep error.
	OnError func(error)
}

// SupportSLAWorker evaluates response and resolution deadlines and escalates overdue tickets.
type SupportSLAWorker struct {
	service   *SupportService
	store     SupportTicketStore
	clock     SupportClock
	interval  time.Duration
	batchSize int
	onError   func(error)
}

// NewSupportSLAWorker creates an SLA worker. Store is optional when Service is supplied.
func NewSupportSLAWorker(cfg SupportSLAWorkerConfig) (*SupportSLAWorker, error) {
	service := cfg.Service
	if service == nil {
		var err error
		service, err = NewSupportService(cfg.Store, nil, nil)
		if err != nil {
			return nil, err
		}
	}
	store := cfg.Store
	if store == nil {
		store = service.Store()
	}
	if store == nil {
		return nil, errors.New("veritystream: SLA worker requires a SupportTicketStore")
	}
	clock := supportClockOrDefault(cfg.Clock)
	batchSize := cfg.BatchSize
	if batchSize <= 0 || batchSize > MaxSupportTicketPageSize {
		batchSize = MaxSupportTicketPageSize
	}
	interval := cfg.Interval
	if interval <= 0 {
		interval = time.Minute
	}
	return &SupportSLAWorker{
		service:   service,
		store:     store,
		clock:     clock,
		interval:  interval,
		batchSize: batchSize,
		onError:   cfg.OnError,
	}, nil
}

// Run sweeps immediately and then at each interval until the context is canceled.
func (w *SupportSLAWorker) Run(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return nil
		}
		if _, err := w.Sweep(ctx); err != nil {
			if w.onError == nil {
				return err
			}
			w.onError(err)
		}
		timer := time.NewTimer(w.interval)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return nil
		case <-timer.C:
		}
	}
}

// Sweep evaluates every active ticket once and returns the resulting counters.
func (w *SupportSLAWorker) Sweep(ctx context.Context) (SupportSLASweepReport, error) {
	if err := ctx.Err(); err != nil {
		return SupportSLASweepReport{}, err
	}
	now := w.clock.Now().UTC()
	ids, err := w.activeTicketIDs(ctx)
	if err != nil {
		return SupportSLASweepReport{}, err
	}
	report := SupportSLASweepReport{Scanned: len(ids)}
	errs := make([]error, 0)
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		ticket, err := w.store.GetTicket(ctx, id)
		if err != nil {
			report.Errors++
			errs = append(errs, fmt.Errorf("SLA ticket %s: %w", id, err))
			continue
		}
		level, reason := supportSLABreach(ticket, now)
		if level == 0 || ticket.EscalationLevel >= level {
			continue
		}
		updated, err := w.service.EscalateForSLA(ctx, id, level, reason)
		if err != nil {
			if errors.Is(err, ErrSupportTicketConflict) {
				continue
			}
			report.Errors++
			errs = append(errs, fmt.Errorf("escalate ticket %s: %w", id, err))
			continue
		}
		if level == 1 {
			report.Breached++
		} else {
			report.Escalated++
		}
		if updated.EscalationLevel != level {
			report.Errors++
			errs = append(errs, fmt.Errorf("escalate ticket %s: level = %d, want %d", id, updated.EscalationLevel, level))
		}
	}
	return report, errors.Join(errs...)
}

func (w *SupportSLAWorker) activeTicketIDs(ctx context.Context) ([]string, error) {
	seen := make(map[string]struct{})
	for _, status := range []SupportTicketStatus{
		SupportTicketStatusOpen,
		SupportTicketStatusPending,
		SupportTicketStatusResolved,
	} {
		for offset := 0; ; offset += w.batchSize {
			page, err := w.store.ListTickets(ctx, SupportTicketQuery{Status: status, Limit: w.batchSize, Offset: offset})
			if err != nil {
				return nil, fmt.Errorf("list %s tickets: %w", status, err)
			}
			for _, ticket := range page {
				seen[ticket.ID] = struct{}{}
			}
			if len(page) < w.batchSize {
				break
			}
		}
	}
	ids := make([]string, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids, nil
}

func supportSLABreach(ticket SupportTicket, now time.Time) (int, string) {
	if ticket.Status == SupportTicketStatusClosed {
		return 0, ""
	}
	level := 0
	reason := ""
	if !ticket.FirstResponseDueAt.IsZero() && ticket.FirstRespondedAt.IsZero() && now.After(ticket.FirstResponseDueAt) {
		level = 1
		reason = "first_response_due"
	}
	if ticket.Status != SupportTicketStatusResolved && !ticket.ResolutionDueAt.IsZero() && now.After(ticket.ResolutionDueAt) {
		level = 2
		reason = "resolution_due"
	}
	return level, strings.TrimSpace(reason)
}
