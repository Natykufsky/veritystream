package veritystream

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// SupportNotification is the transport-neutral form of one outbox delivery attempt.
type SupportNotification struct {
	ID         string            `json:"id"`
	DeliveryID string            `json:"delivery_id"`
	TicketID   string            `json:"ticket_id,omitempty"`
	TenantID   string            `json:"tenant_id,omitempty"`
	Channel    string            `json:"channel"`
	Recipient  string            `json:"recipient"`
	Template   string            `json:"template"`
	Payload    map[string]string `json:"payload,omitempty"`
	Metadata   map[string]string `json:"metadata,omitempty"`
	Attempt    int               `json:"attempt"`
}

// SupportNotifier delivers a notification through a host-configured channel adapter.
type SupportNotifier interface {
	Notify(ctx context.Context, notification SupportNotification) error
}

// SupportNotifierFunc adapts a function to SupportNotifier.
type SupportNotifierFunc func(context.Context, SupportNotification) error

// Notify calls f.
func (f SupportNotifierFunc) Notify(ctx context.Context, notification SupportNotification) error {
	return f(ctx, notification)
}

// SupportNotificationReport summarizes one outbox delivery pass.
type SupportNotificationReport struct {
	Leased  int `json:"leased"`
	Sent    int `json:"sent"`
	Retried int `json:"retried"`
	Failed  int `json:"failed"`
	Errors  int `json:"errors"`
}

// SupportNotifierWorkerConfig configures the durable outbox delivery worker.
type SupportNotifierWorkerConfig struct {
	Store       SupportOutboxStore
	Notifier    SupportNotifier
	Clock       SupportClock
	Owner       string
	LeaseTTL    time.Duration
	Interval    time.Duration
	BatchSize   int
	MaxAttempts int
	RetryBase   time.Duration
	Metrics     *SupportMetrics
	// OnError receives delivery-pass errors. When nil, Run returns the first error.
	OnError func(error)
}

// SupportNotifierWorker leases outbox messages and delivers them through a SupportNotifier.
type SupportNotifierWorker struct {
	store       SupportOutboxStore
	notifier    SupportNotifier
	clock       SupportClock
	owner       string
	leaseTTL    time.Duration
	interval    time.Duration
	batchSize   int
	maxAttempts int
	retryBase   time.Duration
	metrics     *SupportMetrics
	onError     func(error)
}

// NewSupportNotifierWorker creates an outbox delivery worker.
func NewSupportNotifierWorker(cfg SupportNotifierWorkerConfig) (*SupportNotifierWorker, error) {
	if cfg.Store == nil {
		return nil, errors.New("veritystream: notifier worker requires a SupportOutboxStore")
	}
	if cfg.Notifier == nil {
		return nil, errors.New("veritystream: notifier worker requires a SupportNotifier")
	}
	owner := strings.TrimSpace(cfg.Owner)
	if owner == "" {
		owner = "veritystream-notifier"
	}
	if err := validateID(owner); err != nil {
		return nil, fmt.Errorf("veritystream: invalid notifier owner: %w", err)
	}
	leaseTTL := cfg.LeaseTTL
	if leaseTTL <= 0 {
		leaseTTL = time.Minute
	}
	interval := cfg.Interval
	if interval <= 0 {
		interval = 5 * time.Second
	}
	batchSize := cfg.BatchSize
	if batchSize <= 0 || batchSize > MaxSupportTicketPageSize {
		batchSize = 50
	}
	maxAttempts := cfg.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 5
	}
	if maxAttempts > 10 {
		return nil, errors.New("veritystream: notifier max attempts must be between 1 and 10")
	}
	retryBase := cfg.RetryBase
	if retryBase <= 0 {
		retryBase = time.Second
	}
	return &SupportNotifierWorker{
		store:       cfg.Store,
		notifier:    cfg.Notifier,
		clock:       supportClockOrDefault(cfg.Clock),
		owner:       owner,
		leaseTTL:    leaseTTL,
		interval:    interval,
		batchSize:   batchSize,
		maxAttempts: maxAttempts,
		retryBase:   retryBase,
		metrics:     cfg.Metrics,
		onError:     cfg.OnError,
	}, nil
}

// Run delivers pending messages immediately and then at each interval until canceled.
func (w *SupportNotifierWorker) Run(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return nil
		}
		if _, err := w.DeliverPending(ctx); err != nil {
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

// DeliverPending leases and processes one bounded batch of outbox messages.
func (w *SupportNotifierWorker) DeliverPending(ctx context.Context) (SupportNotificationReport, error) {
	if err := ctx.Err(); err != nil {
		return SupportNotificationReport{}, err
	}
	messages, err := w.store.LeaseSupportOutbox(ctx, w.owner, w.clock.Now().Add(w.leaseTTL).UTC(), w.batchSize)
	if err != nil {
		return SupportNotificationReport{}, err
	}
	report := SupportNotificationReport{Leased: len(messages)}
	errs := make([]error, 0)
	for _, message := range messages {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		attempt := message.Attempts + 1
		notification := SupportNotification{
			ID:         message.ID,
			DeliveryID: supportStableKey("delivery", message.ID, fmt.Sprint(attempt)),
			TicketID:   message.TicketID,
			TenantID:   message.TenantID,
			Channel:    message.Channel,
			Recipient:  message.Recipient,
			Template:   message.Template,
			Payload:    cloneSupportStringMap(message.Payload),
			Attempt:    attempt,
		}
		if err := w.notifier.Notify(ctx, notification); err != nil {
			reason := truncateSupportError(err.Error(), 2048)
			if attempt < w.maxAttempts {
				delay := supportRetryDelay(w.retryBase, attempt)
				if err := w.store.RequeueSupportOutbox(ctx, message.ID, w.owner, delay, reason); err != nil {
					report.Errors++
					errs = append(errs, fmt.Errorf("requeue notification %s: %w", message.ID, err))
					continue
				}
				report.Retried++
				continue
			}
			if err := w.store.MarkSupportOutboxFailed(ctx, message.ID, w.owner, reason); err != nil {
				report.Errors++
				errs = append(errs, fmt.Errorf("fail notification %s: %w", message.ID, err))
				continue
			}
			report.Failed++
			w.metrics.recordNotificationFailed()
			continue
		}
		if err := w.store.MarkSupportOutboxSent(ctx, message.ID, w.owner); err != nil {
			report.Errors++
			errs = append(errs, fmt.Errorf("complete notification %s: %w", message.ID, err))
			continue
		}
		report.Sent++
		w.metrics.recordNotificationSent()
	}
	return report, errors.Join(errs...)
}

func supportRetryDelay(base time.Duration, attempt int) time.Duration {
	delay := base
	for i := 1; i < attempt; i++ {
		if delay > time.Hour/2 {
			return time.Hour
		}
		delay *= 2
	}
	if delay > time.Hour {
		return time.Hour
	}
	return delay
}

func cloneSupportStringMap(values map[string]string) map[string]string {
	if values == nil {
		return nil
	}
	cloned := make(map[string]string, len(values))
	for key, value := range values {
		cloned[key] = value
	}
	return cloned
}

func truncateSupportError(value string, max int) string {
	value = strings.TrimSpace(value)
	if len(value) <= max {
		return value
	}
	return value[:max]
}
