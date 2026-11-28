package veritystream

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

var (
	// ErrSupportSLAPolicyNotFound is returned when no SLA policy exists for a tenant/priority pair.
	ErrSupportSLAPolicyNotFound = errors.New("veritystream: support SLA policy not found")
	// ErrInvalidSupportSLAPolicy is returned for invalid SLA policy values.
	ErrInvalidSupportSLAPolicy = errors.New("veritystream: invalid support SLA policy")
	// ErrInvalidSupportOutboxMessage is returned for invalid outbox message values.
	ErrInvalidSupportOutboxMessage = errors.New("veritystream: invalid support outbox message")
	// ErrSupportOutboxConflict is returned when an outbox idempotency key is reused.
	ErrSupportOutboxConflict = errors.New("veritystream: support outbox idempotency key already exists")
	// ErrSupportOutboxNotLeased is returned when a worker does not hold an outbox lease.
	ErrSupportOutboxNotLeased = errors.New("veritystream: support outbox message is not leased by this worker")
)

// SupportClock supplies time to ticket SLA logic and workers.
type SupportClock interface {
	Now() time.Time
}

// SupportSystemClock is the production SupportClock backed by the system clock.
type SupportSystemClock struct{}

// Now returns the current UTC time.
func (SupportSystemClock) Now() time.Time { return time.Now().UTC() }

func supportClockOrDefault(clock SupportClock) SupportClock {
	if clock == nil {
		return SupportSystemClock{}
	}
	return clock
}

// SupportSLAPolicy defines response and resolution targets for a tenant/priority pair.
type SupportSLAPolicy struct {
	TenantID            string                `json:"tenant_id,omitempty"`
	Priority            SupportTicketPriority `json:"priority"`
	FirstResponseDue    time.Duration         `json:"first_response_due"`
	ResolutionDue       time.Duration         `json:"resolution_due"`
	EscalationTargetIDs []string              `json:"escalation_target_ids,omitempty"`
	UpdatedAt           time.Time             `json:"updated_at"`
}

// SupportSLAPolicyStore persists support SLA policies.
type SupportSLAPolicyStore interface {
	UpsertSupportSLAPolicy(ctx context.Context, policy SupportSLAPolicy) (SupportSLAPolicy, error)
	GetSupportSLAPolicy(ctx context.Context, tenantID string, priority SupportTicketPriority) (SupportSLAPolicy, error)
	ListSupportSLAPolicies(ctx context.Context, tenantID string) ([]SupportSLAPolicy, error)
}

// MemorySupportSLAPolicyStore is a thread-safe in-memory SupportSLAPolicyStore.
type MemorySupportSLAPolicyStore struct {
	mu       sync.RWMutex
	policies map[string]SupportSLAPolicy
	clock    SupportClock
}

// NewMemorySupportSLAPolicyStore creates an empty in-memory SLA policy store.
func NewMemorySupportSLAPolicyStore(clock ...SupportClock) *MemorySupportSLAPolicyStore {
	return &MemorySupportSLAPolicyStore{
		policies: make(map[string]SupportSLAPolicy),
		clock:    supportClockOrDefault(firstSupportClock(clock)),
	}
}

func firstSupportClock(clocks []SupportClock) SupportClock {
	if len(clocks) == 0 {
		return nil
	}
	return clocks[0]
}

func supportSLAPolicyKey(tenantID string, priority SupportTicketPriority) string {
	return strings.TrimSpace(tenantID) + "|" + string(priority)
}

func validateSupportSLAPolicy(policy SupportSLAPolicy, now time.Time) (SupportSLAPolicy, error) {
	policy.TenantID = strings.TrimSpace(policy.TenantID)
	if policy.TenantID != "" {
		if err := validateID(policy.TenantID); err != nil {
			return SupportSLAPolicy{}, fmt.Errorf("%w: tenant_id: %v", ErrInvalidSupportSLAPolicy, err)
		}
	}
	if policy.Priority == "" {
		policy.Priority = SupportTicketPriorityNormal
	}
	if !policy.Priority.valid() {
		return SupportSLAPolicy{}, fmt.Errorf("%w: priority %q", ErrInvalidSupportSLAPolicy, policy.Priority)
	}
	if policy.FirstResponseDue <= 0 || policy.ResolutionDue <= 0 {
		return SupportSLAPolicy{}, fmt.Errorf("%w: response and resolution durations must be positive", ErrInvalidSupportSLAPolicy)
	}
	if policy.ResolutionDue < policy.FirstResponseDue {
		return SupportSLAPolicy{}, fmt.Errorf("%w: resolution_due must be >= first_response_due", ErrInvalidSupportSLAPolicy)
	}
	targets := make([]string, 0, len(policy.EscalationTargetIDs))
	for _, target := range policy.EscalationTargetIDs {
		target = strings.TrimSpace(target)
		if err := validateID(target); err != nil {
			return SupportSLAPolicy{}, fmt.Errorf("%w: escalation target %q: %v", ErrInvalidSupportSLAPolicy, target, err)
		}
		targets = append(targets, target)
	}
	policy.EscalationTargetIDs = targets
	if now.IsZero() {
		now = time.Now().UTC()
	}
	policy.UpdatedAt = now.UTC()
	return policy, nil
}

// UpsertSupportSLAPolicy creates or replaces a policy for its tenant/priority pair.
func (s *MemorySupportSLAPolicyStore) UpsertSupportSLAPolicy(ctx context.Context, policy SupportSLAPolicy) (SupportSLAPolicy, error) {
	if err := ctx.Err(); err != nil {
		return SupportSLAPolicy{}, err
	}
	stored, err := validateSupportSLAPolicy(policy, s.clock.Now())
	if err != nil {
		return SupportSLAPolicy{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.policies[supportSLAPolicyKey(stored.TenantID, stored.Priority)] = stored
	return cloneSupportSLAPolicy(stored), nil
}

// GetSupportSLAPolicy returns the policy for a tenant/priority pair.
func (s *MemorySupportSLAPolicyStore) GetSupportSLAPolicy(ctx context.Context, tenantID string, priority SupportTicketPriority) (SupportSLAPolicy, error) {
	if err := ctx.Err(); err != nil {
		return SupportSLAPolicy{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	policy, ok := s.policies[supportSLAPolicyKey(tenantID, priority)]
	if !ok {
		return SupportSLAPolicy{}, ErrSupportSLAPolicyNotFound
	}
	return cloneSupportSLAPolicy(policy), nil
}

// ListSupportSLAPolicies returns all policies for a tenant, ordered by priority.
func (s *MemorySupportSLAPolicyStore) ListSupportSLAPolicies(ctx context.Context, tenantID string) ([]SupportSLAPolicy, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	tenantID = strings.TrimSpace(tenantID)
	s.mu.RLock()
	policies := make([]SupportSLAPolicy, 0, len(s.policies))
	for key, policy := range s.policies {
		policyTenant := strings.SplitN(key, "|", 2)[0]
		if tenantID == "" || policyTenant == tenantID {
			policies = append(policies, cloneSupportSLAPolicy(policy))
		}
	}
	s.mu.RUnlock()
	sort.Slice(policies, func(i, j int) bool {
		if policies[i].TenantID == policies[j].TenantID {
			return policies[i].Priority < policies[j].Priority
		}
		return policies[i].TenantID < policies[j].TenantID
	})
	return policies, nil
}

func cloneSupportSLAPolicy(policy SupportSLAPolicy) SupportSLAPolicy {
	if policy.EscalationTargetIDs != nil {
		policy.EscalationTargetIDs = append([]string(nil), policy.EscalationTargetIDs...)
	}
	return policy
}

// SupportOutboxStatus is the delivery state of a support notification.
type SupportOutboxStatus string

const (
	// SupportOutboxStatusPending means delivery has not completed.
	SupportOutboxStatusPending SupportOutboxStatus = "pending"
	// SupportOutboxStatusSent means a transport accepted the message.
	SupportOutboxStatusSent SupportOutboxStatus = "sent"
	// SupportOutboxStatusFailed means delivery exhausted its retry budget.
	SupportOutboxStatusFailed SupportOutboxStatus = "failed"
)

// SupportOutboxMessage is a durable notification delivery request.
type SupportOutboxMessage struct {
	ID             string              `json:"id"`
	TicketID       string              `json:"ticket_id,omitempty"`
	TenantID       string              `json:"tenant_id,omitempty"`
	Channel        string              `json:"channel"`
	Recipient      string              `json:"recipient"`
	Template       string              `json:"template"`
	IdempotencyKey string              `json:"idempotency_key"`
	Payload        map[string]string   `json:"payload,omitempty"`
	Status         SupportOutboxStatus `json:"status"`
	Attempts       int                 `json:"attempts"`
	LastError      string              `json:"last_error,omitempty"`
	LeaseOwner     string              `json:"lease_owner,omitempty"`
	LeaseUntil     time.Time           `json:"lease_until,omitempty"`
	DeliveryLog    []string            `json:"delivery_log,omitempty"`
	CreatedAt      time.Time           `json:"created_at"`
	UpdatedAt      time.Time           `json:"updated_at"`
}

// SupportOutboxStore persists notification delivery requests and their state.
type SupportOutboxStore interface {
	EnqueueSupportOutbox(ctx context.Context, message SupportOutboxMessage) (SupportOutboxMessage, error)
	ListSupportOutbox(ctx context.Context, tenantID string, limit int) ([]SupportOutboxMessage, error)
	ListPendingSupportOutbox(ctx context.Context, limit int) ([]SupportOutboxMessage, error)
	LeaseSupportOutbox(ctx context.Context, owner string, leaseUntil time.Time, limit int) ([]SupportOutboxMessage, error)
	RequeueSupportOutbox(ctx context.Context, id, owner string, delay time.Duration, reason string) error
	MarkSupportOutboxSent(ctx context.Context, id, owner string) error
	MarkSupportOutboxFailed(ctx context.Context, id, owner, reason string) error
}

// MemorySupportOutboxStore is a thread-safe in-memory SupportOutboxStore.
type MemorySupportOutboxStore struct {
	mu       sync.RWMutex
	messages map[string]SupportOutboxMessage
	clock    SupportClock
}

// NewMemorySupportOutboxStore creates an empty in-memory outbox.
func NewMemorySupportOutboxStore(clock ...SupportClock) *MemorySupportOutboxStore {
	return &MemorySupportOutboxStore{
		messages: make(map[string]SupportOutboxMessage),
		clock:    supportClockOrDefault(firstSupportClock(clock)),
	}
}

var supportedSupportOutboxChannels = map[string]struct{}{
	"email": {}, "sms": {}, "webhook": {}, "whatsapp": {}, "inapp": {},
}

func validateSupportOutboxMessage(message SupportOutboxMessage, now time.Time) (SupportOutboxMessage, error) {
	message.TicketID = strings.TrimSpace(message.TicketID)
	message.TenantID = strings.TrimSpace(message.TenantID)
	message.Channel = strings.ToLower(strings.TrimSpace(message.Channel))
	message.Recipient = strings.TrimSpace(message.Recipient)
	message.Template = strings.TrimSpace(message.Template)
	message.IdempotencyKey = strings.TrimSpace(message.IdempotencyKey)
	message.LastError = strings.TrimSpace(message.LastError)
	message.LeaseOwner = strings.TrimSpace(message.LeaseOwner)
	if message.IdempotencyKey == "" {
		message.IdempotencyKey = uuid.NewString()
	}
	for _, id := range []string{message.TicketID, message.TenantID, message.IdempotencyKey} {
		if id == "" {
			continue
		}
		if err := validateID(id); err != nil {
			return SupportOutboxMessage{}, fmt.Errorf("%w: %v", ErrInvalidSupportOutboxMessage, err)
		}
	}
	if message.ID == "" {
		message.ID = uuid.NewString()
	}
	if err := validateID(message.ID); err != nil {
		return SupportOutboxMessage{}, fmt.Errorf("%w: id: %v", ErrInvalidSupportOutboxMessage, err)
	}
	if _, ok := supportedSupportOutboxChannels[message.Channel]; !ok {
		return SupportOutboxMessage{}, fmt.Errorf("%w: channel %q", ErrInvalidSupportOutboxMessage, message.Channel)
	}
	if message.Recipient == "" || len(message.Recipient) > 320 || hasControlRunes(message.Recipient) {
		return SupportOutboxMessage{}, fmt.Errorf("%w: invalid recipient", ErrInvalidSupportOutboxMessage)
	}
	if message.Template == "" || len(message.Template) > 128 || hasControlRunes(message.Template) {
		return SupportOutboxMessage{}, fmt.Errorf("%w: invalid template", ErrInvalidSupportOutboxMessage)
	}
	if err := validateSupportOutboxPayload(message.Payload); err != nil {
		return SupportOutboxMessage{}, err
	}
	if message.Status == "" {
		message.Status = SupportOutboxStatusPending
	}
	if message.Status != SupportOutboxStatusPending && message.Status != SupportOutboxStatusSent && message.Status != SupportOutboxStatusFailed {
		return SupportOutboxMessage{}, fmt.Errorf("%w: status %q", ErrInvalidSupportOutboxMessage, message.Status)
	}
	if message.Attempts < 0 {
		return SupportOutboxMessage{}, fmt.Errorf("%w: attempts must be >= 0", ErrInvalidSupportOutboxMessage)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if message.CreatedAt.IsZero() {
		message.CreatedAt = now.UTC()
	}
	message.UpdatedAt = now.UTC()
	return cloneSupportOutboxMessage(message), nil
}

// EnqueueSupportOutbox stores a notification delivery request.
func (s *MemorySupportOutboxStore) EnqueueSupportOutbox(ctx context.Context, message SupportOutboxMessage) (SupportOutboxMessage, error) {
	if err := ctx.Err(); err != nil {
		return SupportOutboxMessage{}, err
	}
	stored, err := validateSupportOutboxMessage(message, s.clock.Now())
	if err != nil {
		return SupportOutboxMessage{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.messages[stored.ID]; exists {
		return SupportOutboxMessage{}, fmt.Errorf("veritystream: support outbox message %s already exists", stored.ID)
	}
	for _, existing := range s.messages {
		if existing.IdempotencyKey == stored.IdempotencyKey {
			return SupportOutboxMessage{}, fmt.Errorf("%w: %s", ErrSupportOutboxConflict, stored.IdempotencyKey)
		}
	}
	s.messages[stored.ID] = stored
	return cloneSupportOutboxMessage(stored), nil
}

// ListSupportOutbox returns messages for a tenant, newest first.
func (s *MemorySupportOutboxStore) ListSupportOutbox(ctx context.Context, tenantID string, limit int) ([]SupportOutboxMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.list(ctx, strings.TrimSpace(tenantID), limit, false)
}

// ListPendingSupportOutbox returns pending messages ready for delivery.
func (s *MemorySupportOutboxStore) ListPendingSupportOutbox(ctx context.Context, limit int) ([]SupportOutboxMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.list(ctx, "", limit, true)
}

func (s *MemorySupportOutboxStore) list(_ context.Context, tenantID string, limit int, pendingOnly bool) ([]SupportOutboxMessage, error) {
	if limit < 0 || limit > MaxSupportTicketPageSize {
		return nil, fmt.Errorf("%w: limit must be between 0 and %d", ErrInvalidSupportTicketQuery, MaxSupportTicketPageSize)
	}
	s.mu.RLock()
	messages := make([]SupportOutboxMessage, 0, len(s.messages))
	for _, message := range s.messages {
		if tenantID != "" && message.TenantID != tenantID {
			continue
		}
		if pendingOnly {
			if message.Status != SupportOutboxStatusPending {
				continue
			}
			if !message.LeaseUntil.IsZero() && message.LeaseUntil.After(s.clock.Now()) {
				continue
			}
		}
		messages = append(messages, cloneSupportOutboxMessage(message))
	}
	s.mu.RUnlock()
	sort.Slice(messages, func(i, j int) bool {
		if messages[i].CreatedAt.Equal(messages[j].CreatedAt) {
			return messages[i].ID > messages[j].ID
		}
		return messages[i].CreatedAt.After(messages[j].CreatedAt)
	})
	if limit > 0 && len(messages) > limit {
		messages = messages[:limit]
	}
	return messages, nil
}

// LeaseSupportOutbox claims pending messages for a worker until leaseUntil.
func (s *MemorySupportOutboxStore) LeaseSupportOutbox(ctx context.Context, owner string, leaseUntil time.Time, limit int) ([]SupportOutboxMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	owner = strings.TrimSpace(owner)
	if owner == "" {
		return nil, fmt.Errorf("%w: owner is required", ErrInvalidSupportOutboxMessage)
	}
	if leaseUntil.IsZero() || !leaseUntil.After(s.clock.Now()) {
		return nil, fmt.Errorf("%w: leaseUntil must be in the future", ErrInvalidSupportOutboxMessage)
	}
	if limit <= 0 || limit > MaxSupportTicketPageSize {
		return nil, fmt.Errorf("%w: limit must be between 1 and %d", ErrInvalidSupportTicketQuery, MaxSupportTicketPageSize)
	}
	now := s.clock.Now().UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make([]string, 0, len(s.messages))
	for id, message := range s.messages {
		if message.Status == SupportOutboxStatusPending &&
			(message.LeaseUntil.IsZero() || !message.LeaseUntil.After(now)) {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	if len(ids) > limit {
		ids = ids[:limit]
	}
	leased := make([]SupportOutboxMessage, 0, len(ids))
	for _, id := range ids {
		message := s.messages[id]
		message.LeaseOwner = owner
		message.LeaseUntil = leaseUntil.UTC()
		message.UpdatedAt = now
		s.messages[id] = cloneSupportOutboxMessage(message)
		leased = append(leased, cloneSupportOutboxMessage(message))
	}
	return leased, nil
}

// RequeueSupportOutbox releases a lease and makes the message eligible again after delay.
func (s *MemorySupportOutboxStore) RequeueSupportOutbox(ctx context.Context, id, owner string, delay time.Duration, reason string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	id = strings.TrimSpace(id)
	owner = strings.TrimSpace(owner)
	if err := validateID(id); err != nil {
		return err
	}
	if owner == "" {
		return ErrSupportOutboxNotLeased
	}
	if delay < 0 {
		return fmt.Errorf("%w: retry delay must be >= 0", ErrInvalidSupportOutboxMessage)
	}
	now := s.clock.Now().UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	message, ok := s.messages[id]
	if !ok {
		return errors.New("veritystream: support outbox message not found")
	}
	if message.LeaseOwner != owner {
		return ErrSupportOutboxNotLeased
	}
	message.Status = SupportOutboxStatusPending
	message.LastError = strings.TrimSpace(reason)
	message.LeaseOwner = ""
	message.LeaseUntil = now.Add(delay)
	message.Attempts++
	entry := now.Format(time.RFC3339Nano) + " retry"
	if message.LastError != "" {
		entry += ": " + message.LastError
	}
	message.DeliveryLog = append(message.DeliveryLog, entry)
	message.UpdatedAt = now
	s.messages[id] = cloneSupportOutboxMessage(message)
	return nil
}

// MarkSupportOutboxSent marks a leased message as successfully delivered.
func (s *MemorySupportOutboxStore) MarkSupportOutboxSent(ctx context.Context, id, owner string) error {
	return s.updateStatus(ctx, id, owner, SupportOutboxStatusSent, "")
}

// MarkSupportOutboxFailed marks a leased message as permanently failed.
func (s *MemorySupportOutboxStore) MarkSupportOutboxFailed(ctx context.Context, id, owner, reason string) error {
	return s.updateStatus(ctx, id, owner, SupportOutboxStatusFailed, reason)
}

func (s *MemorySupportOutboxStore) updateStatus(ctx context.Context, id, owner string, status SupportOutboxStatus, reason string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	id = strings.TrimSpace(id)
	owner = strings.TrimSpace(owner)
	if err := validateID(id); err != nil {
		return err
	}
	if owner == "" {
		return fmt.Errorf("%w: owner is required", ErrSupportOutboxNotLeased)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	message, ok := s.messages[id]
	if !ok {
		return errors.New("veritystream: support outbox message not found")
	}
	if message.LeaseOwner != owner {
		return ErrSupportOutboxNotLeased
	}
	entry := s.clock.Now().UTC().Format(time.RFC3339Nano) + " " + string(status)
	if reason = strings.TrimSpace(reason); reason != "" {
		entry += ": " + reason
	}
	message.Status = status
	message.LastError = strings.TrimSpace(reason)
	message.LeaseOwner = ""
	message.LeaseUntil = time.Time{}
	message.DeliveryLog = append(message.DeliveryLog, entry)
	message.UpdatedAt = s.clock.Now().UTC()
	if status == SupportOutboxStatusSent {
		message.Attempts++
	}
	s.messages[id] = cloneSupportOutboxMessage(message)
	return nil
}

func cloneSupportOutboxMessage(message SupportOutboxMessage) SupportOutboxMessage {
	if message.Payload != nil {
		message.Payload = cloneSupportStringMap(message.Payload)
	}
	if message.DeliveryLog != nil {
		message.DeliveryLog = append([]string(nil), message.DeliveryLog...)
	}
	return message
}

func validateSupportOutboxPayload(payload map[string]string) error {
	if len(payload) > 64 {
		return fmt.Errorf("%w: payload exceeds 64 entries", ErrInvalidSupportOutboxMessage)
	}
	for key, value := range payload {
		if key == "" || len(key) > 64 || !validSupportFieldKey(key) {
			return fmt.Errorf("%w: invalid payload key %q", ErrInvalidSupportOutboxMessage, key)
		}
		if len(value) > 4096 {
			return fmt.Errorf("%w: payload value for %q exceeds 4096 bytes", ErrInvalidSupportOutboxMessage, key)
		}
	}
	return nil
}

func validSupportFieldKey(key string) bool {
	for _, char := range key {
		switch {
		case char >= 'a' && char <= 'z', char >= 'A' && char <= 'Z', char >= '0' && char <= '9':
		case char == '_', char == '-', char == '.':
		default:
			return false
		}
	}
	return true
}

func hasControlRunes(value string) bool {
	return strings.ContainsFunc(value, func(char rune) bool {
		return char < 0x20 || char == 0x7f
	})
}

func supportStableKey(parts ...string) string {
	hash := sha256.New()
	for _, part := range parts {
		_, _ = hash.Write([]byte(part))
		_, _ = hash.Write([]byte{0})
	}
	return hex.EncodeToString(hash.Sum(nil))
}
