package veritystream

import (
	"errors"
	"strings"
)

var (
	// ErrInvalidSupportJSON is returned when a request body is not a single valid JSON object.
	ErrInvalidSupportJSON = errors.New("veritystream: invalid support request JSON")
	// ErrSupportMetricsUnavailable is returned when /metrics is used without WithSupportMetrics.
	ErrSupportMetricsUnavailable = errors.New("veritystream: support metrics are not configured")
	// ErrSupportOutboxUnavailable is returned when outbox routes are used without WithSupportOutbox.
	ErrSupportOutboxUnavailable = errors.New("veritystream: notification outbox is not configured")
	// ErrSupportSLAPoliciesUnavailable is returned when SLA routes are used without WithSupportSLAPolicies.
	ErrSupportSLAPoliciesUnavailable = errors.New("veritystream: SLA policies are not configured")
	// ErrSupportIdempotencyUnavailable is returned when idempotency is required but not configured.
	ErrSupportIdempotencyUnavailable = errors.New("veritystream: idempotency is not configured")
	// ErrSupportFileServerUnavailable is returned when uploads are attempted without a FileServer.
	ErrSupportFileServerUnavailable = errors.New("veritystream: file storage is not configured")
)

// SupportPublicError is implemented by errors that carry a safe, human-readable message
// intended for API clients. Internal details stay in Error() and are never sent to callers.
type SupportPublicError interface {
	error
	SupportPublicMessage() string
}

type supportPublicError struct {
	cause   error
	message string
}

func (e *supportPublicError) Error() string { return e.cause.Error() }

func (e *supportPublicError) Unwrap() error { return e.cause }

func (e *supportPublicError) SupportPublicMessage() string { return e.message }

// WithSupportPublicMessage attaches a client-safe message to err. It returns nil for nil err.
func WithSupportPublicMessage(err error, message string) error {
	if err == nil {
		return nil
	}
	message = strings.TrimSpace(message)
	if message == "" {
		return err
	}
	return &supportPublicError{cause: err, message: message}
}

// SupportPublicMessage returns the client-safe message attached to err, if any.
func SupportPublicMessage(err error) string {
	if err == nil {
		return ""
	}
	var public SupportPublicError
	if errors.As(err, &public) {
		return strings.TrimSpace(public.SupportPublicMessage())
	}
	return ""
}

func supportMessage(err error, fallback string) string {
	if message := SupportPublicMessage(err); message != "" {
		return message
	}
	return fallback
}
