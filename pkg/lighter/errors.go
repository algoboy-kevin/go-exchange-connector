package lighter

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// APIError is a Lighter rejection: the HTTP status plus the venue envelope's
// code and message. Code is 0 when the body carried no envelope. RetryAfter is
// the Retry-After header as a duration; 0 when absent or unparsable.
type APIError struct {
	HTTPStatus int
	Code       int
	Msg        string
	RetryAfter time.Duration
}

func (e *APIError) Error() string {
	switch {
	case e.Code != 0 && e.Msg != "":
		return fmt.Sprintf("lighter: http %d: code %d: %s", e.HTTPStatus, e.Code, e.Msg)
	case e.Code != 0:
		return fmt.Sprintf("lighter: http %d: code %d", e.HTTPStatus, e.Code)
	case e.Msg != "":
		return fmt.Sprintf("lighter: http %d: %s", e.HTTPStatus, e.Msg)
	default:
		return fmt.Sprintf("lighter: http %d", e.HTTPStatus)
	}
}

// ConfigError is a local client-configuration error.
type ConfigError struct{ Reason string }

func (e *ConfigError) Error() string { return "lighter: " + e.Reason }

// ValidationError is a request rejected locally before anything was sent.
type ValidationError struct{ Reason string }

func (e *ValidationError) Error() string { return "lighter: invalid request: " + e.Reason }

func invalidf(format string, args ...any) error {
	return &ValidationError{Reason: fmt.Sprintf(format, args...)}
}

// IsValidation reports whether err is a local validation failure: nothing was
// sent, so the same arguments cannot succeed on retry.
func IsValidation(err error) bool {
	var ve *ValidationError
	return errors.As(err, &ve)
}

type transportError struct{ err error }

func (e *transportError) Error() string { return "lighter: transport error: " + e.err.Error() }
func (e *transportError) Unwrap() error { return e.err }

// unreadableResponseError is a 2xx whose body could not be read or decoded.
type unreadableResponseError struct{ err error }

func (e *unreadableResponseError) Error() string {
	return "lighter: unreadable response: " + e.err.Error()
}
func (e *unreadableResponseError) Unwrap() error { return e.err }

// IsUncertain reports whether a failed request may nevertheless have taken
// effect: a transport failure, a context deadline or cancel, an HTTP 5xx, or a
// 2xx whose body could not be read. Reconcile instead of resending.
func IsUncertain(err error) bool {
	if err == nil {
		return false
	}
	var te *transportError
	if errors.As(err, &te) {
		return true
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	var ue *unreadableResponseError
	if errors.As(err, &ue) {
		return true
	}
	var ae *APIError
	if errors.As(err, &ae) {
		return ae.HTTPStatus >= 500
	}
	return false
}

// IsRateLimited reports whether the venue rejected the request by rate limit or
// firewall: HTTP 429 or 405, or venue code 23000, 30009 or 30010.
func IsRateLimited(err error) bool {
	if err == nil {
		return false
	}
	var ae *APIError
	if !errors.As(err, &ae) {
		return false
	}
	switch ae.HTTPStatus {
	case http.StatusTooManyRequests, http.StatusMethodNotAllowed:
		return true
	}
	switch ae.Code {
	case VenueCodeTooManyRequests, VenueCodeWebsocketRateLimit, VenueCodeWebsocketTooManyInflight:
		return true
	}
	return false
}

func parseRetryAfter(header string) time.Duration {
	header = strings.TrimSpace(header)
	if header == "" {
		return 0
	}
	if secs, err := strconv.Atoi(header); err == nil {
		if secs <= 0 {
			return 0
		}
		return time.Duration(secs) * time.Second
	}
	if when, err := http.ParseTime(header); err == nil {
		if d := time.Until(when); d > 0 {
			return d
		}
	}
	return 0
}
