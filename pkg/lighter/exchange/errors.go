package exchange

import (
	"context"
	"errors"
	"net/http"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/lighter"
)

// UncertainError marks a request whose outcome cannot be read from the response
// received: the venue may have executed it. Reconcile before resending.
type UncertainError struct {
	Reason string
	Err    error
}

func (e *UncertainError) Error() string {
	if e.Err == nil {
		return "lighter: outcome unknown: " + e.Reason
	}
	return "lighter: outcome unknown: " + e.Reason + ": " + e.Err.Error()
}

func (e *UncertainError) Unwrap() error { return e.Err }

type transportError struct{ err error }

func (e *transportError) Error() string { return "lighter: transport error: " + e.err.Error() }
func (e *transportError) Unwrap() error { return e.err }

type unreadableResponseError struct{ err error }

func (e *unreadableResponseError) Error() string {
	return "lighter: unreadable response: " + e.err.Error()
}
func (e *unreadableResponseError) Unwrap() error { return e.err }

// IsUncertain reports whether a failed request may still have taken effect: a
// transport failure, a context deadline or cancel, an HTTP 5xx, an unreadable
// body, or a signed transaction whose outcome could not be confirmed.
func IsUncertain(err error) bool {
	if err == nil {
		return false
	}
	var ue *UncertainError
	if errors.As(err, &ue) {
		return true
	}
	var te *transportError
	if errors.As(err, &te) {
		return true
	}
	var ur *unreadableResponseError
	if errors.As(err, &ur) {
		return true
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	return lighter.IsUncertain(err)
}

// IsRateLimited reports whether the venue refused the request by rate limit or
// firewall: HTTP 429 or 405, or a venue code 23000, 30009 or 30010.
func IsRateLimited(err error) bool { return lighter.IsRateLimited(err) }

// IsValidation reports whether the request failed local validation before
// anything was sent.
func IsValidation(err error) bool { return lighter.IsValidation(err) }

// IsQuotaExceeded reports whether the local action-quota budget refused the
// request before anything was sent.
func IsQuotaExceeded(err error) bool { return lighter.IsQuotaExceeded(err) }

func isRateLimitCode(code int) bool {
	switch code {
	case lighter.VenueCodeTooManyRequests, lighter.VenueCodeWebsocketRateLimit, lighter.VenueCodeWebsocketTooManyInflight:
		return true
	}
	return false
}

// venueRefusal reports whether err is the venue's own refusal of a request: an
// API error carrying a venue code that is neither a rate limit nor a server
// failure. A refusal is a Result, not a call failure.
func venueRefusal(err error) (int, string, bool) {
	var ae *lighter.APIError
	if !errors.As(err, &ae) {
		return 0, "", false
	}
	if ae.Code == 0 || ae.HTTPStatus >= http.StatusInternalServerError || lighter.IsRateLimited(err) {
		return 0, "", false
	}
	return ae.Code, ae.Msg, true
}

func uncertain(err error) error {
	var ue *UncertainError
	if errors.As(err, &ue) {
		return err
	}
	return &UncertainError{Reason: "signed transaction outcome not confirmed", Err: err}
}
