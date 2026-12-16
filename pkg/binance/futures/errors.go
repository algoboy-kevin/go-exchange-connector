package futures

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// APIError is a Binance error response: the HTTP status plus the parsed
// {"code","msg"} body. Code is 0 when the body was not a Binance error object
// (e.g. an HTML gateway error).
//
// RetryAfter is the venue's Retry-After header as a duration: Binance sends it
// on a 429 ("too many requests") and on the 418 that follows repeated 429s, so
// a caller can wait exactly as long as the venue asked instead of guessing.
// It is 0 when the response carried no such header or an unparsable value.
type APIError struct {
	HTTPStatus int
	Code       int
	Msg        string
	RetryAfter time.Duration
}

func (e *APIError) Error() string {
	if e.Code != 0 {
		return fmt.Sprintf("binance futures: http %d: code %d: %s", e.HTTPStatus, e.Code, e.Msg)
	}
	return fmt.Sprintf("binance futures: http %d: %s", e.HTTPStatus, e.Msg)
}

// ConfigError is a local client-configuration error.
type ConfigError struct{ Reason string }

func (e *ConfigError) Error() string { return "binance futures: " + e.Reason }

// ValidationError is a request that failed local validation. Nothing was sent.
// It mirrors the spot client's type of the same name so a caller that handles
// both packages classifies a malformed argument the same way.
type ValidationError struct{ Reason string }

func (e *ValidationError) Error() string { return "binance futures: invalid request: " + e.Reason }

func invalidf(format string, args ...any) error {
	return &ValidationError{Reason: fmt.Sprintf(format, args...)}
}

// IsValidation reports whether err is a local validation failure (nothing was
// sent, so retrying with the same arguments cannot succeed).
func IsValidation(err error) bool {
	var ve *ValidationError
	return errors.As(err, &ve)
}

// errNoServerTime is returned by SyncTime when the server clock could not be
// read (treated as an uncertain/transport condition).
var errNoServerTime = errors.New("server time missing from response")

// transportError wraps a networking failure (dial error, connection reset,
// context deadline/cancel during the request). It is always uncertain.
type transportError struct{ err error }

func (e *transportError) Error() string { return "binance futures: transport error: " + e.err.Error() }
func (e *transportError) Unwrap() error { return e.err }

// IsUncertain reports whether a failed request may nevertheless have executed
// on the server: a transport error, a context deadline/cancel during the
// request, an HTTP 5xx, or Binance code −1007 ("execution status unknown").
// Callers must reconcile state (e.g. query the order) rather than blindly
// retry.
//
// Aster's nonce rejections are the exception the other way: −4227 (the request
// was not processed within the nonce window) and a −1000 replay of an already
// used nonce mean the venue provably did not execute the request, whatever
// status code carried them, so they are never uncertain.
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
	var ae *APIError
	if errors.As(err, &ae) {
		if isDefiniteNonExecution(ae) {
			return false
		}
		if ae.HTTPStatus >= 500 {
			return true
		}
		return ae.Code == -1007
	}
	return false
}

const (
	codeNonceWindowElapsed = -4227
	codeUnknown            = -1000
)

// isDefiniteNonExecution reports a venue rejection that guarantees the request
// was not processed. −1000 is Binance's generic code, so the replay form is
// recognised by its message naming the nonce.
func isDefiniteNonExecution(e *APIError) bool {
	return e.Code == codeNonceWindowElapsed ||
		(e.Code == codeUnknown && strings.Contains(strings.ToLower(e.Msg), "nonce"))
}

// IsRateLimited reports whether the request was rejected by a rate limit: an
// HTTP 429/418 or Binance code −1003 / −1015. The caller should back off.
func IsRateLimited(err error) bool {
	var ae *APIError
	if !errors.As(err, &ae) {
		return false
	}
	if ae.HTTPStatus == httpStatusTooManyRequests || ae.HTTPStatus == httpStatusTeapot {
		return true
	}
	return ae.Code == -1003 || ae.Code == -1015
}

// IsUnknownOrder reports whether the error is a Binance −2011 / −2013: the
// order being cancelled/replaced does not exist (already gone).
func IsUnknownOrder(err error) bool {
	var ae *APIError
	if !errors.As(err, &ae) {
		return false
	}
	return ae.Code == -2011 || ae.Code == -2013
}

const (
	httpStatusTooManyRequests = 429
	httpStatusTeapot          = 418
)

// codeOf returns the Binance error code, or 0 when err is not an *APIError.
// Exported indirectly through the Is* helpers; kept unexported on purpose.
func codeOf(err error) int {
	var ae *APIError
	if errors.As(err, &ae) {
		return ae.Code
	}
	return 0
}
