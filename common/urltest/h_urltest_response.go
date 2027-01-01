package urltest

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

// StatusError is a test URL that answered with a non-2xx status through the
// outbound: the tunnel carried the request, but the answer is an error page
// (a CDN-fronted server rejecting the handshake answers 403, a rate-limited
// test host 429), so it does not prove a working proxy. Monitoring tries the
// next test URL on it before calling the outbound dead.
type StatusError struct{ Code int }

func (e *StatusError) Error() string {
	return fmt.Sprintf("urltest: unexpected HTTP status %d", e.Code)
}

// IsStatusError reports whether err is a StatusError.
func IsStatusError(err error) bool {
	var statusErr *StatusError
	return errors.As(err, &statusErr)
}

// hWarmUpDrainLimit bounds how much of the Unified Delay warm-up body is read.
// generate_204 has no body; a custom URL that returns a large page must not be
// downloaded through the proxy only to reuse the connection.
const hWarmUpDrainLimit = 64 << 10

// hCheckStatus accepts any 2xx answer. Redirects (not followed), 4xx and 5xx
// are error pages and must not count as a working proxy.
func hCheckStatus(resp *http.Response) error {
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		resp.Body.Close()
		return &StatusError{Code: resp.StatusCode}
	}
	return nil
}

// hDrainWarmUp reads the warm-up body, up to hWarmUpDrainLimit, so that HTTP/1
// can send the measured request on the same connection. It reports false when
// the body is larger: closing it then closes the connection, which cannot be
// reused.
func hDrainWarmUp(resp *http.Response) (bool, error) {
	n, err := io.Copy(io.Discard, io.LimitReader(resp.Body, hWarmUpDrainLimit+1))
	if err != nil {
		return false, fmt.Errorf("urltest: read warm-up response: %w", err)
	}
	return n <= hWarmUpDrainLimit, nil
}

// hDelay converts an elapsed time to the reported delay. A successful probe
// under 1 ms reports 1, because 0 means pending or failed to the app.
func hDelay(since time.Time) uint16 {
	t := uint16(time.Since(since) / time.Millisecond)
	if t == 0 {
		return 1
	}
	return t
}
