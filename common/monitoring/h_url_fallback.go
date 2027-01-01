package monitoring

import (
	"context"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/urltest"
)

// testWithURLFallback runs one outbound's URL test, and when the test URL
// answers with an error status through it (urltest.StatusError: the tunnel
// carried the request, the answer is an error page), tries the remaining
// test URLs before the outbound is called dead. One test host can reject an
// exit country or rate-limit it (403/429) while the proxy itself works; the
// cycle-level URL advance only helps when every outbound fails, so a member
// whose exit the first host rejects stayed dead while others answered. A
// dial or deadline failure is not retried here: the next URL would take the
// same dead tunnel. run performs the test against one URL.
func (m *OutboundMonitoring) testWithURLFallback(
	parent context.Context,
	out adapter.Outbound,
	staged bool,
	worked bool,
	interim func(adapter.URLTestHistory, bool),
	factor time.Duration,
) (uint16, error) {
	urls := m.testURLs()
	start := int(m.currentLinkIndex.Load()) % len(urls)
	var delay uint16
	var err error
	for i := range urls {
		link := urls[(start+i)%len(urls)]
		if staged {
			delay, err = m.stagedURLTest(parent, link, out, interim, worked)
		} else {
			ctx, cancel := context.WithTimeout(parent, factor*m.urlTestTimeout)
			delay, err = urltest.URLTest(ctx, link, out)
			cancel()
		}
		if err == nil || !urltest.IsStatusError(err) || parent.Err() != nil {
			return delay, err
		}
		m.logger.Debug("MONITORING ", out.Tag(), ": test URL answered an error status, trying the next test URL")
	}
	return delay, err
}
