package monitoring

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/htest"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/json/badoption"
	M "github.com/sagernet/sing/common/metadata"

	"github.com/stretchr/testify/require"
)

// A test URL that answers an error status through an outbound (403 from a
// host that rejects the exit) must not mark the outbound dead while another
// test URL answers through it.
func TestH_MonitoringErrorStatusTriesNextTestURL(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(3 * time.Millisecond)
		if r.URL.Path == "/blocked" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	var dialer net.Dialer
	addr := M.ParseSocksaddr(server.Listener.Addr().String())
	out := &fakeOutbound{tag: "out", dial: func(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
		return dialer.DialContext(ctx, network, addr.String())
	}}
	options := option.MonitoringOptions{
		Interval:       badoption.Duration(time.Hour),
		Workers:        1,
		URLs:           []string{server.URL + "/blocked", server.URL + "/generate_204"},
		URLTestTimeout: badoption.Duration(5 * time.Second),
	}
	m := newTestMonitor(t, nil, options, out)
	require.NoError(t, htest.Start(m, adapter.StartStateInitialize))
	m.TestOutbounds([]string{"out"}, "test")
	require.Eventually(t, func() bool {
		his := m.getUrlTest("out")
		return his != nil && his.Delay > 0 && his.Delay < TimeoutDelay
	}, 5*time.Second, 10*time.Millisecond, "the second test URL answers, so the outbound is alive")
}
