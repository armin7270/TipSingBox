package monitoring

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/htest"
	"github.com/sagernet/sing-box/hiddify/ipinfo"
	M "github.com/sagernet/sing/common/metadata"

	"github.com/stretchr/testify/require"
)

// fakeClock is a clock a test moves by hand, for the cooldowns of h_ipinfo_negative.go.
type fakeClock struct {
	access sync.Mutex
	now    time.Time
}

func (c *fakeClock) time() time.Time {
	c.access.Lock()
	defer c.access.Unlock()
	return c.now
}

func (c *fakeClock) advance(d time.Duration) {
	c.access.Lock()
	defer c.access.Unlock()
	c.now = c.now.Add(d)
}

// TestH_IpInfoFailedLookupCoolsDown: a lookup that fails (the services answered 429, or
// stalled past their deadline) is not asked again at the next test, only after its cooldown,
// and a second failure waits twice as long. A success is cached for the run as before and
// clears the failure count.
func TestH_IpInfoFailedLookupCoolsDown(t *testing.T) {
	clock := &fakeClock{now: time.Now()}
	var exits exitIpInfos
	exits.now = clock.time
	server := t.Name() + ".example" // its own cooldown: they live in the process
	var asks atomic.Int32
	failing := func() (*ipinfo.IpInfo, bool) {
		asks.Add(1)
		return nil, true // every provider answered 429 or timed out
	}
	lookup := func(look func() (*ipinfo.IpInfo, bool)) *ipinfo.IpInfo {
		return exits.lookup(context.Background(), "node", server, look)
	}

	require.Nil(t, lookup(failing))
	require.EqualValues(t, 1, asks.Load())
	require.True(t, exits.coolingDown("node", server))

	// the next working test, and one a minute later: still cooling down, nothing asked
	require.Nil(t, lookup(failing))
	clock.advance(time.Minute)
	require.Nil(t, lookup(failing))
	require.EqualValues(t, 1, asks.Load(), "a failed lookup was asked again during its cooldown")

	// the cooldown over: asked again, fails again, and now waits twice as long
	clock.advance(ipInfoRetryBase)
	require.Nil(t, lookup(failing))
	require.EqualValues(t, 2, asks.Load())
	clock.advance(ipInfoRetryBase + time.Minute)
	require.Nil(t, lookup(failing))
	require.EqualValues(t, 2, asks.Load(), "the second failure did not wait longer")
	clock.advance(ipInfoRetryBase)
	require.NotNil(t, lookup(func() (*ipinfo.IpInfo, bool) {
		asks.Add(1)
		return &ipinfo.IpInfo{IP: "203.0.113.7", CountryCode: "DE"}, false
	}))
	require.EqualValues(t, 3, asks.Load())
	require.False(t, exits.coolingDown("node", server), "a success left the cooldown behind")

	// known in this run: not asked again, as before
	require.NotNil(t, lookup(failing))
	require.EqualValues(t, 3, asks.Load())
}

// TestH_IpInfoCooldownSurvivesMonitoringRestart: the cooldown is the process's, not one
// monitoring's, so a hot reload that rebuilds the monitoring (or a stop and start in the same
// process) does not make every failed lookup due again at once. The server's lookup cools
// down the same way, apart from the exit's.
func TestH_IpInfoCooldownSurvivesMonitoringRestart(t *testing.T) {
	clock := &fakeClock{now: time.Now()}
	server := t.Name() + ".example"
	var asks atomic.Int32
	failing := func() (*ipinfo.IpInfo, bool) {
		asks.Add(1)
		return nil, true
	}

	var before exitIpInfos
	before.now = clock.time
	require.Nil(t, before.lookup(context.Background(), "node", server, failing))
	require.EqualValues(t, 1, asks.Load())

	// a new monitoring: its own cache is empty, the cooldown is not
	var after exitIpInfos
	after.now = clock.time
	require.True(t, after.coolingDown("node", server))
	require.Nil(t, after.lookup(context.Background(), "node", server, failing))
	require.EqualValues(t, 1, asks.Load(), "a restarted monitoring asked again during the cooldown")

	clock.advance(ipInfoRetryBase + time.Second)
	require.Nil(t, after.lookup(context.Background(), "node", server, failing))
	require.EqualValues(t, 2, asks.Load(), "the lookup stayed suppressed after its cooldown")

	// the server's own lookup: same cooldown, its own key
	ip := netip.MustParseAddr("203.0.113.99")
	var servers, serversRestarted serverIpInfos
	servers.now, serversRestarted.now = clock.time, clock.time
	require.Nil(t, servers.lookup(context.Background(), ip, failing))
	require.EqualValues(t, 3, asks.Load())
	require.Nil(t, serversRestarted.lookup(context.Background(), ip, failing))
	require.EqualValues(t, 3, asks.Load(), "a restarted monitoring asked the server again during the cooldown")
}

// TestH_IpInfoLookupDedupeAndCutShort: one lookup per key at a time, shared by everyone who
// asks meanwhile, and a lookup cut short by the monitoring closing is no failure: the next
// ask is not suppressed.
func TestH_IpInfoLookupDedupeAndCutShort(t *testing.T) {
	server := t.Name() + ".example"
	var exits exitIpInfos
	release := make(chan struct{})
	var asks atomic.Int32
	look := func() (*ipinfo.IpInfo, bool) {
		asks.Add(1)
		<-release
		return &ipinfo.IpInfo{IP: "203.0.113.7", CountryCode: "DE"}, false
	}
	results := make(chan *ipinfo.IpInfo, 2)
	for i := 0; i < 2; i++ {
		go func() { results <- exits.lookup(context.Background(), "node", server, look) }()
	}
	require.Eventually(t, func() bool { return asks.Load() == 1 }, 2*time.Second, 5*time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	require.EqualValues(t, 1, asks.Load(), "two lookups of one server ran at once")
	close(release)
	for i := 0; i < 2; i++ {
		require.NotNil(t, <-results)
	}

	cutShort := t.Name() + "-cut.example"
	var restarted exitIpInfos
	require.Nil(t, restarted.lookup(context.Background(), "node", cutShort, func() (*ipinfo.IpInfo, bool) {
		return nil, false // the monitoring closed under it
	}))
	require.False(t, restarted.coolingDown("node", cutShort))
	require.NotNil(t, restarted.lookup(context.Background(), "node", cutShort, func() (*ipinfo.IpInfo, bool) {
		return &ipinfo.IpInfo{IP: "203.0.113.7", CountryCode: "DE"}, false
	}), "a cut-short lookup suppressed the next one")
}

// TestH_MonitoringRateLimitedIpLookupNotReasked: the IP service answers 429, the lookup fails,
// and the next working test does not ask it again: the failure cools down. Before, every test
// (and every hot reload) walked the providers again.
func TestH_MonitoringRateLimitedIpLookupNotReasked(t *testing.T) {
	var lookups atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(3 * time.Millisecond)
		switch r.URL.Path {
		case "/ip":
			lookups.Add(1)
			w.WriteHeader(http.StatusTooManyRequests)
		case "/generate_204":
			w.WriteHeader(http.StatusNoContent)
		default: // the fallback providers, asked through the same fake outbound
			w.WriteHeader(http.StatusTooManyRequests)
		}
	}))
	t.Cleanup(server.Close)
	var dialer net.Dialer
	out := &fakeOutbound{tag: "node-429", dial: func(ctx context.Context, network string, _ M.Socksaddr) (net.Conn, error) {
		return dialer.DialContext(ctx, network, server.Listener.Addr().String())
	}}
	m := newTestMonitor(t, nil, exitOptions(server), out)
	require.NoError(t, htest.Start(m, adapter.StartStateInitialize))

	_, err := m.tester(context.Background(), "node-429", nil, false, false)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, looking := m.ipLookingUp.Load(out)
		return lookups.Load() >= 1 && !looking
	}, 10*time.Second, 10*time.Millisecond, "the first lookup never finished")
	first := lookups.Load()
	require.EqualValues(t, 1, first)

	// due again (no IP info yet), but cooling down: nothing is asked
	for i := 0; i < 2; i++ {
		_, err = m.tester(context.Background(), "node-429", nil, false, false)
		require.NoError(t, err)
	}
	time.Sleep(300 * time.Millisecond)
	require.EqualValues(t, first, lookups.Load(), "a rate-limited lookup was asked again at the next test")
	_, looking := m.ipLookingUp.Load(out)
	require.False(t, looking)
}
