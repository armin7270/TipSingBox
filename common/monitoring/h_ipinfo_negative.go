package monitoring

import (
	"context"
	"sync"
	"time"

	"github.com/sagernet/sing-box/hiddify/ipinfo"
)

// A failed IP info lookup used to be forgotten at once, so the next working test asked again:
// every test, every hot reload, every restart. One lookup is not one request, it walks the
// providers until one answers (hiddify/ipinfo), so a service that rate-limits (429) or a proxy
// that stalls was asked the whole list again and again, for a display value. A failure is now
// remembered: no new lookup of the same exit or server until its cooldown passes, and repeated
// failures wait longer (ipInfoRetryDelay). A success is cached for the run as before and clears
// the failure count.
//
// The cooldowns live in the process, not in one OutboundMonitoring: a hot reload keeps the
// monitoring, but a profile reload or a stop and start in the same process builds a new one,
// and the services' rate limit does not care. What is cached positively stays per run, so a
// restart still refreshes the exit it shows once the cooldown, if any, is over.
const (
	ipInfoRetryBase = 3 * time.Minute
	ipInfoRetryMax  = time.Hour
)

// ipInfoRetryDelay is how long the failures-th failure in a row waits before the next lookup:
// 3m, 6m, 12m, ... up to an hour.
func ipInfoRetryDelay(failures int) time.Duration {
	delay := ipInfoRetryBase
	for i := 1; i < failures && delay < ipInfoRetryMax; i++ {
		delay *= 2
	}
	return min(delay, ipInfoRetryMax)
}

type ipInfoCooldown struct {
	failures int
	retryAt  time.Time
}

var ipInfoCooldowns = struct {
	sync.Mutex
	byKey map[string]*ipInfoCooldown
}{byKey: make(map[string]*ipInfoCooldown)}

func ipInfoCoolingDown(key string, now time.Time) bool {
	ipInfoCooldowns.Lock()
	defer ipInfoCooldowns.Unlock()
	cooldown, found := ipInfoCooldowns.byKey[key]
	return found && now.Before(cooldown.retryAt)
}

func ipInfoFailed(key string, now time.Time) {
	ipInfoCooldowns.Lock()
	defer ipInfoCooldowns.Unlock()
	cooldown, found := ipInfoCooldowns.byKey[key]
	if !found {
		cooldown = &ipInfoCooldown{}
		ipInfoCooldowns.byKey[key] = cooldown
	}
	cooldown.failures++
	cooldown.retryAt = now.Add(ipInfoRetryDelay(cooldown.failures))
	if len(ipInfoCooldowns.byKey) > 1024 { // long past their cooldown: forgotten, count and all
		for other, entry := range ipInfoCooldowns.byKey {
			if other != key && now.After(entry.retryAt.Add(ipInfoRetryMax)) {
				delete(ipInfoCooldowns.byKey, other)
			}
		}
	}
}

func ipInfoSucceeded(key string) {
	ipInfoCooldowns.Lock()
	defer ipInfoCooldowns.Unlock()
	delete(ipInfoCooldowns.byKey, key)
}

// ipInfoLookups is one run's IP info lookups by key (an exit's server, a server's IP): one
// lookup at a time per key, shared by everyone who asks meanwhile, a success kept for the run,
// a failure kept until its cooldown (above) passes.
type ipInfoLookups[K comparable] struct {
	access sync.Mutex
	byKey  map[K]*serverIpInfoLookup
	now    func() time.Time // tests set it; nil is time.Now
}

func (s *ipInfoLookups[K]) clock() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}

// coolingDown says whether a lookup of cooldownKey failed recently enough that asking again
// now would only be suppressed: the caller can skip starting one at all.
func (s *ipInfoLookups[K]) coolingDown(cooldownKey string) bool {
	return ipInfoCoolingDown(cooldownKey, s.clock())
}

// lookup is the IP info of key: of an earlier lookup of this run, of one running now, or of
// look, which runs once for all who ask meanwhile. look also says whether a nil answer counts
// as a failure: a lookup cut short by the monitoring closing is none, and is forgotten as
// before, so the next run asks. During a failure's cooldown lookup answers nil without asking.
func (s *ipInfoLookups[K]) lookup(ctx context.Context, cooldownKey string, key K, look func() (*ipinfo.IpInfo, bool)) *ipinfo.IpInfo {
	s.access.Lock()
	if s.byKey == nil {
		s.byKey = make(map[K]*serverIpInfoLookup)
	}
	if entry, found := s.byKey[key]; found {
		select {
		case <-entry.done:
			if entry.info != nil {
				s.access.Unlock()
				return entry.info
			}
			if ipInfoCoolingDown(cooldownKey, s.clock()) {
				s.access.Unlock()
				return nil
			}
			// its cooldown is over: ask again, replacing it under the same lock, so a
			// caller beside this one waits for the new lookup instead of starting its own
		default:
			s.access.Unlock()
			select {
			case <-entry.done:
				return entry.info
			case <-ctx.Done():
				return nil
			}
		}
	} else if ipInfoCoolingDown(cooldownKey, s.clock()) {
		// this run never asked, but an earlier monitoring in this process did, and failed:
		// a restart does not make the lookup due again
		s.access.Unlock()
		return nil
	}
	entry := &serverIpInfoLookup{done: make(chan struct{})}
	s.byKey[key] = entry
	s.access.Unlock()

	info, failed := look()
	entry.info = info
	switch {
	case info != nil:
		ipInfoSucceeded(cooldownKey)
	case failed:
		ipInfoFailed(cooldownKey, s.clock())
	default:
		s.access.Lock()
		if s.byKey[key] == entry {
			delete(s.byKey, key)
		}
		s.access.Unlock()
	}
	close(entry.done)
	return info
}
