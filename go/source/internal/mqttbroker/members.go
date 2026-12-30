package mqttbroker

import (
	"crypto/tls"
	"log"
	"math/rand"
	"net/url"
	"strings"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

// Timings used only when a target has several members. paho's defaults
// (30s, 30s, 10min) would make moving off a dead member far too slow.
const (
	memberConnectTimeout       = 5 * time.Second
	memberConnectRetryInterval = 5 * time.Second
	memberMaxReconnectInterval = 30 * time.Second
)

// memberSelector decides the order in which paho tries the members of
// one MQTT cluster, and tracks which one is in use.
//
// paho walks opts.Servers in order on every connection pass and stops
// at the first that accepts. The list is shuffled once at startup, and
// before each reconnect pass the last member tried is moved to the
// front with the others reshuffled behind it. On the first pass after a
// connection loss, the last member tried is the one that was in use.
//
// With a single broker it only tracks the URL and leaves paho's
// behavior and timings untouched.
type memberSelector struct {
	mu        sync.Mutex
	urls      []string
	attempted string
	connected string
}

func newMemberSelector(urls []string) *memberSelector {
	urls = append([]string(nil), urls...)
	rand.Shuffle(len(urls), func(i, j int) { urls[i], urls[j] = urls[j], urls[i] })
	return &memberSelector{urls: urls, attempted: urls[0], connected: urls[0]}
}

func (s *memberSelector) configure(opts *mqtt.ClientOptions, logTag string) {
	for _, u := range s.urls {
		opts.AddBroker(u)
	}
	if len(s.urls) == 1 {
		return
	}
	opts.SetConnectTimeout(memberConnectTimeout).
		SetConnectRetryInterval(memberConnectRetryInterval).
		SetMaxReconnectInterval(memberMaxReconnectInterval).
		SetConnectionAttemptHandler(func(broker *url.URL, tlsCfg *tls.Config) *tls.Config {
			log.Printf("mqtt [%s] trying cluster member %s", logTag, broker)
			s.mu.Lock()
			s.attempted = broker.String()
			s.mu.Unlock()
			return tlsCfg
		}).
		SetReconnectingHandler(func(_ mqtt.Client, o *mqtt.ClientOptions) {
			// Runs on paho's reconnect goroutine, right before that
			// same goroutine reads o.Servers.
			s.mu.Lock()
			defer s.mu.Unlock()
			o.Servers = reorder(o.Servers, s.attempted)
		})
}

// reorder returns a new slice with first at the front and everything
// else shuffled behind it.
func reorder(servers []*url.URL, first string) []*url.URL {
	out := append([]*url.URL(nil), servers...)
	rand.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	for i, u := range out {
		if u.String() == first {
			out[0], out[i] = out[i], out[0]
			break
		}
	}
	return out
}

func (s *memberSelector) markConnected() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.connected = s.attempted
	return s.connected
}

func (s *memberSelector) lastConnected() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.connected
}

// currentHost is the host:port of the last member tried, which is the
// one in use whenever the client is connected.
func (s *memberSelector) currentHost() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, err := url.Parse(s.attempted)
	if err != nil || u.Host == "" {
		return "unknown"
	}
	return u.Host // never includes credentials embedded in the URL
}

// String lists every member, for logs.
func (s *memberSelector) String() string { return strings.Join(s.urls, ", ") }
