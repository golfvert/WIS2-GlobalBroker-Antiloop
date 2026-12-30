package mqttbroker

import (
	"net"
	"sync"
	"testing"
	"time"

	"github.com/eclipse/paho.mqtt.golang/packets"

	"antiloop/internal/config"
)

// fakeBroker accepts MQTT connections, answers CONNECT and PINGREQ, and
// counts connections and publishes.
type fakeBroker struct {
	addr string
	mu   sync.Mutex
	ln   net.Listener
	open []net.Conn
	conn int
	pubs int
}

func startBroker(t *testing.T, addr string) *fakeBroker {
	t.Helper()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	b := &fakeBroker{addr: ln.Addr().String(), ln: ln}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go b.serve(c)
		}
	}()
	t.Cleanup(b.stop)
	return b
}

func (b *fakeBroker) serve(c net.Conn) {
	defer c.Close()
	for {
		p, err := packets.ReadPacket(c)
		if err != nil {
			return
		}
		switch p.(type) {
		case *packets.ConnectPacket:
			b.mu.Lock()
			b.conn++
			b.open = append(b.open, c)
			b.mu.Unlock()
			packets.NewControlPacket(packets.Connack).Write(c)
		case *packets.PingreqPacket:
			packets.NewControlPacket(packets.Pingresp).Write(c)
		case *packets.PublishPacket:
			b.mu.Lock()
			b.pubs++
			b.mu.Unlock()
		}
	}
}

// drop closes the open connections but keeps accepting new ones.
func (b *fakeBroker) drop() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, c := range b.open {
		c.Close()
	}
	b.open = nil
}

func (b *fakeBroker) stop() { b.ln.Close(); b.drop() }

func (b *fakeBroker) counts() (conn, pubs int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.conn, b.pubs
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(15 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timed out waiting for: %s", what)
}

func startCluster(t *testing.T) (*Publisher, map[string]*fakeBroker) {
	t.Helper()
	brokers := map[string]*fakeBroker{}
	var members []string
	for i := 0; i < 3; i++ {
		b := startBroker(t, "127.0.0.1:0")
		brokers[b.addr] = b
		members = append(members, "mqtt://"+b.addr)
	}
	p := NewPublisher([]config.MQTTTarget{{URL: members[0], Members: members}}, "test",
		"00000000-0000-0000-0000-000000000000", nil)
	t.Cleanup(p.Close)
	eventually(t, "first connection", p.AnyConnected)
	return p, brokers
}

func TestOnlyOneMemberIsUsed(t *testing.T) {
	t.Parallel()
	p, brokers := startCluster(t)
	if n, err := p.Publish("a", 0, false, []byte("x")); n != 1 || err != nil {
		t.Fatalf("Publish = %d, %v", n, err)
	}
	used := brokers[p.PrimaryBroker()]
	eventually(t, "message on the member in use", func() bool { _, n := used.counts(); return n == 1 })
	total := 0
	for _, b := range brokers {
		c, _ := b.counts()
		total += c
	}
	if total != 1 {
		t.Fatalf("connections across the cluster = %d, want 1", total)
	}
}

func TestReconnectsToSameMemberFirst(t *testing.T) {
	t.Parallel()
	p, brokers := startCluster(t)
	used := p.PrimaryBroker()
	brokers[used].drop()
	eventually(t, "second connection to the same member", func() bool { n, _ := brokers[used].counts(); return n == 2 })
	eventually(t, "reconnection", p.AnyConnected)
	if got := p.PrimaryBroker(); got != used {
		t.Fatalf("moved from %s to %s although it was still up", used, got)
	}
}

func TestFailoverStaysThenRecoversAfterFullOutage(t *testing.T) {
	t.Parallel()
	p, brokers := startCluster(t)
	first := p.PrimaryBroker()
	brokers[first].stop()
	eventually(t, "failover", func() bool { h := p.PrimaryBroker(); return h != "none" && h != first })

	second := p.PrimaryBroker()
	startBroker(t, first) // the first member is back: no fail-back expected
	brokers[second].drop()
	eventually(t, "reconnection to the second member", func() bool { n, _ := brokers[second].counts(); return n == 2 })

	// Full outage, including the restarted first member.
	p2, all := startCluster(t)
	for _, b := range all {
		b.stop()
	}
	eventually(t, "pub=none", func() bool { return p2.PrimaryBroker() == "none" })
	var last string
	for a := range all {
		last = a
	}
	startBroker(t, last)
	eventually(t, "recovery on the only member back", func() bool { return p2.PrimaryBroker() == last })
}

func TestStartupSkipsDeadMembersAndIsRandom(t *testing.T) {
	t.Parallel()
	seen := map[string]bool{}
	urls := []string{"mqtt://a:1", "mqtt://b:1", "mqtt://c:1"}
	for i := 0; i < 200; i++ {
		seen[newMemberSelector(urls).urls[0]] = true
	}
	if len(seen) != 3 {
		t.Fatalf("first choice only ever among %v", seen)
	}

	up := startBroker(t, "127.0.0.1:0")
	dead := startBroker(t, "127.0.0.1:0")
	dead.stop()
	p := NewPublisher([]config.MQTTTarget{{URL: "mqtt://" + dead.addr,
		Members: []string{"mqtt://" + dead.addr, "mqtt://" + up.addr}}}, "test", "u", nil)
	t.Cleanup(p.Close)
	eventually(t, "connection to the live member", func() bool { return p.PrimaryBroker() == up.addr })
}

func TestFanOutTargetsStillAllReceive(t *testing.T) {
	t.Parallel()
	a, b := startBroker(t, "127.0.0.1:0"), startBroker(t, "127.0.0.1:0")
	p := NewPublisher([]config.MQTTTarget{{URL: "mqtt://" + a.addr}, {URL: "mqtt://" + b.addr}}, "test", "u", nil)
	t.Cleanup(p.Close)
	eventually(t, "both targets", p.AllConnected)
	if n, err := p.Publish("a", 0, false, []byte("x")); n != 2 || err != nil {
		t.Fatalf("Publish = %d, %v, want 2", n, err)
	}
	if got := p.PrimaryBroker(); got != a.addr {
		t.Fatalf("PrimaryBroker = %s, want %s", got, a.addr)
	}
}
