package mqttbroker

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"antiloop/internal/config"
)

// The ws upgrade request must not carry Go's default User-Agent, which
// some firewalls block.
func TestWebsocketUserAgent(t *testing.T) {
	got := make(chan []string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case got <- r.Header.Values("User-Agent"):
		default:
		}
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()

	c := newClient("test", "test-ua", config.MQTTTarget{URL: "ws" + strings.TrimPrefix(srv.URL, "http") + "/mqtt"}, nil, nil)
	defer c.close()

	select {
	case ua := <-got:
		if len(ua) != 1 || ua[0] != "wis2-GB-Antiloop" {
			t.Errorf("User-Agent = %q, want [wis2-GB-Antiloop]", ua)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no upgrade request received")
	}
}
