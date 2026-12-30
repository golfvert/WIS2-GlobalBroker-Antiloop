package config

import (
	"reflect"
	"testing"
)

func load(t *testing.T, env map[string]string) (*Config, error) {
	t.Helper()
	for k, v := range map[string]string{
		"CENTRE_ID": "test", "MQTT_SUB_BROKER": "mqtt://sub:1883", "MQTT_SUB_TOPIC": "a/#",
		"REDIS_URL":       `[{"host":"localhost","port":6379}]`,
		"MQTT_PUB_BROKER": "", "MQTT_PUB_BROKER_2": "", "MQTT_PUB_BROKER_3": "",
		"MQTT_PUB_BROKER_4": "", "MQTT_PUB_BROKER_5": "",
	} {
		t.Setenv(k, v)
	}
	for k, v := range env {
		t.Setenv(k, v)
	}
	return Load()
}

func TestPubBrokerList(t *testing.T) {
	for _, tc := range []struct {
		in, url string
		members []string
	}{
		{"mqtt://lb:1884", "mqtt://lb:1884", nil},
		{"mqtt://a:1,", "mqtt://a:1", nil},
		{" mqtt://a:1 , ,mqtt://b:1", "mqtt://a:1", []string{"mqtt://a:1", "mqtt://b:1"}},
	} {
		c, err := load(t, map[string]string{"MQTT_PUB_BROKER": tc.in, "MQTT_PUB_BROKER_2": "mqtt://other:1"})
		if err != nil {
			t.Fatalf("%q: %v", tc.in, err)
		}
		if len(c.MQTTPubTargets) != 2 {
			t.Fatalf("%q: %d targets, want 2", tc.in, len(c.MQTTPubTargets))
		}
		got := c.MQTTPubTargets[0]
		if got.URL != tc.url || !reflect.DeepEqual(got.Members, tc.members) {
			t.Errorf("%q: got URL=%q Members=%q", tc.in, got.URL, got.Members)
		}
	}
}

func TestPubBrokerListErrors(t *testing.T) {
	for _, env := range []map[string]string{
		{"MQTT_PUB_BROKER": "mqtt://a:1,mqtts://b:1"},
		{"MQTT_PUB_BROKER": "mqtt://a:1,b:1"},
		{"MQTT_PUB_BROKER": ","},
		{"MQTT_PUB_BROKER": "mqtt://a:1", "MQTT_PUB_BROKER_2": "mqtt://b:1,mqtt://c:1"},
	} {
		if _, err := load(t, env); err == nil {
			t.Errorf("%v: expected an error", env)
		}
	}
}
