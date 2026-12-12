package config

import (
	"strings"
	"testing"
)

func TestExampleConfigLoads(t *testing.T) {
	c, err := Load("../../config.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, ch := range c.Chains {
		if ch.Name == "btc" && (!ch.Cache.Enabled || ch.Cache.SafeDepth != 6 || !ch.Broadcast.InterceptRPC) {
			t.Fatalf("btc settings not applied: %+v %+v", ch.Cache, ch.Broadcast)
		}
	}
}

func TestValidationErrors(t *testing.T) {
	cases := map[string]string{
		"retry_on_status: [429]":         "retry_on_status",
		"retry_on_status: [500]":         "retry_on_status",
		"quota: {period: 5s}":            "quota.period",
		"quota: {calls: -1}":             "quota.calls",
		`quota: {error_patterns: ["("]}`: "error_patterns",
	}
	for extra, want := range cases {
		_, err := Parse([]byte("chains: [{name: c, kind: evm, upstreams: [{name: u, url: 'http://x', " + strings.Trim(strings.Replace(extra, ": ", ": ", 1), " ") + "}]}]"))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want error mentioning %q", extra, err, want)
		}
	}
}
