// SPDX-License-Identifier: MIT

package otlpingest

import (
	"reflect"
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/agent/logscrub"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

func scrubbedBody(t *testing.T, builtin string, body map[string]any) map[string]any {
	t.Helper()
	scrub, err := logscrub.New(logscrub.Config{Builtin: []string{builtin}})
	if err != nil {
		t.Fatal(err)
	}
	ld := plog.NewLogs()
	lr := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	if err := lr.Body().SetEmptyMap().FromRaw(body); err != nil {
		t.Fatal(err)
	}
	forwardScrubbed(t, scrub, ld)
	return lr.Body().Map().AsRaw()
}

func TestSecretKeyRedactsTheWholeStructuredValue(t *testing.T) {
	const r = "[REDACTED]"
	for _, tc := range []struct {
		name, key   string
		value, want any
	}{
		{"spaces", "password", "correct horse battery staple", r},
		{"comma", "token", "abc,def", r},
		{"leading delimiter", "password", "&hunter2", r},
		{"another pattern matches the value", "password", "x token=abc tail hunter2", r},
		{"another builtin matches the value", "password", "Bearer abc hunter2", r},
		{"integer", "password", int64(12345), r},
		{"double", "pwd", 12.5, r},
		{"bool", "token", true, r},
		{"bytes", "secret", []byte("hunter2"), r},
		{"list", "password", []any{"a b", "c,d"}, []any{r, r}},
		{"mixed and nested list", "password", []any{"a b", int64(7), []any{[]byte("k"), 1.5}}, []any{r, r, []any{r, r}}},
		{"compound key", "X-Auth-Token", "a b", r},
		{"suffixed key", "AWS_SECRET_ACCESS_KEY", "a b", r},
		{"camel-case key", "secretValue", "a b", r},
		{"quoted key", `"password"`, "a b", r},

		{"nested map", "secret", map[string]any{"value": "hunter2"}, map[string]any{"value": "hunter2"}},
		{"map in a list", "secret", []any{map[string]any{"value": "hunter2"}}, []any{map[string]any{"value": "hunter2"}}},
		{"empty string", "password", "", ""},
		{"empty bytes", "password", []byte{}, []byte(nil)},
		{"null", "password", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := scrubbedBody(t, "defaults", map[string]any{tc.key: tc.value})[tc.key]
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("%s: %v forwarded as %#v, want %#v", tc.key, tc.value, got, tc.want)
			}
		})
	}
}

func TestSecretKeyRedactionCountsAsSecretKV(t *testing.T) {
	secretKV := obs.LogScrubbed.WithLabelValues("secret-kv")
	bearer := obs.LogScrubbed.WithLabelValues("bearer")
	kvBefore, bearerBefore := secretKV.Value(), bearer.Value()
	scrubbedBody(t, "defaults", map[string]any{"token": "Bearer abc", "password": int64(1), "pwd": ""})
	if got := secretKV.Value() - kvBefore; got != 2 {
		t.Errorf("secret-kv counted %v redactions, want 2", got)
	}
	if got := bearer.Value() - bearerBefore; got != 0 {
		t.Errorf("bearer counted %v redactions of a value the key had decided", got)
	}
}

func TestStructuredValuesWithoutASecretKeyAreLeftAlone(t *testing.T) {
	ordinary := map[string]any{
		"secretName":     "my tls, cert",
		"secretRef":      "registry-creds",
		"token_count":    int64(42),
		"passwordPolicy": "strict & long",
		"tokens":         []any{int64(1), "a b"},
		"keyboard":       "us",
		"key":            "a b",
		"value":          []byte("raw"),
	}
	if got := scrubbedBody(t, "defaults", ordinary); !reflect.DeepEqual(got, ordinary) {
		t.Errorf("ordinary fields were rewritten:\n got: %v\nwant: %v", got, ordinary)
	}
}

func TestSecretKeysDecideNothingWithoutSecretKV(t *testing.T) {
	body := map[string]any{
		"password": "correct horse",
		"pin":      int64(1),
		"token":    []any{"a,b", int64(12345), []byte("k")},
	}
	if got := scrubbedBody(t, "bearer", body); !reflect.DeepEqual(got, body) {
		t.Errorf("secret keys were honoured without secret-kv:\n got: %v\nwant: %v", got, body)
	}
}

func ordinaryStructuredBody() pcommon.Value {
	v := pcommon.NewValueMap()
	m := v.Map()
	m.PutStr("msg", "request completed")
	m.PutStr("method", "GET")
	m.PutStr("path", "/api/v2/cart")
	m.PutStr("logger", "http.server")
	m.PutStr("trace_id", "0af7651916cd43dd8448eb211c80319c")
	m.PutStr("user_agent", "Mozilla/5.0 (X11; Linux x86_64)")
	m.PutStr("secretName", "my-tls-cert")
	m.PutStr("remote_addr", "10.1.2.3")
	m.PutInt("status", 200)
	m.PutEmptyBytes("raw").FromRaw([]byte("payload"))
	return v
}

func structuredScrubServer(tb testing.TB) *Server {
	tb.Helper()
	scrub, err := logscrub.New(logscrub.Config{Builtin: []string{"defaults"}})
	if err != nil {
		tb.Fatal(err)
	}
	return NewServer(ServerConfig{Enricher: NewEnricher(Config{Meta: &fakeMeta{}}), Scrub: scrub})
}

func TestScrubOrdinaryStructuredBodyAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector's bookkeeping allocations make the ceiling meaningless")
	}
	s, body := structuredScrubServer(t), ordinaryStructuredBody()
	got := testing.AllocsPerRun(100, func() { s.scrubBody(body, 0) })
	// One "key=value" probe per string field; nothing for the other types.
	if want := 8.0; got > want {
		t.Errorf("scrubbing an ordinary structured body allocates %.0f times, want <= %.0f", got, want)
	}
}

func BenchmarkScrubOrdinaryStructuredBody(b *testing.B) {
	s, body := structuredScrubServer(b), ordinaryStructuredBody()
	b.ReportAllocs()
	for b.Loop() {
		s.scrubBody(body, 0)
	}
}
