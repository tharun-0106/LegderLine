package idempotency

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFingerprint(t *testing.T) {
	t.Parallel()
	fp := func(body string) []byte { return Fingerprint("POST", "/v1/transfers", []byte(body)) }

	same := []struct {
		name string
		a, b string
	}{
		{"key order", `{"a":1,"b":2}`, `{"b":2,"a":1}`},
		{"whitespace", `{"a":1,"b":[1,2]}`, " {\n\t\"a\" : 1 , \"b\" : [ 1 , 2 ] }\n"},
		{"nested key order", `{"x":{"a":1,"b":2}}`, `{"x":{"b":2,"a":1}}`},
		{"empty is {}", ``, `{}`},
		{"blank is {}", " \n", `{}`},
		{"escapes", `{"s":"A"}`, `{"s":"A"}`},
	}
	for _, tc := range same {
		require.Equal(t, fp(tc.a), fp(tc.b), tc.name)
	}

	different := []struct {
		name string
		a, b string
	}{
		{"amount", `{"amount":100}`, `{"amount":101}`},
		// Both round to the same float64; decoding through float64 would
		// make these collide.
		{"large amounts stay exact", `{"amount":9007199254740993}`, `{"amount":9007199254740992}`},
		{"number spelling", `{"amount":100}`, `{"amount":1e2}`},
		{"number vs string", `{"amount":100}`, `{"amount":"100"}`},
		{"null vs missing", `{"amount":null}`, `{}`},
		{"array order", `{"a":[1,2]}`, `{"a":[2,1]}`},
		{"invalid JSON", `{"amount":`, `{"amount":}`},
		{"trailing value", `{}`, `{} {}`},
		{"invalid vs canonical text", `{`, ``},
	}
	for _, tc := range different {
		require.NotEqual(t, fp(tc.a), fp(tc.b), tc.name)
	}

	body := []byte(`{"amount":1}`)
	require.NotEqual(t, Fingerprint("POST", "/v1/transfers", body), Fingerprint("PUT", "/v1/transfers", body), "method")
	require.NotEqual(t, Fingerprint("POST", "/v1/transfers/a/post", body), Fingerprint("POST", "/v1/transfers/b/post", body), "path")
	require.Len(t, fp(`{}`), 32)
}

func TestCanonicalBody(t *testing.T) {
	t.Parallel()
	require.Equal(t, `j{"a":1,"b":{"c":9007199254740993,"d":[true,null]}}`,
		string(canonicalBody([]byte(` {"b": {"d": [true, null], "c": 9007199254740993}, "a": 1} `))))
	require.Equal(t, "r\xff", string(canonicalBody([]byte("\xff"))), "invalid UTF-8 is kept raw")
}
