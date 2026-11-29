package idempotency

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"unicode/utf8"
)

// Fingerprint is the request_hash of DESIGN §8: SHA-256 over the method, the
// path and the canonical JSON body. Two requests with the same key must have
// the same fingerprint, or the second gets key_reused.
func Fingerprint(method, path string, body []byte) []byte {
	h := sha256.New()
	_, _ = io.WriteString(h, method)
	_, _ = h.Write([]byte{'\n'})
	_, _ = io.WriteString(h, path)
	_, _ = h.Write([]byte{'\n'})
	_, _ = h.Write(canonicalBody(body))
	return h.Sum(nil)
}

// canonicalBody returns body in canonical JSON: object keys sorted, no
// insignificant whitespace, numbers kept as their literal text (decoded with
// UseNumber, never through float64, so large amounts cannot collide). An
// empty body is the same as {} (DESIGN §9 treats them alike). A body that
// is not exactly one valid UTF-8 JSON value is used as raw bytes behind a
// distinct prefix; the handler rejects it with validation_failed.
func canonicalBody(body []byte) []byte {
	if len(bytes.TrimSpace(body)) == 0 {
		return []byte("j{}")
	}
	raw := append([]byte("r"), body...)
	if !utf8.Valid(body) {
		return raw
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return raw
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return raw
	}
	out, err := json.Marshal(v)
	if err != nil {
		return raw
	}
	return append([]byte("j"), out...)
}
