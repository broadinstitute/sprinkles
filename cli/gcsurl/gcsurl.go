// Package gcsurl converts between GCS (bucket, object key, generation) triples
// and their "gs://bucket/key[#generation]" URL form.
//
// The key part of the URL is percent-encoded, as in a URL path: any byte of
// the object key outside the unreserved/sub-delim set below is written as
// %XX. GCS allows almost any character in an object name, including '#', '?',
// '%' and spaces, so without encoding a URL can't say unambiguously which key
// it names. Encoded, a literal '#' in a key is "%23", so a bare '#' always
// starts the optional generation suffix.
//
// Every component that turns a URL into a key (Parse) or a key into a URL
// (Format, Join) must go through this package, so that a key round-trips
// unchanged however it is spelled.
package gcsurl

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

const scheme = "gs://"

// Parse splits a "gs://bucket/key[#generation]" URL into its bucket, decoded
// object key and generation (0 when absent). key may be empty, e.g. for
// "gs://bucket" or "gs://bucket/" naming a bucket root or prefix.
//
// The key is percent-decoded (url.PathUnescape), so a malformed escape such
// as "%zz", or a literal '%' that isn't part of an escape, is an error. The
// generation, if present, must be a positive decimal integer.
func Parse(u string) (bucket, key string, generation int64, err error) {
	if !strings.HasPrefix(u, scheme) {
		return "", "", 0, fmt.Errorf("invalid GCS URL %q: must start with %s", u, scheme)
	}
	rest := strings.TrimPrefix(u, scheme)
	if path, frag, ok := strings.Cut(rest, "#"); ok {
		rest = path
		generation, err = strconv.ParseInt(frag, 10, 64)
		if err != nil || generation <= 0 || strings.TrimLeft(frag, "0123456789") != "" {
			return "", "", 0, fmt.Errorf("invalid GCS URL %q: %q after '#' is not a generation (a positive integer); write a literal '#' in an object key as %%23", u, frag)
		}
	}
	bucket, rawKey, _ := strings.Cut(rest, "/")
	if bucket == "" {
		return "", "", 0, fmt.Errorf("invalid GCS URL %q: missing bucket", u)
	}
	key, err = url.PathUnescape(rawKey)
	if err != nil {
		return "", "", 0, fmt.Errorf("invalid GCS URL %q: object key is not validly percent-encoded (write a literal '%%' as %%25): %w", u, err)
	}
	return bucket, key, generation, nil
}

// ParseObject is Parse for a URL that must name an object: the key must be
// non-empty. A generation is allowed (reads may pin one).
func ParseObject(u string) (bucket, key string, generation int64, err error) {
	bucket, key, generation, err = Parse(u)
	if err != nil {
		return "", "", 0, err
	}
	if key == "" {
		return "", "", 0, fmt.Errorf("invalid GCS URL %q: must name an object (gs://<bucket>/<key>)", u)
	}
	return bucket, key, generation, nil
}

// ParseNoGeneration is Parse for a URL that is written to or used as a
// prefix (result paths, log paths, staging prefixes), where a pinned
// generation is meaningless: a write always creates a new generation.
func ParseNoGeneration(u string) (bucket, key string, err error) {
	bucket, key, generation, err := Parse(u)
	if err != nil {
		return "", "", err
	}
	if generation != 0 {
		return "", "", fmt.Errorf("invalid GCS URL %q: a generation (#%d) can't be used here, only when reading an object", u, generation)
	}
	return bucket, key, nil
}

// Format returns the gs:// URL for an object key, with no generation.
func Format(bucket, key string) string {
	return scheme + bucket + "/" + EscapeKey(key)
}

// FormatGeneration returns the gs:// URL for one generation of an object.
// generation 0 means none.
func FormatGeneration(bucket, key string, generation int64) string {
	u := Format(bucket, key)
	if generation != 0 {
		u += "#" + strconv.FormatInt(generation, 10)
	}
	return u
}

// Join appends the raw (unencoded) key suffix rel to base, an already
// encoded gs:// URL prefix such as a task's result path: Join("gs://b/out",
// "a b.txt") is "gs://b/out/a%20b.txt". A trailing '/' on base is not
// doubled. base must not carry a generation.
func Join(base, rel string) string {
	return strings.TrimSuffix(base, "/") + "/" + EscapeKey(rel)
}

// EscapeKey percent-encodes an object key for use in a gs:// URL. '/' and
// the RFC 3986 unreserved and sub-delim characters (plus ':' and '@') are
// left as is, so ordinary keys read naturally; every other byte, notably
// '%', '#', '?', space and non-ASCII bytes, becomes %XX.
func EscapeKey(key string) string {
	n := 0
	for i := 0; i < len(key); i++ {
		if !keepByte(key[i]) {
			n++
		}
	}
	if n == 0 {
		return key
	}
	const hex = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(len(key) + 2*n)
	for i := 0; i < len(key); i++ {
		c := key[i]
		if keepByte(c) {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(hex[c>>4])
		b.WriteByte(hex[c&15])
	}
	return b.String()
}

func keepByte(c byte) bool {
	switch {
	case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9':
		return true
	}
	switch c {
	case '/', '-', '.', '_', '~', // unreserved, plus the path separator
		'!', '$', '&', '\'', '(', ')', '*', '+', ',', ';', '=', ':', '@': // sub-delims and pchar extras
		return true
	}
	return false
}
