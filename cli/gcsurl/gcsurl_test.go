package gcsurl

import "testing"

func TestParse(t *testing.T) {
	tests := []struct {
		in         string
		bucket     string
		key        string
		generation int64
		wantErr    bool
	}{
		{in: "gs://b/o", bucket: "b", key: "o"},
		{in: "gs://b/dir/o.txt", bucket: "b", key: "dir/o.txt"},
		{in: "gs://b", bucket: "b", key: ""},
		{in: "gs://b/", bucket: "b", key: ""},
		{in: "gs://b/o#1712345678901234", bucket: "b", key: "o", generation: 1712345678901234},
		{in: "gs://b/dir/o.txt#42", bucket: "b", key: "dir/o.txt", generation: 42},
		// Percent-decoding: a literal '#', '%', '?' or space in a key is encoded.
		{in: "gs://b/x%23123#7", bucket: "b", key: "x#123", generation: 7},
		{in: "gs://b/50%25%20off.txt", bucket: "b", key: "50% off.txt"},
		{in: "gs://b/q%3Fa=1", bucket: "b", key: "q?a=1"},
		{in: "gs://b/a%2Fb", bucket: "b", key: "a/b"},
		{in: "gs://b/caf%C3%A9", bucket: "b", key: "café"},
		// Unencoded characters that need no escaping are accepted as is.
		{in: "gs://b/a b+c?d", bucket: "b", key: "a b+c?d"},
		// '#' always starts the generation, which must be a positive integer.
		{in: "gs://b/o#v2", wantErr: true},
		{in: "gs://b/o#", wantErr: true},
		{in: "gs://b/o#0", wantErr: true},
		{in: "gs://b/o#-1", wantErr: true},
		{in: "gs://b/o#+1", wantErr: true},
		{in: "gs://b/o#1#2", wantErr: true},
		{in: "gs://b/o#99999999999999999999", wantErr: true},
		// Malformed escapes and a stray literal '%' are rejected.
		{in: "gs://b/50%", wantErr: true},
		{in: "gs://b/%zz", wantErr: true},
		{in: "gs:///o", wantErr: true},
		{in: "s3://b/o", wantErr: true},
		{in: "b/o", wantErr: true},
	}
	for _, tt := range tests {
		bucket, key, generation, err := Parse(tt.in)
		if tt.wantErr {
			if err == nil {
				t.Errorf("Parse(%q): want error, got (%q, %q, %d)", tt.in, bucket, key, generation)
			}
			continue
		}
		if err != nil {
			t.Errorf("Parse(%q): unexpected error: %v", tt.in, err)
			continue
		}
		if bucket != tt.bucket || key != tt.key || generation != tt.generation {
			t.Errorf("Parse(%q) = (%q, %q, %d), want (%q, %q, %d)", tt.in, bucket, key, generation, tt.bucket, tt.key, tt.generation)
		}
	}
}

func TestParseObjectAndNoGeneration(t *testing.T) {
	if _, _, _, err := ParseObject("gs://b/"); err == nil {
		t.Error("ParseObject(gs://b/): want error for empty key")
	}
	if _, _, g, err := ParseObject("gs://b/o#5"); err != nil || g != 5 {
		t.Errorf("ParseObject(gs://b/o#5) = %d, %v", g, err)
	}
	if _, _, err := ParseNoGeneration("gs://b/o#5"); err == nil {
		t.Error("ParseNoGeneration(gs://b/o#5): want error")
	}
	if _, k, err := ParseNoGeneration("gs://b/prefix/"); err != nil || k != "prefix/" {
		t.Errorf("ParseNoGeneration(gs://b/prefix/) = %q, %v", k, err)
	}
}

func TestFormatRoundTrip(t *testing.T) {
	keys := []string{
		"o", "dir/o.txt", "x#123", "50% off.txt", "q?a=1", "a b", "café/日本",
		"tab\there", "new\nline", "plus+and=eq", "~user/@home:1", "%", "#", "%23",
	}
	for _, key := range keys {
		for _, gen := range []int64{0, 9} {
			u := FormatGeneration("bucket", key, gen)
			b, k, g, err := Parse(u)
			if err != nil || b != "bucket" || k != key || g != gen {
				t.Errorf("round trip of key %q gen %d via %q: got (%q, %q, %d, %v)", key, gen, u, b, k, g, err)
			}
		}
	}
	if got := Format("b", "dir/plain-name_1.txt"); got != "gs://b/dir/plain-name_1.txt" {
		t.Errorf("ordinary key should not be escaped, got %q", got)
	}
	if got := Format("b", "x#1 50%?"); got != "gs://b/x%231%2050%25%3F" {
		t.Errorf("Format escaping: got %q", got)
	}
}

func TestJoin(t *testing.T) {
	for _, tt := range []struct{ base, rel, want string }{
		{"gs://b/out", "a b.txt", "gs://b/out/a%20b.txt"},
		{"gs://b/out/", "sub/x#1", "gs://b/out/sub/x%231"},
		{"gs://b/my%20job/0", "stdout.txt", "gs://b/my%20job/0/stdout.txt"},
	} {
		if got := Join(tt.base, tt.rel); got != tt.want {
			t.Errorf("Join(%q, %q) = %q, want %q", tt.base, tt.rel, got, tt.want)
		}
	}
	// The joined URL decodes to the base key plus the raw suffix.
	if _, k, _, _ := Parse(Join("gs://b/my%20job", "a%b")); k != "my job/a%b" {
		t.Errorf("Join decode: got %q", k)
	}
}
