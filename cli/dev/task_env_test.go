package dev

import (
	"testing"

	"github.com/broadinstitute/sprinkles"
)

func TestValidateTaskEnv(t *testing.T) {
	cases := []struct {
		name    string
		env     []sprinkles.EnvVar
		wantErr bool
	}{
		{"empty", nil, false},
		{"valid", []sprinkles.EnvVar{{Name: "FOO", Value: "1"}, {Name: "_bar2", Value: ""}}, false},
		{"value with equals and spaces", []sprinkles.EnvVar{{Name: "X", Value: "a=b c"}}, false},
		{"empty name", []sprinkles.EnvVar{{Name: "", Value: "1"}}, true},
		{"leading digit", []sprinkles.EnvVar{{Name: "1FOO", Value: "1"}}, true},
		{"equals in name", []sprinkles.EnvVar{{Name: "A=B", Value: "1"}}, true},
		{"duplicate", []sprinkles.EnvVar{{Name: "A", Value: "1"}, {Name: "A", Value: "2"}}, true},
		{"NUL in value", []sprinkles.EnvVar{{Name: "A", Value: "x\x00y"}}, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			msg := validateTaskEnv(c.env)
			if (msg != "") != c.wantErr {
				t.Errorf("validateTaskEnv(%v) = %q, wantErr %v", c.env, msg, c.wantErr)
			}
		})
	}
}
