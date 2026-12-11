package dev

import (
	"testing"

	"github.com/broadinstitute/sprinkles"
	"github.com/stretchr/testify/require"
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

func TestValidateResultPatterns(t *testing.T) {
	require.Equal(t, "", validateResultPatterns("", nil, nil))
	require.Equal(t, "", validateResultPatterns("task 1: ", []string{"**/*"}, []string{"src/**"}))
	require.Contains(t, validateResultPatterns("task 1: ", []string{"[bad"}, nil), "task 1: 'resultIncludePatterns'")
	require.Contains(t, validateResultPatterns("", nil, []string{"[bad"}), "'resultExcludePatterns'")
}

func TestResolveResultPatterns(t *testing.T) {
	def := sprinkles.DefaultResultIncludePatterns
	cases := []struct {
		name             string
		jobInc, jobExc   []string
		taskInc, taskExc []string
		wantInc, wantExc []string
	}{
		{"nothing set defaults to upload everything", nil, nil, nil, nil, def, nil},
		{"job values copied to task", []string{"out/**"}, []string{"**/*.py"}, nil, nil, []string{"out/**"}, []string{"**/*.py"}},
		{"task overrides job independently", []string{"out/**"}, []string{"**/*.py"}, nil, []string{"**/*.log"}, []string{"out/**"}, []string{"**/*.log"}},
		{"task can clear job excludes", nil, []string{"**/*.py"}, nil, []string{}, def, []string{}},
		{"task include overrides job", []string{"a/**"}, nil, []string{"b/**"}, nil, []string{"b/**"}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			job := &submitJobRequest{ResultIncludePatterns: tc.jobInc, ResultExcludePatterns: tc.jobExc}
			task := submitTaskRequest{ResultIncludePatterns: tc.taskInc, ResultExcludePatterns: tc.taskExc}
			inc, exc := resolveResultPatterns(job, task)
			require.Equal(t, tc.wantInc, inc)
			require.Equal(t, tc.wantExc, exc)
		})
	}
}
