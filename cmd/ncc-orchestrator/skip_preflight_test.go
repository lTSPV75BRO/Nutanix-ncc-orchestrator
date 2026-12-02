package main

import (
	"testing"

	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

// The Kubernetes config sets runner.execution.skip-preflight-check: true. Runs
// the API server starts do not pass the flag, so the config value must count,
// or preflight fails and the run exits with code 2.
func TestSkipPreflightFromConfig(t *testing.T) {
	cases := []struct {
		name   string
		config map[string]interface{}
		flag   string // "" = flag not set
		want   bool
	}{
		{name: "default", want: false},
		{name: "nested config", config: map[string]interface{}{"schema-version": 1, "runner.execution.skip-preflight-check": true}, want: true},
		{name: "flat config", config: map[string]interface{}{"skip-preflight-check": true}, want: true},
		{name: "flag wins over config", config: map[string]interface{}{"skip-preflight-check": true}, flag: "false", want: false},
		{name: "flag alone", flag: "true", want: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			viper.Reset()
			defer viper.Reset()
			fs := pflag.NewFlagSet("t", pflag.ContinueOnError)
			fs.Bool("skip-preflight-check", false, "")
			if err := viper.BindPFlag("skip-preflight-check", fs.Lookup("skip-preflight-check")); err != nil {
				t.Fatal(err)
			}
			if tc.flag != "" {
				if err := fs.Set("skip-preflight-check", tc.flag); err != nil {
					t.Fatal(err)
				}
			}
			for k, v := range tc.config {
				viper.SetDefault(k, v) // below a set flag, like a config file value
			}
			normalizeCanonicalConfig()
			if got := skipPreflightRequested(); got != tc.want {
				t.Fatalf("skipPreflightRequested() = %v, want %v", got, tc.want)
			}
		})
	}
}
