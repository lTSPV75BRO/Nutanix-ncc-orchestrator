package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/viper"
)

func TestLoadDiscoveryConfigFileNormalizesCanonicalCredentials(t *testing.T) {
	viper.Reset()
	t.Cleanup(viper.Reset)

	path := filepath.Join(t.TempDir(), "config.yaml")
	config := `schema-version: 1
runner:
  targets:
    prism-central-url: https://pc.example.test:9440
  credentials:
    username: pc-admin
    password: test-password
`
	if err := os.WriteFile(path, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := loadDiscoveryConfigFile(path); err != nil {
		t.Fatal(err)
	}
	if got := viper.GetString("username"); got != "pc-admin" {
		t.Fatalf("username = %q, want canonical credential", got)
	}
	if got := viper.GetString("password"); got != "test-password" {
		t.Fatalf("password was not normalized from runner.credentials")
	}
	if got := viper.GetString("prism-central-url"); got != "https://pc.example.test:9440" {
		t.Fatalf("prism-central-url = %q, want canonical target", got)
	}
}
