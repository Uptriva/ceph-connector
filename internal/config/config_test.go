package config

import (
	"os"
	"path/filepath"
	"testing"
)

func writeTempConfig(t *testing.T, body string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadValidConfig(t *testing.T) {
	path := writeTempConfig(t, `
ceph:
  url: ceph-mgr.example.com:8443
  username: "uptriva-ro"
  password: "secret"
`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Ceph.URL != "https://ceph-mgr.example.com:8443" {
		t.Fatalf("expected https scheme upgrade, got %q", cfg.Ceph.URL)
	}
	if cfg.Ceph.TimeoutSeconds != 15 {
		t.Fatalf("expected default timeout 15, got %d", cfg.Ceph.TimeoutSeconds)
	}
	if cfg.Update.Repo != "uptriva/ceph-connector" {
		t.Fatalf("expected default update repo, got %q", cfg.Update.Repo)
	}
}

func TestLoadRejectsMissingCredentials(t *testing.T) {
	path := writeTempConfig(t, `
ceph:
  url: https://ceph-mgr.example.com:8443
`)
	if _, err := Load(path); err == nil {
		t.Fatal("expected error for missing credentials")
	}
}

func TestEnvExpansion(t *testing.T) {
	t.Setenv("CEPH_TEST_PASS", "expanded-secret")
	path := writeTempConfig(t, `
ceph:
  url: https://ceph-mgr.example.com:8443
  username: "uptriva-ro"
  password: "$CEPH_TEST_PASS"
`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Ceph.Password != "expanded-secret" {
		t.Fatalf("env expansion failed: %q", cfg.Ceph.Password)
	}
}
