package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const valid = `
cluster_id: c1
region: zz1
vpc_uuid: vpc-1
image: "12345"
pools:
  - name: workers
    size: s-2vcpu-4gb
    min_nodes: 1
    max_nodes: 5
  - name: vms
    size: m-2vcpu-16gb
    max_nodes: 2
    image: other-image
    taints:
      - {key: example.com/vm, value: "true", effect: NoSchedule}
    extended_resources:
      example.com/vm: 1
`

func load(t *testing.T, content string) (*Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	return Load(path)
}

func TestLoadAppliesDefaults(t *testing.T) {
	cfg, err := load(t, valid)
	if err != nil {
		t.Fatal(err)
	}

	if cfg.NamePrefix != "c1" || cfg.JoinTimeout.Duration != 15*time.Minute || cfg.MaxDeletesPerHour != 20 || cfg.APIRequestsPerMinute != 120 {
		t.Errorf("defaults not applied: %+v", cfg)
	}
	if cfg.Pool("workers").Image != "12345" || cfg.Pool("vms").Image != "other-image" {
		t.Errorf("pool images = %q, %q", cfg.Pool("workers").Image, cfg.Pool("vms").Image)
	}
	if q := cfg.Pool("vms").ExtendedResources["example.com/vm"]; q.Value() != 1 {
		t.Errorf("extended resource = %s", q.String())
	}
}

func TestLoadRejectsInvalidConfig(t *testing.T) {
	cases := map[string]struct{ old, new, want string }{
		"unknown field":      {"region: zz1", "region: zz1\nregoin: typo", "unknown field"},
		"tag-unsafe cluster": {"cluster_id: c1", "cluster_id: c1/x", "cluster_id"},
		"min above max":      {"min_nodes: 1", "min_nodes: 9", "min_nodes"},
		"duplicate pool":     {"name: vms", "name: workers", "defined twice"},
		"uppercase pool":     {"name: vms", "name: VMs", "DNS label"},
		"name too long":      {"cluster_id: c1", "cluster_id: " + strings.Repeat("c", 50), "63 characters"},
		"bad taint effect":   {"effect: NoSchedule", "effect: Never", "taint"},
		"missing vpc":        {"vpc_uuid: vpc-1", "", "vpc_uuid"},
		"core resource":      {"example.com/vm: 1", "memory: 1Gi", "extended resource"},
		"negative reserve":   {"max_nodes: 2", "max_nodes: 2\n    reserved: {memory: -1Gi}", "negative"},
		"over DO API limit":  {"region: zz1", "region: zz1\napi_requests_per_minute: 300", "api_requests_per_minute"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := load(t, strings.Replace(valid, tc.old, tc.new, 1))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want it to mention %q", err, tc.want)
			}
		})
	}
}

func TestExampleConfigLoads(t *testing.T) {
	if _, err := Load("../../examples/config.yaml"); err != nil {
		t.Fatal(err)
	}
}
