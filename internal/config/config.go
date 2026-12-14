package config

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"
)

const nameSuffixLen = 9

var (
	dnsLabel = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)
	tagValue = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)
)

type Config struct {
	ClusterID            string          `json:"cluster_id"`
	NamePrefix           string          `json:"name_prefix"`
	Region               string          `json:"region"`
	VPCUUID              string          `json:"vpc_uuid"`
	VPCName              string          `json:"vpc_name"`
	Image                string          `json:"image"`
	SSHKeys              []string        `json:"ssh_keys"`
	Tags                 []string        `json:"tags"`
	UserData             string          `json:"user_data"`
	JoinTimeout          metav1.Duration `json:"join_timeout"`
	DeleteUnregistered   bool            `json:"delete_unregistered"`
	MaxDeletesPerHour    int             `json:"max_deletes_per_hour"`
	RefreshInterval      metav1.Duration `json:"refresh_interval"`
	APIRequestsPerMinute int             `json:"api_requests_per_minute"`
	Pools                []Pool          `json:"pools"`
}

type Pool struct {
	Name              string              `json:"name"`
	Size              string              `json:"size"`
	MinNodes          int                 `json:"min_nodes"`
	MaxNodes          int                 `json:"max_nodes"`
	Region            string              `json:"region"`
	VPCUUID           string              `json:"vpc_uuid"`
	VPCName           string              `json:"vpc_name"`
	Image             string              `json:"image"`
	Labels            map[string]string   `json:"labels"`
	Taints            []corev1.Taint      `json:"taints"`
	Tags              []string            `json:"tags"`
	ExtendedResources corev1.ResourceList `json:"extended_resources"`
	Reserved          corev1.ResourceList `json:"reserved"`
}

func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	cfg := Config{
		JoinTimeout:          metav1.Duration{Duration: 15 * time.Minute},
		MaxDeletesPerHour:    20,
		RefreshInterval:      metav1.Duration{Duration: 30 * time.Second},
		APIRequestsPerMinute: 120,
	}
	if err := yaml.UnmarshalStrict(raw, &cfg); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if cfg.NamePrefix == "" {
		cfg.NamePrefix = cfg.ClusterID
	}

	for i := range cfg.Pools {
		pool := &cfg.Pools[i]
		if pool.Image == "" {
			pool.Image = cfg.Image
		}
		if pool.Region == "" {
			pool.Region = cfg.Region
		}
		if pool.Region == cfg.Region && pool.VPCUUID == "" && pool.VPCName == "" {
			pool.VPCUUID, pool.VPCName = cfg.VPCUUID, cfg.VPCName
		}
	}

	return &cfg, cfg.validate()
}

func (c *Config) Pool(name string) *Pool {
	for i := range c.Pools {
		if c.Pools[i].Name == name {
			return &c.Pools[i]
		}
	}

	return nil
}

func (c *Config) validate() error {
	var errs []error
	check := func(ok bool, format string, args ...any) {
		if !ok {
			errs = append(errs, fmt.Errorf(format, args...))
		}
	}

	check(tagValue.MatchString(c.ClusterID), "cluster_id %q must be letters, digits, dashes or underscores", c.ClusterID)
	check(dnsLabel.MatchString(c.NamePrefix), "name_prefix %q must be a lowercase DNS label", c.NamePrefix)
	check(c.VPCUUID == "" || c.VPCName == "", "set vpc_uuid or vpc_name, not both")
	check(c.JoinTimeout.Duration > 0, "join_timeout must be positive")
	check(c.MaxDeletesPerHour > 0, "max_deletes_per_hour must be positive")
	check(c.RefreshInterval.Duration > 0, "refresh_interval must be positive")
	check(c.APIRequestsPerMinute > 0 && c.APIRequestsPerMinute <= 240, "api_requests_per_minute must be 1 to 240, under DigitalOcean's 250")
	check(len(c.Pools) > 0, "at least one pool is required")

	seen := map[string]bool{}
	for _, p := range c.Pools {
		check(dnsLabel.MatchString(p.Name), "pool name %q must be a lowercase DNS label", p.Name)
		check(len(c.NamePrefix)+1+len(p.Name)+nameSuffixLen <= 63, "pool %q: droplet names would exceed 63 characters", p.Name)
		check(!seen[p.Name], "pool %q is defined twice", p.Name)
		check(p.Size != "", "pool %q: size is required", p.Name)
		check(p.Image != "", "pool %q: image is required", p.Name)
		check(p.Region != "", "pool %q: region is required, at the top level or in the pool", p.Name)
		check((p.VPCUUID == "") != (p.VPCName == ""), "pool %q: set one of vpc_uuid or vpc_name; a pool outside the top-level region needs its own", p.Name)
		check(p.MinNodes >= 0 && p.MinNodes <= p.MaxNodes && p.MaxNodes > 0, "pool %q: need 0 <= min_nodes <= max_nodes and max_nodes > 0", p.Name)
		for _, t := range p.Taints {
			check(t.Key != "" && (t.Effect == corev1.TaintEffectNoSchedule || t.Effect == corev1.TaintEffectPreferNoSchedule || t.Effect == corev1.TaintEffectNoExecute),
				"pool %q: taint %q needs a key and an effect of NoSchedule, PreferNoSchedule or NoExecute", p.Name, t.Key)
		}
		for name := range p.ExtendedResources {
			check(strings.Contains(string(name), "/") && !strings.Contains(string(name), "kubernetes.io/"), "pool %q: extended resource %q must be a domain-qualified name outside kubernetes.io", p.Name, name)
		}
		for name, q := range p.Reserved {
			check(q.Sign() >= 0, "pool %q: reserved %s must not be negative", p.Name, name)
		}
		seen[p.Name] = true
	}

	return errors.Join(errs...)
}
