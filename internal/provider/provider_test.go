package provider

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/digitalocean/godo"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"golang.org/x/oauth2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	corev1listers "k8s.io/client-go/listers/core/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"

	"github.com/ethpandaops/do-droplet-autoscaler/internal/config"
	"github.com/ethpandaops/do-droplet-autoscaler/internal/fakedo"
	"github.com/ethpandaops/do-droplet-autoscaler/internal/protos"
)

type harness struct {
	p     *Provider
	do    *fakedo.Server
	kube  *fake.Clientset
	nodes cache.Indexer
	clock time.Time
}

func testConfig() *config.Config {
	return &config.Config{
		ClusterID:            "c1",
		NamePrefix:           "demo",
		Region:               "zz1",
		VPCUUID:              "vpc-1",
		Image:                "12345",
		Tags:                 []string{"team:example"},
		UserData:             `{"pool":{{ json .Pool.Name }},"labels":{{ json .Pool.Labels }},"region":{{ json .Region }}}`,
		JoinTimeout:          metav1.Duration{Duration: 15 * time.Minute},
		MaxDeletesPerHour:    20,
		RefreshInterval:      metav1.Duration{Duration: 30 * time.Second},
		APIRequestsPerMinute: 6000,
		Pools: []config.Pool{
			{Name: "workers", Size: "s-2vcpu-4gb", MinNodes: 0, MaxNodes: 12, Image: "12345", Labels: map[string]string{"example.com/pool": "workers"}},
			{Name: "big", Size: "m-2vcpu-16gb", MaxNodes: 3, Image: "custom-slug"},
		},
	}
}

func newHarness(t *testing.T, cfg *config.Config) *harness {
	t.Helper()
	do := fakedo.New(
		godo.Size{Slug: "s-2vcpu-4gb", Vcpus: 2, Memory: 4096, Disk: 80},
		godo.Size{Slug: "m-2vcpu-16gb", Vcpus: 2, Memory: 16384, Disk: 50},
	)
	server := httptest.NewServer(do)
	t.Cleanup(server.Close)

	httpClient := oauth2.NewClient(context.Background(), oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "test"}))
	client, err := godo.New(httpClient, godo.SetBaseURL(server.URL+"/"))
	if err != nil {
		t.Fatal(err)
	}

	h := &harness{do: do, kube: fake.NewClientset(), nodes: cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{}), clock: time.Now()}
	h.p, err = New(cfg, client, h.kube, corev1listers.NewNodeLister(h.nodes), "kube-system", "record", prometheus.NewRegistry(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	h.p.now = func() time.Time { return h.clock }

	return h
}

func (h *harness) scaleUp(t *testing.T, pool string, delta int) []godo.Droplet {
	t.Helper()
	before := h.do.Droplets()
	if _, err := h.p.NodeGroupIncreaseSize(context.Background(), &protos.NodeGroupIncreaseSizeRequest{Id: pool, Delta: int32(delta)}); err != nil {
		t.Fatalf("increase %s by %d: %v", pool, delta, err)
	}

	return slices.DeleteFunc(h.do.Droplets(), func(d godo.Droplet) bool {
		return slices.ContainsFunc(before, func(b godo.Droplet) bool { return b.ID == d.ID })
	})
}

func (h *harness) join(t *testing.T, droplets ...godo.Droplet) {
	t.Helper()
	for _, d := range droplets {
		if err := h.nodes.Add(&corev1.Node{Name: d.Name, Spec: corev1.NodeSpec{ProviderID: ProviderID(d.ID)}}); err != nil {
			t.Fatal(err)
		}
	}
}

func (h *harness) deleteNodes(droplets ...godo.Droplet) error {
	req := &protos.NodeGroupDeleteNodesRequest{Id: "workers"}
	for _, d := range droplets {
		req.Nodes = append(req.Nodes, &protos.ExternalGrpcNode{ProviderID: ProviderID(d.ID), Name: d.Name})
	}
	_, err := h.p.NodeGroupDeleteNodes(context.Background(), req)

	return err
}

func (h *harness) exists(id int) bool {
	return slices.ContainsFunc(h.do.Droplets(), func(d godo.Droplet) bool { return d.ID == id })
}

func (h *harness) targetSize(t *testing.T, pool string) int32 {
	t.Helper()
	res, err := h.p.NodeGroupTargetSize(context.Background(), &protos.NodeGroupTargetSizeRequest{Id: pool})
	if err != nil {
		t.Fatal(err)
	}

	return res.GetTargetSize()
}

func TestScaleUpCreatesTaggedRecordedDropletsInBatches(t *testing.T) {
	h := newHarness(t, testConfig())

	created := h.scaleUp(t, "workers", 12)

	if n := countOf(h.do.Requests(), "POST /v2/droplets"); n != 2 {
		t.Fatalf("create requests = %d, want 2 batches for 12 droplets", n)
	}
	if len(created) != 12 {
		t.Fatalf("created %d droplets, want 12", len(created))
	}
	cm, err := h.kube.CoreV1().ConfigMaps("kube-system").Get(context.Background(), "record", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	wantTags := []string{"do-droplet-autoscaler:c1", "do-droplet-autoscaler-pool:workers", "team:example"}
	for _, d := range created {
		if !strings.HasPrefix(d.Name, "demo-workers-") || len(d.Name) != len("demo-workers-")+8 {
			t.Errorf("name %q does not follow <prefix>-<pool>-<8 hex>", d.Name)
		}
		if !slices.Equal(d.Tags, wantTags) || d.Region.Slug != "zz1" || d.VPCUUID != "vpc-1" || d.SizeSlug != "s-2vcpu-4gb" || d.Image.ID != 12345 {
			t.Errorf("droplet %s created with tags %v region %s vpc %s size %s image %d", d.Name, d.Tags, d.Region.Slug, d.VPCUUID, d.SizeSlug, d.Image.ID)
		}
		if got, want := h.do.UserData(d.ID), `{"pool":"workers","labels":{"example.com/pool":"workers"},"region":"zz1"}`; got != want {
			t.Errorf("user data = %s, want %s", got, want)
		}
		if cm.Data[d.Name] == "" {
			t.Errorf("droplet %s missing from the creation record", d.Name)
		}
	}
	if got := h.targetSize(t, "workers"); got != 12 {
		t.Fatalf("target size = %d, want 12", got)
	}

	_, err = h.p.NodeGroupIncreaseSize(context.Background(), &protos.NodeGroupIncreaseSizeRequest{Id: "workers", Delta: 1})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("increase beyond max_nodes: err = %v, want InvalidArgument", err)
	}

	if big := h.scaleUp(t, "big", 1); big[0].Image.Slug != "custom-slug" {
		t.Fatalf("image = %+v, want slug custom-slug", big[0].Image)
	}
}

func TestScaleUpCreatesNothingWhenTheRecordCannotBeWritten(t *testing.T) {
	h := newHarness(t, testConfig())
	h.kube.PrependReactor("*", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver unavailable")
	})

	_, err := h.p.NodeGroupIncreaseSize(context.Background(), &protos.NodeGroupIncreaseSizeRequest{Id: "workers", Delta: 2})

	if err == nil || len(h.do.Droplets()) != 0 {
		t.Fatalf("err = %v, droplets = %d; want an error and no droplets", err, len(h.do.Droplets()))
	}
}

func TestDeleteRefusesDropletsItDidNotCreate(t *testing.T) {
	h := newHarness(t, testConfig())
	legit := h.scaleUp(t, "workers", 2)
	h.join(t, legit[0])
	owner, pool := "do-droplet-autoscaler:c1", "do-droplet-autoscaler-pool:workers"

	cases := []struct {
		name    string
		droplet godo.Droplet
		reason  string
	}{
		{"no ownership tag", h.do.Add(godo.Droplet{Name: "demo-workers-0000beef", Tags: []string{pool}}), "owner_tag"},
		{"another cluster", h.do.Add(godo.Droplet{Name: "demo-workers-0000c0de", Tags: []string{"do-droplet-autoscaler:c2", pool}}), "owner_tag"},
		{"another pool", h.do.Add(godo.Droplet{Name: "demo-big-0000f00d", Tags: []string{owner, "do-droplet-autoscaler-pool:big"}}), "pool_tag"},
		{"foreign name", h.do.Add(godo.Droplet{Name: "bootnode-1", Tags: []string{owner, pool}}), "name"},
		{"name without the random suffix", h.do.Add(godo.Droplet{Name: "demo-workers-beef", Tags: []string{owner, pool}}), "name"},
		{"not in the creation record", h.do.Add(godo.Droplet{Name: "demo-workers-0badf00d", Tags: []string{owner, pool}}), "unrecorded"},
		{"never joined", legit[1], "unregistered"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.reason != "unregistered" {
				h.join(t, tc.droplet)
			}

			err := h.deleteNodes(tc.droplet)

			if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("err = %v, want FailedPrecondition naming %s", err, tc.reason)
			}
			if !h.exists(tc.droplet.ID) {
				t.Fatal("droplet was deleted")
			}
			if got := testutil.ToFloat64(h.p.metrics.refused.WithLabelValues("workers", tc.reason)); got < 1 {
				t.Fatalf("refused_deletes_total{reason=%s} = %v", tc.reason, got)
			}
		})
	}

	if err := h.deleteNodes(legit[0], cases[5].droplet); err == nil || !h.exists(legit[0].ID) {
		t.Fatalf("mixed request: err = %v, legit droplet exists = %v; want the whole request refused", err, h.exists(legit[0].ID))
	}

	if err := h.deleteNodes(legit[0]); err != nil {
		t.Fatal(err)
	}
	if h.exists(legit[0].ID) || len(h.do.Droplets()) != len(cases) {
		t.Fatalf("want exactly droplet %d deleted, have %v", legit[0].ID, h.do.Droplets())
	}
	if countOf(h.do.Requests(), "DELETE /v2/droplets/{id}") != 1 {
		t.Fatalf("delete requests = %d, want 1", countOf(h.do.Requests(), "DELETE /v2/droplets/{id}"))
	}

	h.p.cfg.DeleteUnregistered = true
	if err := h.deleteNodes(legit[1]); err != nil || h.exists(legit[1].ID) {
		t.Fatalf("delete_unregistered: err = %v, exists = %v", err, h.exists(legit[1].ID))
	}
}

func TestDeleteStopsAtTheHourlyLimit(t *testing.T) {
	cfg := testConfig()
	cfg.MaxDeletesPerHour = 2
	h := newHarness(t, cfg)
	droplets := h.scaleUp(t, "workers", 4)
	h.join(t, droplets...)

	if err := h.deleteNodes(droplets[0]); err != nil {
		t.Fatal(err)
	}
	h.clock = h.clock.Add(30 * time.Minute)
	if err := h.deleteNodes(droplets[1]); err != nil {
		t.Fatal(err)
	}

	err := h.deleteNodes(droplets[2])
	if status.Code(err) != codes.FailedPrecondition || !h.exists(droplets[2].ID) {
		t.Fatalf("third delete within the hour: err = %v, exists = %v", err, h.exists(droplets[2].ID))
	}
	if got := testutil.ToFloat64(h.p.metrics.refused.WithLabelValues("workers", "rate_limit")); got != 1 {
		t.Fatalf("refused rate_limit = %v, want 1", got)
	}

	h.clock = h.clock.Add(31 * time.Minute)
	if err := h.deleteNodes(droplets[2]); err != nil {
		t.Fatalf("after the first delete left the window: %v", err)
	}
}

func TestRefreshManagesOnlyItsOwnDropletsAndReportsSuspects(t *testing.T) {
	h := newHarness(t, testConfig())
	if _, err := h.p.Refresh(context.Background(), &protos.RefreshRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("Refresh before the first listing: err = %v, want Unavailable", err)
	}

	joined := h.scaleUp(t, "workers", 1)[0]
	h.join(t, joined)
	late := h.scaleUp(t, "workers", 1)[0]
	owner, pool := "do-droplet-autoscaler:c1", "do-droplet-autoscaler-pool:workers"
	unrecorded := h.do.Add(godo.Droplet{Name: "demo-workers-0badf00d", Tags: []string{owner, pool}})
	h.join(t, unrecorded)
	h.do.Add(godo.Droplet{Name: "demo-gone-00000001", Tags: []string{owner, "do-droplet-autoscaler-pool:gone"}})
	h.do.Add(godo.Droplet{Name: "unrelated", Tags: []string{"team:example"}})
	if err := h.p.record.update(context.Background(), func(m map[string]string) {
		m["demo-workers-deadbeef"] = h.clock.Add(-time.Hour).Format(time.RFC3339)
		m["demo-workers-feedf00d"] = h.clock.Format(time.RFC3339)
	}); err != nil {
		t.Fatal(err)
	}
	h.clock = h.clock.Add(16 * time.Minute)

	if err := h.p.refresh(context.Background()); err != nil {
		t.Fatal(err)
	}

	if _, err := h.p.Refresh(context.Background(), &protos.RefreshRequest{}); err != nil {
		t.Fatalf("Refresh after listing: %v", err)
	}
	if got := h.targetSize(t, "workers"); got != 2 {
		t.Fatalf("target size = %d, want 2 (joined and late)", got)
	}
	for reason, want := range map[string]float64{"unregistered": 1, "unrecorded": 1} {
		if got := testutil.ToFloat64(h.p.metrics.suspects.WithLabelValues("workers", reason)); got != want {
			t.Errorf("suspect_droplets{workers,%s} = %v, want %v", reason, got, want)
		}
	}
	if got := testutil.ToFloat64(h.p.metrics.suspects.WithLabelValues("gone", "unknown_pool")); got != 1 {
		t.Errorf("suspect_droplets{gone,unknown_pool} = %v, want 1", got)
	}

	for _, tc := range []struct {
		droplet godo.Droplet
		want    string
	}{{joined, "workers"}, {late, "workers"}, {unrecorded, ""}} {
		res, err := h.p.NodeGroupForNode(context.Background(), &protos.NodeGroupForNodeRequest{Node: &protos.ExternalGrpcNode{ProviderID: ProviderID(tc.droplet.ID)}})
		if err != nil || res.GetNodeGroup().GetId() != tc.want {
			t.Errorf("NodeGroupForNode(%s) = %q, %v; want %q", tc.droplet.Name, res.GetNodeGroup().GetId(), err, tc.want)
		}
	}

	recorded, err := h.p.record.load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := recorded["demo-workers-deadbeef"]; ok {
		t.Error("stale record entry was not pruned")
	}
	if _, ok := recorded[late.Name]; !ok {
		t.Error("record entry of a live droplet was pruned")
	}
}

func TestTemplateNodeForScaleFromZero(t *testing.T) {
	cfg := testConfig()
	cfg.Pools[1].Labels = map[string]string{"example.com/pool": "big"}
	cfg.Pools[1].Taints = []corev1.Taint{{Key: "example.com/vm", Value: "true", Effect: corev1.TaintEffectNoSchedule}}
	cfg.Pools[1].ExtendedResources = corev1.ResourceList{"example.com/vm": resource.MustParse("1")}
	cfg.Pools[1].Reserved = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")}
	h := newHarness(t, cfg)

	res, err := h.p.NodeGroupTemplateNodeInfo(context.Background(), &protos.NodeGroupTemplateNodeInfoRequest{Id: "big"})
	if err != nil {
		t.Fatal(err)
	}
	var node corev1.Node
	if err := node.Unmarshal(res.GetNodeBytes()); err != nil {
		t.Fatal(err)
	}

	quantities := map[string]resource.Quantity{
		"capacity cpu":          node.Status.Capacity[corev1.ResourceCPU],
		"capacity memory":       node.Status.Capacity[corev1.ResourceMemory],
		"allocatable memory":    node.Status.Allocatable[corev1.ResourceMemory],
		"allocatable vm":        node.Status.Allocatable["example.com/vm"],
		"allocatable disk":      node.Status.Allocatable[corev1.ResourceEphemeralStorage],
		"allocatable cpu":       node.Status.Allocatable[corev1.ResourceCPU],
		"allocatable pod slots": node.Status.Allocatable[corev1.ResourcePods],
	}
	want := map[string]string{
		"capacity cpu": "2", "capacity memory": "16Gi", "allocatable memory": "15Gi", "allocatable vm": "1",
		"allocatable disk": "50Gi", "allocatable cpu": "2", "allocatable pod slots": "110",
	}
	for name, q := range quantities {
		if q.Cmp(resource.MustParse(want[name])) != 0 {
			t.Errorf("%s = %s, want %s", name, q.String(), want[name])
		}
	}
	if node.Labels["example.com/pool"] != "big" || node.Labels[corev1.LabelInstanceTypeStable] != "m-2vcpu-16gb" || node.Labels[corev1.LabelTopologyRegion] != "zz1" {
		t.Errorf("labels = %v", node.Labels)
	}
	if len(node.Spec.Taints) != 1 || node.Spec.Taints[0].Key != "example.com/vm" {
		t.Errorf("taints = %v", node.Spec.Taints)
	}

	if _, err := h.p.NodeGroupTemplateNodeInfo(context.Background(), &protos.NodeGroupTemplateNodeInfoRequest{Id: "workers"}); err != nil {
		t.Fatal(err)
	}
	if n := countOf(h.do.Requests(), "GET /v2/sizes"); n != 1 {
		t.Fatalf("size list requests = %d, want 1 cached listing", n)
	}
}

func countOf(requests []string, route string) int {
	return len(slices.DeleteFunc(slices.Clone(requests), func(r string) bool { return r != route }))
}
