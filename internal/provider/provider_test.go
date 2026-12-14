package provider

import (
	"context"
	"errors"
	"fmt"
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

const (
	owner      = "do-droplet-autoscaler:c1"
	workersTag = "do-droplet-autoscaler-pool:workers"
)

type harness struct {
	p      *Provider
	cfg    *config.Config
	do     *fakedo.Server
	client *godo.Client
	kube   *fake.Clientset
	nodes  cache.Indexer
	clock  time.Time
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
		APIRequestsPerMinute: 120,
		Pools: []config.Pool{
			{Name: "workers", Size: "s-2vcpu-4gb", MaxNodes: 12, Region: "zz1", VPCUUID: "vpc-1", Image: "12345", Labels: map[string]string{"example.com/pool": "workers"}},
			{Name: "big", Size: "m-2vcpu-16gb", MaxNodes: 3, Region: "zz1", VPCUUID: "vpc-1", Image: "custom-slug"},
			{Name: "gpu", Size: "gpu-1x", MaxNodes: 1, Region: "zz1", VPCUUID: "vpc-1", Image: "12345"},
		},
	}
}

func newHarness(t *testing.T, cfg *config.Config) *harness {
	t.Helper()
	do := fakedo.New(
		godo.Size{Slug: "s-2vcpu-4gb", Vcpus: 2, Memory: 4096, Disk: 80, Regions: []string{"zz1", "zz2"}},
		godo.Size{Slug: "m-2vcpu-16gb", Vcpus: 2, Memory: 16384, Disk: 50, Regions: []string{"zz1"}},
		godo.Size{Slug: "gpu-1x", Vcpus: 8, Memory: 65536, Disk: 200, GPUInfo: &godo.GPUInfo{Count: 1}, Regions: []string{"zz1"}},
	)
	do.AddImage(godo.Image{ID: 12345, Regions: []string{"zz1", "zz2"}})
	do.AddImage(godo.Image{ID: 777, Slug: "custom-slug", Regions: []string{"zz1"}})
	do.AddVPC(godo.VPC{ID: "vpc-1", Name: "net", RegionSlug: "zz1"})
	do.AddVPC(godo.VPC{ID: "vpc-2", Name: "net", RegionSlug: "zz2"})
	server := httptest.NewServer(do)
	t.Cleanup(server.Close)

	httpClient := oauth2.NewClient(context.Background(), oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "test"}))
	client, err := godo.New(httpClient, godo.SetBaseURL(server.URL+"/"))
	if err != nil {
		t.Fatal(err)
	}

	h := &harness{cfg: cfg, do: do, client: client, kube: fake.NewClientset(), nodes: cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{}), clock: time.Now()}
	h.restart(t)

	return h
}

func (h *harness) restart(t *testing.T) {
	t.Helper()
	var err error
	h.p, err = New(h.cfg, h.client, h.kube, corev1listers.NewNodeLister(h.nodes), "kube-system", "record", prometheus.NewRegistry(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	h.p.now = func() time.Time { return h.clock }
	h.refresh(t)
}

func (h *harness) refresh(t *testing.T) {
	t.Helper()
	if err := h.p.refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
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

func node(d godo.Droplet, synthetic bool) *protos.ExternalGrpcNode {
	n := &protos.ExternalGrpcNode{ProviderID: ProviderID(d.ID), Name: d.Name}
	if synthetic {
		n.Name = ProviderID(d.ID)
		n.Annotations = map[string]string{fakeNodeReason: "unregistered"}
	}

	return n
}

func (h *harness) delete(nodes ...*protos.ExternalGrpcNode) error {
	_, err := h.p.NodeGroupDeleteNodes(context.Background(), &protos.NodeGroupDeleteNodesRequest{Id: "workers", Nodes: nodes})
	return err
}

func (h *harness) deleteNodes(droplets ...godo.Droplet) error {
	var nodes []*protos.ExternalGrpcNode
	for _, d := range droplets {
		nodes = append(nodes, node(d, false))
	}

	return h.delete(nodes...)
}

func (h *harness) exists(id int) bool {
	return slices.ContainsFunc(h.do.Droplets(), func(d godo.Droplet) bool { return d.ID == id })
}

func (h *harness) targetSize(t *testing.T) int32 {
	t.Helper()
	res, err := h.p.NodeGroupTargetSize(context.Background(), &protos.NodeGroupTargetSizeRequest{Id: "workers"})
	if err != nil {
		t.Fatal(err)
	}

	return res.GetTargetSize()
}

func (h *harness) ledger(t *testing.T) ledger {
	t.Helper()
	_, l, err := h.p.record.get(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	return l
}

func (h *harness) suspects(pool, reason string) float64 {
	return testutil.ToFloat64(h.p.metrics.suspects.WithLabelValues(pool, reason))
}

func (h *harness) refused(reason string) float64 {
	return testutil.ToFloat64(h.p.metrics.refused.WithLabelValues("workers", reason))
}

func wantCode(t *testing.T, err error, code codes.Code, contains string) {
	t.Helper()
	if status.Code(err) != code || !strings.Contains(fmt.Sprint(err), contains) {
		t.Fatalf("err = %v, want %s mentioning %q", err, code, contains)
	}
}

func TestScaleUpCreatesTaggedBoundDropletsInBatches(t *testing.T) {
	h := newHarness(t, testConfig())

	created := h.scaleUp(t, "workers", 12)

	if n := countOf(h.do.Requests(), "POST /v2/droplets"); n != 2 {
		t.Fatalf("create requests = %d, want 2 batches for 12 droplets", n)
	}
	if len(created) != 12 {
		t.Fatalf("created %d droplets, want 12", len(created))
	}
	led := h.ledger(t)
	wantTags := []string{owner, workersTag, "team:example"}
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
		if e := led[d.Name]; e.ID != d.ID || e.Pool != "workers" {
			t.Errorf("record entry for %s = %+v, want bound to id %d", d.Name, e, d.ID)
		}
	}
	if got := h.targetSize(t); got != 12 {
		t.Fatalf("target size = %d, want 12", got)
	}

	_, err := h.p.NodeGroupIncreaseSize(context.Background(), &protos.NodeGroupIncreaseSizeRequest{Id: "workers", Delta: 1})
	wantCode(t, err, codes.InvalidArgument, "max_nodes")

	if big := h.scaleUp(t, "big", 1); big[0].Image.Slug != "custom-slug" {
		t.Fatalf("image = %+v, want slug custom-slug", big[0].Image)
	}
}

func TestScaleUpRefusesWithoutFreshStateOrRecord(t *testing.T) {
	h := newHarness(t, testConfig())
	increase := func() error {
		_, err := h.p.NodeGroupIncreaseSize(context.Background(), &protos.NodeGroupIncreaseSizeRequest{Id: "workers", Delta: 2})
		return err
	}

	h.clock = h.clock.Add(2 * time.Minute)
	wantCode(t, increase(), codes.Unavailable, "stale")
	wantCode(t, h.p.Ready(), codes.Unavailable, "stale")

	h.refresh(t)
	if err := h.p.Ready(); err != nil {
		t.Fatalf("Ready after a refresh = %v, want nil", err)
	}
	h.kube.PrependReactor("*", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver unavailable")
	})
	wantCode(t, increase(), codes.Unavailable, "record")

	_, err := h.p.NodeGroupIncreaseSize(context.Background(), &protos.NodeGroupIncreaseSizeRequest{Id: "gpu", Delta: 1})
	wantCode(t, err, codes.FailedPrecondition, "GPU")

	if n := len(h.do.Droplets()); n != 0 {
		t.Fatalf("created %d droplets", n)
	}
}

func TestAmbiguousCreateLeavesAReportedUndeletableDroplet(t *testing.T) {
	h := newHarness(t, testConfig())
	h.do.Fail("POST /v2/droplets", true)

	_, err := h.p.NodeGroupIncreaseSize(context.Background(), &protos.NodeGroupIncreaseSizeRequest{Id: "workers", Delta: 1})
	if err == nil {
		t.Fatal("increase succeeded although the create response was lost")
	}
	orphan := h.do.Droplets()[0]
	h.do.Heal("POST /v2/droplets")
	h.join(t, orphan)
	h.clock = h.clock.Add(time.Hour)
	h.refresh(t)

	if got := h.targetSize(t); got != 0 {
		t.Fatalf("target size = %d, want 0: an unbound droplet is not managed", got)
	}
	if got := h.suspects("workers", "unbound"); got != 1 {
		t.Fatalf("suspect_droplets{unbound} = %v, want 1", got)
	}
	wantCode(t, h.deleteNodes(orphan), codes.FailedPrecondition, "unbound")
	if _, ok := h.ledger(t)[orphan.Name]; !ok {
		t.Fatal("pending entry of a listed droplet was pruned")
	}

	_, err = h.p.NodeGroupIncreaseSize(context.Background(), &protos.NodeGroupIncreaseSizeRequest{Id: "workers", Delta: 12})
	wantCode(t, err, codes.InvalidArgument, "1 pending")
}

func TestDeleteRefusesDropletsItDidNotCreate(t *testing.T) {
	h := newHarness(t, testConfig())
	legit := h.scaleUp(t, "workers", 3)
	h.join(t, legit[0], legit[2])

	foreign := func(name string, tags ...string) godo.Droplet {
		d := h.do.Add(godo.Droplet{Name: name, Tags: tags})
		h.join(t, d)
		return d
	}
	cases := []struct {
		name   string
		node   *protos.ExternalGrpcNode
		reason string
	}{
		{"no ownership tag", node(foreign("demo-workers-0000beef", workersTag), false), "owner_tag"},
		{"another cluster", node(foreign("demo-workers-0000c0de", "do-droplet-autoscaler:c2", workersTag), false), "owner_tag"},
		{"another pool", node(foreign("demo-big-0000f00d", owner, "do-droplet-autoscaler-pool:big"), false), "pool_tag"},
		{"foreign name", node(foreign("bootnode-1", owner, workersTag), false), "name"},
		{"name without the random suffix", node(foreign("demo-workers-beef", owner, workersTag), false), "name"},
		{"not in the creation record", node(foreign("demo-workers-0badf00d", owner, workersTag), false), "unrecorded"},
		{"same name as one it created", node(h.do.Add(godo.Droplet{Name: legit[0].Name, Tags: []string{owner, workersTag}}), false), "unbound"},
		{"no node registered", node(legit[1], false), "node_mismatch"},
		{"another node's name", &protos.ExternalGrpcNode{ProviderID: ProviderID(legit[0].ID), Name: legit[2].Name}, "node_mismatch"},
		{"never joined, cleanup not allowed", node(legit[1], true), "unregistered"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wantCode(t, h.delete(tc.node), codes.FailedPrecondition, tc.reason)
			if !h.exists(parseProviderID(tc.node.GetProviderID())) {
				t.Fatal("droplet was deleted")
			}
			if h.refused(tc.reason) < 1 {
				t.Fatalf("refused_deletes_total{reason=%s} not counted", tc.reason)
			}
		})
	}

	if err := h.deleteNodes(legit[0], legit[1]); err == nil || !h.exists(legit[0].ID) {
		t.Fatalf("mixed request: err = %v, legit droplet exists = %v; want the whole request refused", err, h.exists(legit[0].ID))
	}
	if err := h.deleteNodes(legit[0]); err != nil {
		t.Fatal(err)
	}
	if h.exists(legit[0].ID) || countOf(h.do.Requests(), "DELETE /v2/droplets/{id}") != 1 {
		t.Fatalf("want exactly droplet %d deleted with one request, have %v", legit[0].ID, h.do.Droplets())
	}

	h.cfg.DeleteUnregistered = true
	wantCode(t, h.delete(node(legit[2], true)), codes.FailedPrecondition, "registered")
	if err := h.delete(node(legit[1], true)); err != nil || h.exists(legit[1].ID) {
		t.Fatalf("cleanup of a droplet that never joined: err = %v, exists = %v", err, h.exists(legit[1].ID))
	}
}

func TestDeleteBudgetSurvivesRestartAndMinNodesHolds(t *testing.T) {
	cfg := testConfig()
	cfg.MaxDeletesPerHour = 2
	cfg.Pools[0].MinNodes = 3
	h := newHarness(t, cfg)
	droplets := h.scaleUp(t, "workers", 4)
	h.join(t, droplets...)

	if err := h.deleteNodes(droplets[0]); err != nil {
		t.Fatal(err)
	}
	wantCode(t, h.deleteNodes(droplets[1]), codes.FailedPrecondition, "min_nodes")

	cfg.Pools[0].MinNodes = 0
	h.clock = h.clock.Add(30 * time.Minute)
	h.restart(t)
	if err := h.deleteNodes(droplets[1]); err != nil {
		t.Fatal(err)
	}
	h.restart(t)

	gets := countOf(h.do.Requests(), "GET /v2/droplets/{id}")
	wantCode(t, h.deleteNodes(droplets[2]), codes.FailedPrecondition, "rate_limit")
	if !h.exists(droplets[2].ID) || countOf(h.do.Requests(), "GET /v2/droplets/{id}") != gets {
		t.Fatal("an over-budget request reached the API")
	}

	h.clock = h.clock.Add(31 * time.Minute)
	h.refresh(t)
	if err := h.deleteNodes(droplets[2]); err != nil {
		t.Fatalf("after the first delete left the window: %v", err)
	}
}

func TestRefreshTrustsTheRecordOverTheListing(t *testing.T) {
	h := newHarness(t, testConfig())
	joined := h.scaleUp(t, "workers", 1)[0]
	h.join(t, joined)
	late := h.scaleUp(t, "workers", 1)[0]
	hidden := h.scaleUp(t, "workers", 1)[0]
	gone := h.scaleUp(t, "workers", 1)[0]
	h.join(t, hidden, gone)
	h.do.Add(godo.Droplet{Name: "demo-workers-0badf00d", Tags: []string{owner, workersTag}})
	h.do.Add(godo.Droplet{Name: "demo-old-00000001", Tags: []string{owner, "do-droplet-autoscaler-pool:old"}})
	h.do.Hide(hidden.ID, true)
	if _, err := h.client.Droplets.Delete(context.Background(), gone.ID); err != nil {
		t.Fatal(err)
	}
	h.clock = h.clock.Add(16 * time.Minute)
	if err := h.p.record.update(context.Background(), func(l ledger) error {
		l["demo-workers-deadbeef"] = entry{Pool: "workers", Requested: h.clock.Add(-time.Hour)}
		l["demo-workers-feedf00d"] = entry{Pool: "workers", Requested: h.clock}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	h.refresh(t)

	if got := h.targetSize(t); got != 3 {
		t.Fatalf("target size = %d, want 3: joined, late, and hidden from the listing", got)
	}
	for reason, want := range map[string]float64{"unregistered": 1, "unrecorded": 1} {
		if got := h.suspects("workers", reason); got != want {
			t.Errorf("suspect_droplets{workers,%s} = %v, want %v", reason, got, want)
		}
	}
	if got := h.suspects("old", "unknown_pool"); got != 1 {
		t.Errorf("suspect_droplets{old,unknown_pool} = %v, want 1", got)
	}
	led := h.ledger(t)
	for name, kept := range map[string]bool{"demo-workers-deadbeef": false, "demo-workers-feedf00d": true, hidden.Name: true, gone.Name: false, late.Name: true} {
		if _, ok := led[name]; ok != kept {
			t.Errorf("record entry %s kept = %v, want %v", name, ok, kept)
		}
	}

	if err := h.kube.CoreV1().ConfigMaps("kube-system").Delete(context.Background(), "record", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := h.p.refresh(context.Background()); err == nil || !strings.Contains(err.Error(), "missing") {
		t.Fatalf("refresh with the record gone: err = %v", err)
	}
}

func TestRefreshListsEveryPageByOwnershipTag(t *testing.T) {
	h := newHarness(t, testConfig())
	for i := range 230 {
		d := h.do.Add(godo.Droplet{Name: fmt.Sprintf("demo-workers-%08x", i), Tags: []string{owner, workersTag}})
		h.join(t, d)
		if err := h.p.record.update(context.Background(), func(l ledger) error {
			l[d.Name] = entry{Pool: "workers", Requested: h.clock, ID: d.ID}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		h.do.Add(godo.Droplet{Name: fmt.Sprintf("unrelated-%d", i)})
	}

	h.refresh(t)

	if got := h.targetSize(t); got != 230 {
		t.Fatalf("target size = %d, want 230 across two pages", got)
	}
	if n := countOf(h.do.Requests(), "GET /v2/droplets/{id}"); n != 0 {
		t.Fatalf("refresh fetched %d droplets one by one", n)
	}
}

func TestTemplateNodeForScaleFromZero(t *testing.T) {
	cfg := testConfig()
	cfg.Pools[1].Labels = map[string]string{"example.com/pool": "big"}
	cfg.Pools[1].Taints = []corev1.Taint{{Key: "example.com/vm", Value: "true", Effect: corev1.TaintEffectNoSchedule}}
	cfg.Pools[1].ExtendedResources = corev1.ResourceList{"example.com/vm": resource.MustParse("1")}
	cfg.Pools[1].Reserved = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")}
	cfg.Pools[0].Reserved = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("5Gi")}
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

	_, err = h.p.NodeGroupTemplateNodeInfo(context.Background(), &protos.NodeGroupTemplateNodeInfoRequest{Id: "workers"})
	wantCode(t, err, codes.FailedPrecondition, "reserves more memory")
	_, err = h.p.NodeGroupTemplateNodeInfo(context.Background(), &protos.NodeGroupTemplateNodeInfoRequest{Id: "gpu"})
	wantCode(t, err, codes.FailedPrecondition, "GPU")
	if n := countOf(h.do.Requests(), "GET /v2/sizes"); n != 1 {
		t.Fatalf("size list requests = %d, want 1 cached listing", n)
	}
}

func countOf(requests []string, route string) int {
	return len(slices.DeleteFunc(slices.Clone(requests), func(r string) bool { return r != route }))
}

func TestPoolsInOtherRegionsUseTheirOwnRegionAndVPC(t *testing.T) {
	cfg := testConfig()
	cfg.Pools = append(cfg.Pools,
		config.Pool{Name: "far", Size: "s-2vcpu-4gb", MaxNodes: 4, Region: "zz2", VPCName: "net", Image: "12345", Labels: map[string]string{"example.com/pool": "far"}},
		config.Pool{Name: "far-size", Size: "m-2vcpu-16gb", MaxNodes: 1, Region: "zz2", VPCName: "net", Image: "12345"},
		config.Pool{Name: "far-image", Size: "s-2vcpu-4gb", MaxNodes: 1, Region: "zz2", VPCName: "net", Image: "custom-slug"},
		config.Pool{Name: "far-novpc", Size: "s-2vcpu-4gb", MaxNodes: 1, Region: "zz2", VPCName: "missing", Image: "12345"},
		config.Pool{Name: "far-twovpcs", Size: "s-2vcpu-4gb", MaxNodes: 1, Region: "zz2", VPCName: "twin", Image: "12345"},
	)
	h := newHarness(t, cfg)
	h.do.AddVPC(godo.VPC{ID: "vpc-3", Name: "twin", RegionSlug: "zz2"})
	h.do.AddVPC(godo.VPC{ID: "vpc-4", Name: "twin", RegionSlug: "zz2"})

	created := append(h.scaleUp(t, "far", 1), h.scaleUp(t, "far", 1)...)
	for _, d := range created {
		if d.Region.Slug != "zz2" || d.VPCUUID != "vpc-2" {
			t.Errorf("droplet %s created in region %s vpc %s, want zz2 and vpc-2, the zz2 VPC named net", d.Name, d.Region.Slug, d.VPCUUID)
		}
		if got, want := h.do.UserData(d.ID), `{"pool":"far","labels":{"example.com/pool":"far"},"region":"zz2"}`; got != want {
			t.Errorf("user data = %s, want %s", got, want)
		}
	}
	if n := countOf(h.do.Requests(), "GET /v2/vpcs"); n != 1 {
		t.Fatalf("VPC list requests = %d, want 1 cached lookup", n)
	}

	res, err := h.p.NodeGroupTemplateNodeInfo(context.Background(), &protos.NodeGroupTemplateNodeInfoRequest{Id: "far"})
	if err != nil {
		t.Fatal(err)
	}
	var node corev1.Node
	if err := node.Unmarshal(res.GetNodeBytes()); err != nil {
		t.Fatal(err)
	}
	if node.Labels[corev1.LabelTopologyRegion] != "zz2" || node.Labels["region"] != "zz2" {
		t.Errorf("template labels = %v, want both region labels zz2", node.Labels)
	}

	refusals := map[string]struct {
		code     codes.Code
		contains string
		template bool
	}{
		"far-size":    {codes.FailedPrecondition, "not offered in zz2", true},
		"far-image":   {codes.FailedPrecondition, "not available in zz2", true},
		"far-novpc":   {codes.NotFound, `no VPC named "missing" in zz2`, false},
		"far-twovpcs": {codes.FailedPrecondition, `2 VPCs named "twin" in zz2`, false},
	}
	for pool, want := range refusals {
		_, err := h.p.NodeGroupIncreaseSize(context.Background(), &protos.NodeGroupIncreaseSizeRequest{Id: pool, Delta: 1})
		wantCode(t, err, want.code, want.contains)
		if want.template {
			_, err := h.p.NodeGroupTemplateNodeInfo(context.Background(), &protos.NodeGroupTemplateNodeInfoRequest{Id: pool})
			wantCode(t, err, want.code, want.contains)
		}
	}
	for name, e := range h.ledger(t) {
		if e.Pool != "far" {
			t.Errorf("record holds %s for pool %s, which was refused", name, e.Pool)
		}
	}
	if n := len(h.do.Droplets()); n != 2 {
		t.Fatalf("%d droplets exist, want only the 2 in pool far", n)
	}
}
