package provider

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"text/template"
	"time"

	"github.com/digitalocean/godo"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"
	corev1listers "k8s.io/client-go/listers/core/v1"

	"github.com/ethpandaops/do-droplet-autoscaler/internal/config"
	"github.com/ethpandaops/do-droplet-autoscaler/internal/protos"
)

const (
	OwnerTagPrefix   = "do-droplet-autoscaler:"
	PoolTagPrefix    = "do-droplet-autoscaler-pool:"
	ProviderIDPrefix = "digitalocean://"
	fakeNodeReason   = "k8s.io/cluster-autoscaler/fake-node-reason"
	createBatch      = 10
	deleteWindow     = time.Hour
)

type Provider struct {
	protos.UnimplementedCloudProviderServer

	cfg      *config.Config
	do       *godo.Client
	nodes    corev1listers.NodeLister
	record   record
	userData *template.Template
	metrics  metrics
	log      *slog.Logger
	now      func() time.Time

	mutate sync.Mutex

	lookupMu sync.Mutex
	sizes    map[string]godo.Size
	images   map[string]bool
	vpcs     map[string]string

	mu        sync.Mutex
	refreshed time.Time
	droplets  map[int]godo.Droplet
	deleting  map[int]string
}

func New(cfg *config.Config, do *godo.Client, kube kubernetes.Interface, nodes corev1listers.NodeLister, namespace, recordName string, reg prometheus.Registerer, log *slog.Logger) (*Provider, error) {
	userData, err := template.New("user_data").Option("missingkey=error").Funcs(template.FuncMap{
		"file": func(path string) (string, error) {
			b, err := os.ReadFile(path)
			return string(b), err
		},
		"json": func(v any) (string, error) {
			b, err := json.Marshal(v)
			return string(b), err
		},
	}).Parse(cfg.UserData)
	if err != nil {
		return nil, fmt.Errorf("user_data: %w", err)
	}

	return &Provider{
		cfg:      cfg,
		do:       do,
		nodes:    nodes,
		record:   record{client: kube, namespace: namespace, name: recordName},
		userData: userData,
		metrics:  newMetrics(reg),
		log:      log,
		now:      time.Now,
		images:   map[string]bool{},
		vpcs:     map[string]string{},
		droplets: map[int]godo.Droplet{},
		deleting: map[int]string{},
	}, nil
}

func ProviderID(id int) string {
	return ProviderIDPrefix + strconv.Itoa(id)
}

func PoolOf(d godo.Droplet) string {
	for _, tag := range d.Tags {
		if pool, ok := strings.CutPrefix(tag, PoolTagPrefix); ok {
			return pool
		}
	}

	return ""
}

func (p *Provider) Run(ctx context.Context) {
	ticker := time.NewTicker(p.cfg.RefreshInterval.Duration)
	defer ticker.Stop()
	for {
		if err := p.refresh(ctx); err != nil {
			p.log.Error("refresh failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (p *Provider) refresh(ctx context.Context) error {
	p.mutate.Lock()
	defer p.mutate.Unlock()

	owned, err := listAll(ctx, func(ctx context.Context, opt *godo.ListOptions) ([]godo.Droplet, *godo.Response, error) {
		return p.do.Droplets.ListByTag(ctx, p.ownerTag(), opt)
	})
	if err != nil {
		return fmt.Errorf("list droplets: %w", err)
	}
	cm, led, err := p.record.get(ctx)
	if err != nil {
		return fmt.Errorf("load record: %w", err)
	}
	if cm == nil && len(owned) > 0 {
		return fmt.Errorf("creation record %s/%s is missing but %d droplets carry %s", p.record.namespace, p.record.name, len(owned), p.ownerTag())
	}
	registered, err := p.registered()
	if err != nil {
		return err
	}

	now := p.now()
	managed, deleting := map[int]godo.Droplet{}, map[int]string{}
	listed := map[string]bool{}
	suspects := map[[2]string]float64{}
	suspect := func(d godo.Droplet, pool, reason string) {
		suspects[[2]string{pool, reason}]++
		p.log.Warn("suspect droplet", "id", d.ID, "name", d.Name, "pool", pool, "reason", reason)
	}
	for _, d := range owned {
		listed[d.Name] = true
		pool := PoolOf(d)
		switch reason := p.check(d, pool, led); {
		case reason != "":
			suspect(d, pool, reason)
		case !led[d.Name].Deleted.IsZero():
			deleting[d.ID] = pool
		default:
			managed[d.ID] = d
			if _, ok := registered[ProviderID(d.ID)]; !ok && now.Sub(led[d.Name].Requested) > p.cfg.JoinTimeout.Duration {
				suspect(d, pool, "unregistered")
			}
		}
	}

	var stale []string
	for name, e := range led {
		switch {
		case listed[name]:
		case e.ID == 0:
			if now.Sub(e.Requested) > p.cfg.JoinTimeout.Duration {
				stale = append(stale, name)
			}
		case !e.Deleted.IsZero():
			if now.Sub(e.Deleted) > deleteWindow {
				stale = append(stale, name)
			}
		default:
			d, resp, err := p.do.Droplets.Get(ctx, e.ID)
			if resp != nil && resp.StatusCode == http.StatusNotFound {
				stale = append(stale, name)
				continue
			}
			if err != nil {
				return fmt.Errorf("get unlisted droplet %d: %w", e.ID, err)
			}
			if p.check(*d, e.Pool, led) == "" {
				managed[d.ID] = *d
			}
		}
	}
	if len(stale) > 0 {
		if err := p.record.update(ctx, func(l ledger) error {
			for _, name := range stale {
				delete(l, name)
			}
			return nil
		}); err != nil {
			return fmt.Errorf("prune record: %w", err)
		}
	}

	p.metrics.suspects.Reset()
	for k, v := range suspects {
		p.metrics.suspects.WithLabelValues(k[0], k[1]).Set(v)
	}
	p.metrics.droplets.Reset()
	for _, d := range managed {
		p.metrics.droplets.WithLabelValues(PoolOf(d)).Inc()
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	p.droplets, p.deleting, p.refreshed = managed, deleting, now

	return nil
}

func (p *Provider) check(d godo.Droplet, pool string, led ledger) string {
	suffix, named := strings.CutPrefix(d.Name, p.cfg.NamePrefix+"-"+pool+"-")
	_, hexErr := hex.DecodeString(suffix)
	e, recorded := led[d.Name]
	switch {
	case !slices.Contains(d.Tags, p.ownerTag()):
		return "owner_tag"
	case !slices.Contains(d.Tags, PoolTagPrefix+pool):
		return "pool_tag"
	case p.cfg.Pool(pool) == nil:
		return "unknown_pool"
	case !named || len(suffix) != 8 || hexErr != nil:
		return "name"
	case !recorded:
		return "unrecorded"
	case e.ID != d.ID || e.Pool != pool:
		return "unbound"
	}

	return ""
}

func (p *Provider) registered() (map[string]string, error) {
	nodes, err := p.nodes.List(labels.Everything())
	if err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}
	names := map[string]string{}
	for _, n := range nodes {
		names[n.Spec.ProviderID] = n.Name
	}

	return names, nil
}

func (p *Provider) ownerTag() string {
	return OwnerTagPrefix + p.cfg.ClusterID
}

func (p *Provider) pool(id string) (*config.Pool, error) {
	if pool := p.cfg.Pool(id); pool != nil {
		return pool, nil
	}

	return nil, status.Errorf(codes.NotFound, "no pool %q", id)
}

func (p *Provider) fresh() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.now().Sub(p.refreshed) > 3*p.cfg.RefreshInterval.Duration {
		return status.Errorf(codes.Unavailable, "droplet list is stale, last refreshed %s", p.refreshed.Format(time.RFC3339))
	}

	return nil
}

func (p *Provider) count(pool string) int {
	n := 0
	for _, d := range p.droplets {
		if PoolOf(d) == pool {
			n++
		}
	}

	return n
}

func (p *Provider) NodeGroups(context.Context, *protos.NodeGroupsRequest) (*protos.NodeGroupsResponse, error) {
	res := &protos.NodeGroupsResponse{}
	for i := range p.cfg.Pools {
		res.NodeGroups = append(res.NodeGroups, nodeGroup(&p.cfg.Pools[i]))
	}

	return res, nil
}

func nodeGroup(pool *config.Pool) *protos.NodeGroup {
	return &protos.NodeGroup{Id: pool.Name, MinSize: int32(pool.MinNodes), MaxSize: int32(pool.MaxNodes)}
}

func (p *Provider) NodeGroupForNode(_ context.Context, req *protos.NodeGroupForNodeRequest) (*protos.NodeGroupForNodeResponse, error) {
	id := parseProviderID(req.GetNode().GetProviderID())

	p.mu.Lock()
	defer p.mu.Unlock()
	pool := p.deleting[id]
	if d, ok := p.droplets[id]; ok {
		pool = PoolOf(d)
	}
	if pool == "" {
		return &protos.NodeGroupForNodeResponse{NodeGroup: &protos.NodeGroup{}}, nil
	}

	return &protos.NodeGroupForNodeResponse{NodeGroup: nodeGroup(p.cfg.Pool(pool))}, nil
}

func parseProviderID(providerID string) int {
	rest, ok := strings.CutPrefix(providerID, ProviderIDPrefix)
	id, err := strconv.Atoi(rest)
	if !ok || err != nil {
		return 0
	}

	return id
}

func (p *Provider) NodeGroupTargetSize(_ context.Context, req *protos.NodeGroupTargetSizeRequest) (*protos.NodeGroupTargetSizeResponse, error) {
	pool, err := p.pool(req.GetId())
	if err != nil {
		return nil, err
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	return &protos.NodeGroupTargetSizeResponse{TargetSize: int32(p.count(pool.Name))}, nil
}

func (p *Provider) NodeGroupNodes(_ context.Context, req *protos.NodeGroupNodesRequest) (*protos.NodeGroupNodesResponse, error) {
	pool, err := p.pool(req.GetId())
	if err != nil {
		return nil, err
	}

	instance := func(id int, state protos.InstanceStatus_InstanceState) *protos.Instance {
		return &protos.Instance{Id: ProviderID(id), Status: &protos.InstanceStatus{InstanceState: state}}
	}
	res := &protos.NodeGroupNodesResponse{}

	p.mu.Lock()
	defer p.mu.Unlock()
	for _, d := range p.droplets {
		if PoolOf(d) != pool.Name {
			continue
		}
		state := protos.InstanceStatus_instanceRunning
		if d.Status == "new" {
			state = protos.InstanceStatus_instanceCreating
		}
		res.Instances = append(res.Instances, instance(d.ID, state))
	}
	for id, name := range p.deleting {
		if name == pool.Name {
			res.Instances = append(res.Instances, instance(id, protos.InstanceStatus_instanceDeleting))
		}
	}

	return res, nil
}

func (p *Provider) NodeGroupIncreaseSize(ctx context.Context, req *protos.NodeGroupIncreaseSizeRequest) (*protos.NodeGroupIncreaseSizeResponse, error) {
	pool, err := p.pool(req.GetId())
	if err != nil {
		return nil, err
	}
	delta := int(req.GetDelta())
	if delta <= 0 {
		return nil, status.Errorf(codes.InvalidArgument, "delta must be positive, got %d", delta)
	}
	if _, err := p.size(ctx, pool); err != nil {
		return nil, err
	}
	if err := p.checkImage(ctx, pool); err != nil {
		return nil, err
	}
	vpc, err := p.vpcUUID(ctx, pool)
	if err != nil {
		return nil, err
	}

	p.mutate.Lock()
	defer p.mutate.Unlock()
	if err := p.fresh(); err != nil {
		return nil, err
	}

	var userData strings.Builder
	data := map[string]any{"ClusterID": p.cfg.ClusterID, "Region": pool.Region, "Pool": pool}
	if err := p.userData.Execute(&userData, data); err != nil {
		return nil, status.Errorf(codes.Internal, "render user_data: %v", err)
	}

	names := make([]string, delta)
	for i := range names {
		names[i] = fmt.Sprintf("%s-%s-%08x", p.cfg.NamePrefix, pool.Name, rand.Uint32())
	}
	p.mu.Lock()
	current := p.count(pool.Name)
	p.mu.Unlock()
	if err := p.record.update(ctx, func(l ledger) error {
		pending := 0
		for _, e := range l {
			if e.Pool == pool.Name && e.ID == 0 {
				pending++
			}
		}
		if current+pending+delta > pool.MaxNodes {
			return status.Errorf(codes.InvalidArgument, "pool %s: %d droplets and %d pending creates plus %d exceeds max_nodes %d", pool.Name, current, pending, delta, pool.MaxNodes)
		}
		for _, name := range names {
			l[name] = entry{Pool: pool.Name, Requested: p.now()}
		}
		return nil
	}); err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		return nil, status.Errorf(codes.Unavailable, "reserve names in record: %v", err)
	}

	request := godo.DropletMultiCreateRequest{
		Region:   pool.Region,
		Size:     pool.Size,
		Image:    godo.DropletCreateImage{Slug: pool.Image},
		Tags:     slices.Concat([]string{p.ownerTag(), PoolTagPrefix + pool.Name}, p.cfg.Tags, pool.Tags),
		VPCUUID:  vpc,
		UserData: userData.String(),
	}
	if id, err := strconv.Atoi(pool.Image); err == nil {
		request.Image = godo.DropletCreateImage{ID: id}
	}
	for _, key := range p.cfg.SSHKeys {
		request.SSHKeys = append(request.SSHKeys, godo.DropletCreateSSHKey{Fingerprint: key})
	}

	for batch := range slices.Chunk(names, createBatch) {
		request.Names = batch
		created, _, err := p.do.Droplets.CreateMultiple(ctx, &request)
		if err != nil {
			return nil, status.Errorf(codes.Unavailable, "create droplets: %v", err)
		}
		if err := p.record.update(ctx, func(l ledger) error {
			for _, d := range created {
				e := l[d.Name]
				e.ID = d.ID
				l[d.Name] = e
			}
			return nil
		}); err != nil {
			return nil, status.Errorf(codes.Unavailable, "bind created droplets in record: %v", err)
		}
		p.mu.Lock()
		for _, d := range created {
			p.droplets[d.ID] = d
		}
		p.mu.Unlock()
		p.metrics.created.WithLabelValues(pool.Name).Add(float64(len(created)))
		p.log.Info("created droplets", "pool", pool.Name, "names", batch)
	}

	return &protos.NodeGroupIncreaseSizeResponse{}, nil
}

func (p *Provider) NodeGroupDecreaseTargetSize(_ context.Context, req *protos.NodeGroupDecreaseTargetSizeRequest) (*protos.NodeGroupDecreaseTargetSizeResponse, error) {
	return nil, status.Errorf(codes.FailedPrecondition, "pool %s: target size is the number of droplets, delete nodes instead", req.GetId())
}

func (p *Provider) NodeGroupDeleteNodes(ctx context.Context, req *protos.NodeGroupDeleteNodesRequest) (*protos.NodeGroupDeleteNodesResponse, error) {
	pool, err := p.pool(req.GetId())
	if err != nil {
		return nil, err
	}

	p.mutate.Lock()
	defer p.mutate.Unlock()
	if err := p.fresh(); err != nil {
		return nil, err
	}

	_, led, err := p.record.get(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "load record: %v", err)
	}
	recent := 0
	for _, e := range led {
		if p.now().Sub(e.Deleted) < deleteWindow {
			recent++
		}
	}
	if recent+len(req.GetNodes()) > p.cfg.MaxDeletesPerHour {
		return nil, p.refuse(pool.Name, "rate_limit", fmt.Sprintf("%d nodes after %d deletes in the last hour", len(req.GetNodes()), recent))
	}
	registered, err := p.registered()
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}

	targets := map[int]godo.Droplet{}
	for _, node := range req.GetNodes() {
		d, resp, err := p.do.Droplets.Get(ctx, parseProviderID(node.GetProviderID()))
		if resp != nil && resp.StatusCode == http.StatusNotFound {
			continue
		}
		if err != nil {
			return nil, status.Errorf(codes.Unavailable, "get droplet for %s: %v", node.GetProviderID(), err)
		}
		_, synthetic := node.GetAnnotations()[fakeNodeReason]
		nodeName, joined := registered[ProviderID(d.ID)]
		reason := p.check(*d, pool.Name, led)
		switch {
		case reason != "":
		case synthetic && !p.cfg.DeleteUnregistered:
			reason = "unregistered"
		case synthetic && joined:
			reason = "registered"
		case !synthetic && (!joined || nodeName != node.GetName()):
			reason = "node_mismatch"
		}
		if reason != "" {
			return nil, p.refuse(pool.Name, reason, fmt.Sprintf("droplet %d (%s)", d.ID, d.Name))
		}
		targets[d.ID] = *d
	}

	p.mu.Lock()
	remaining := p.count(pool.Name) - len(targets)
	p.mu.Unlock()
	if remaining < pool.MinNodes {
		return nil, p.refuse(pool.Name, "min_nodes", fmt.Sprintf("%d droplets, leaving %d of min_nodes %d", len(targets), remaining, pool.MinNodes))
	}

	if err := p.record.update(ctx, func(l ledger) error {
		for _, d := range targets {
			e := l[d.Name]
			if e.Deleted.IsZero() {
				e.Deleted = p.now()
			}
			l[d.Name] = e
		}
		return nil
	}); err != nil {
		return nil, status.Errorf(codes.Unavailable, "reserve deletes in record: %v", err)
	}

	for _, d := range targets {
		resp, err := p.do.Droplets.Delete(ctx, d.ID)
		if err != nil && (resp == nil || resp.StatusCode != http.StatusNotFound) {
			return nil, status.Errorf(codes.Unavailable, "delete droplet %d: %v", d.ID, err)
		}
		p.mu.Lock()
		p.deleting[d.ID] = pool.Name
		delete(p.droplets, d.ID)
		p.mu.Unlock()
		p.metrics.deleted.WithLabelValues(pool.Name).Inc()
		p.log.Info("deleted droplet", "pool", pool.Name, "id", d.ID, "name", d.Name)
	}

	return &protos.NodeGroupDeleteNodesResponse{}, nil
}

func (p *Provider) refuse(pool, reason, what string) error {
	p.metrics.refused.WithLabelValues(pool, reason).Inc()
	p.log.Error("refused to delete", "pool", pool, "reason", reason, "what", what)

	return status.Errorf(codes.FailedPrecondition, "refusing to delete %s from pool %s: %s", what, pool, reason)
}

func (p *Provider) Refresh(context.Context, *protos.RefreshRequest) (*protos.RefreshResponse, error) {
	if err := p.fresh(); err != nil {
		return nil, err
	}

	return &protos.RefreshResponse{}, nil
}

func (p *Provider) Cleanup(context.Context, *protos.CleanupRequest) (*protos.CleanupResponse, error) {
	return &protos.CleanupResponse{}, nil
}

func (p *Provider) GPULabel(context.Context, *protos.GPULabelRequest) (*protos.GPULabelResponse, error) {
	return &protos.GPULabelResponse{}, nil
}

func listAll[T any](ctx context.Context, list func(context.Context, *godo.ListOptions) ([]T, *godo.Response, error)) ([]T, error) {
	var all []T
	opt := &godo.ListOptions{PerPage: 200}
	for {
		page, resp, err := list(ctx, opt)
		if err != nil {
			return nil, err
		}
		all = append(all, page...)
		if resp.Links == nil || resp.Links.IsLastPage() {
			return all, nil
		}
		current, err := resp.Links.CurrentPage()
		if err != nil {
			return nil, err
		}
		opt.Page = current + 1
	}
}
