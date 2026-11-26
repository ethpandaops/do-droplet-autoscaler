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
	sizes  map[string]godo.Size

	mu        sync.Mutex
	gen       int
	refreshed time.Time
	droplets  map[int]godo.Droplet
	deleting  map[int]string
	deletes   []time.Time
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
	p.mu.Lock()
	gen := p.gen
	p.mu.Unlock()

	owned, err := listAll(ctx, func(ctx context.Context, opt *godo.ListOptions) ([]godo.Droplet, *godo.Response, error) {
		return p.do.Droplets.ListByTag(ctx, p.ownerTag(), opt)
	})
	if err != nil {
		return fmt.Errorf("list droplets: %w", err)
	}
	recorded, err := p.record.load(ctx)
	if err != nil {
		return fmt.Errorf("load record: %w", err)
	}
	registered, err := p.registered()
	if err != nil {
		return err
	}

	now := p.now()
	managed := map[int]godo.Droplet{}
	present := map[string]bool{}
	suspects := map[[2]string]float64{}
	for _, d := range owned {
		present[d.Name] = true
		pool := PoolOf(d)
		reason := p.check(d, pool, recorded)
		if reason == "" {
			managed[d.ID] = d
			if created, _ := time.Parse(time.RFC3339, d.Created); !registered[ProviderID(d.ID)] && now.Sub(created) > p.cfg.JoinTimeout.Duration {
				reason = "unregistered"
			}
		}
		if reason != "" {
			suspects[[2]string{pool, reason}]++
			p.log.Warn("suspect droplet", "id", d.ID, "name", d.Name, "pool", pool, "reason", reason)
		}
	}
	p.metrics.suspects.Reset()
	for k, v := range suspects {
		p.metrics.suspects.WithLabelValues(k[0], k[1]).Set(v)
	}

	if err := p.pruneRecord(ctx, recorded, present, now); err != nil {
		p.log.Warn("prune record failed", "err", err)
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	for id := range p.deleting {
		if _, ok := managed[id]; ok {
			delete(managed, id)
		} else {
			delete(p.deleting, id)
		}
	}
	if p.gen != gen {
		return nil
	}
	p.droplets = managed
	p.refreshed = now
	p.metrics.droplets.Reset()
	for _, d := range managed {
		p.metrics.droplets.WithLabelValues(PoolOf(d)).Inc()
	}

	return nil
}

func (p *Provider) pruneRecord(ctx context.Context, recorded map[string]string, present map[string]bool, now time.Time) error {
	var stale []string
	for name, at := range recorded {
		if t, err := time.Parse(time.RFC3339, at); !present[name] && (err != nil || now.Sub(t) > p.cfg.JoinTimeout.Duration) {
			stale = append(stale, name)
		}
	}
	if len(stale) == 0 {
		return nil
	}

	p.mutate.Lock()
	defer p.mutate.Unlock()

	return p.record.update(ctx, func(m map[string]string) {
		for _, name := range stale {
			delete(m, name)
		}
	})
}

func (p *Provider) check(d godo.Droplet, pool string, recorded map[string]string) string {
	suffix, named := strings.CutPrefix(d.Name, p.cfg.NamePrefix+"-"+pool+"-")
	_, hexErr := hex.DecodeString(suffix)
	switch {
	case !slices.Contains(d.Tags, p.ownerTag()):
		return "owner_tag"
	case !slices.Contains(d.Tags, PoolTagPrefix+pool):
		return "pool_tag"
	case p.cfg.Pool(pool) == nil:
		return "unknown_pool"
	case !named || len(suffix) != 8 || hexErr != nil:
		return "name"
	case recorded[d.Name] == "":
		return "unrecorded"
	}

	return ""
}

func (p *Provider) registered() (map[string]bool, error) {
	nodes, err := p.nodes.List(labels.Everything())
	if err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}
	set := map[string]bool{}
	for _, n := range nodes {
		set[n.Spec.ProviderID] = true
	}

	return set, nil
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

	p.mutate.Lock()
	defer p.mutate.Unlock()

	p.mu.Lock()
	current := p.count(pool.Name)
	p.mu.Unlock()
	if current+delta > pool.MaxNodes {
		return nil, status.Errorf(codes.InvalidArgument, "pool %s: %d droplets plus %d exceeds max_nodes %d", pool.Name, current, delta, pool.MaxNodes)
	}

	var userData strings.Builder
	data := map[string]any{"ClusterID": p.cfg.ClusterID, "Region": p.cfg.Region, "Pool": pool}
	if err := p.userData.Execute(&userData, data); err != nil {
		return nil, status.Errorf(codes.Internal, "render user_data: %v", err)
	}

	names := make([]string, delta)
	for i := range names {
		names[i] = fmt.Sprintf("%s-%s-%08x", p.cfg.NamePrefix, pool.Name, rand.Uint32())
	}
	createdAt := p.now().UTC().Format(time.RFC3339)
	if err := p.record.update(ctx, func(m map[string]string) {
		for _, name := range names {
			m[name] = createdAt
		}
	}); err != nil {
		return nil, status.Errorf(codes.Unavailable, "write record: %v", err)
	}

	request := godo.DropletMultiCreateRequest{
		Region:   p.cfg.Region,
		Size:     pool.Size,
		Image:    godo.DropletCreateImage{Slug: pool.Image},
		Tags:     slices.Concat([]string{p.ownerTag(), PoolTagPrefix + pool.Name}, p.cfg.Tags, pool.Tags),
		VPCUUID:  p.cfg.VPCUUID,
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
		p.mu.Lock()
		for _, d := range created {
			p.droplets[d.ID] = d
		}
		p.gen++
		p.mu.Unlock()
		p.metrics.created.WithLabelValues(pool.Name).Add(float64(len(created)))
		if err != nil {
			return nil, status.Errorf(codes.Unavailable, "create droplets: %v", err)
		}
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

	recorded, err := p.record.load(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "load record: %v", err)
	}
	registered, err := p.registered()
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}

	var targets []godo.Droplet
	for _, node := range req.GetNodes() {
		d, resp, err := p.do.Droplets.Get(ctx, parseProviderID(node.GetProviderID()))
		if resp != nil && resp.StatusCode == http.StatusNotFound {
			continue
		}
		if err != nil {
			return nil, status.Errorf(codes.Unavailable, "get droplet for %s: %v", node.GetProviderID(), err)
		}
		reason := p.check(*d, pool.Name, recorded)
		if reason == "" && !p.cfg.DeleteUnregistered && !registered[ProviderID(d.ID)] {
			reason = "unregistered"
		}
		if reason != "" {
			return nil, p.refuse(pool.Name, reason, fmt.Sprintf("droplet %d (%s)", d.ID, d.Name))
		}
		targets = append(targets, *d)
	}

	p.mu.Lock()
	p.deletes = slices.DeleteFunc(p.deletes, func(t time.Time) bool { return p.now().Sub(t) > deleteWindow })
	recent := len(p.deletes)
	p.mu.Unlock()
	if recent+len(targets) > p.cfg.MaxDeletesPerHour {
		return nil, p.refuse(pool.Name, "rate_limit", fmt.Sprintf("%d droplets after %d deletes in the last hour", len(targets), recent))
	}

	var names []string
	defer func() {
		if err := p.record.update(ctx, func(m map[string]string) {
			for _, name := range names {
				delete(m, name)
			}
		}); err != nil {
			p.log.Warn("remove deleted droplets from record failed", "err", err)
		}
	}()
	for _, d := range targets {
		if _, err := p.do.Droplets.Delete(ctx, d.ID); err != nil {
			return nil, status.Errorf(codes.Unavailable, "delete droplet %d: %v", d.ID, err)
		}
		names = append(names, d.Name)
		p.mu.Lock()
		p.deletes = append(p.deletes, p.now())
		p.deleting[d.ID] = pool.Name
		delete(p.droplets, d.ID)
		p.gen++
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
	p.mu.Lock()
	refreshed := p.refreshed
	p.mu.Unlock()
	if p.now().Sub(refreshed) > 3*p.cfg.RefreshInterval.Duration {
		return nil, status.Errorf(codes.Unavailable, "droplet list is stale, last refreshed %s", refreshed.Format(time.RFC3339))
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
