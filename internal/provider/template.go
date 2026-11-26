package provider

import (
	"context"
	"fmt"
	"maps"

	"github.com/digitalocean/godo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/ethpandaops/do-droplet-autoscaler/internal/config"
	"github.com/ethpandaops/do-droplet-autoscaler/internal/protos"
)

const maxPods = 110

func (p *Provider) NodeGroupTemplateNodeInfo(ctx context.Context, req *protos.NodeGroupTemplateNodeInfoRequest) (*protos.NodeGroupTemplateNodeInfoResponse, error) {
	pool, err := p.pool(req.GetId())
	if err != nil {
		return nil, err
	}
	size, err := p.size(ctx, pool.Size)
	if err != nil {
		return nil, err
	}
	node, err := templateNode(p.cfg, pool, size).Marshal()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	return &protos.NodeGroupTemplateNodeInfoResponse{NodeBytes: node}, nil
}

func (p *Provider) size(ctx context.Context, slug string) (godo.Size, error) {
	p.mutate.Lock()
	defer p.mutate.Unlock()

	if p.sizes == nil {
		sizes, err := listAll(ctx, p.do.Sizes.List)
		if err != nil {
			return godo.Size{}, status.Errorf(codes.Unavailable, "list sizes: %v", err)
		}
		p.sizes = map[string]godo.Size{}
		for _, s := range sizes {
			p.sizes[s.Slug] = s
		}
	}
	size, ok := p.sizes[slug]
	if !ok {
		return godo.Size{}, status.Errorf(codes.NotFound, "no droplet size %q", slug)
	}

	return size, nil
}

func templateNode(cfg *config.Config, pool *config.Pool, size godo.Size) *corev1.Node {
	name := fmt.Sprintf("%s-%s-template", cfg.NamePrefix, pool.Name)
	capacity := corev1.ResourceList{
		corev1.ResourceCPU:              *resource.NewQuantity(int64(size.Vcpus), resource.DecimalSI),
		corev1.ResourceMemory:           *resource.NewQuantity(int64(size.Memory)<<20, resource.BinarySI),
		corev1.ResourceEphemeralStorage: *resource.NewQuantity(int64(size.Disk)<<30, resource.BinarySI),
		corev1.ResourcePods:             *resource.NewQuantity(maxPods, resource.DecimalSI),
	}
	maps.Copy(capacity, pool.ExtendedResources)
	allocatable := capacity.DeepCopy()
	for resourceName, reserved := range pool.Reserved {
		left := allocatable[resourceName]
		left.Sub(reserved)
		allocatable[resourceName] = left
	}

	nodeLabels := map[string]string{
		corev1.LabelHostname:           name,
		corev1.LabelOSStable:           "linux",
		corev1.LabelArchStable:         "amd64",
		corev1.LabelInstanceTypeStable: size.Slug,
		corev1.LabelTopologyRegion:     cfg.Region,
	}
	maps.Copy(nodeLabels, pool.Labels)

	return &corev1.Node{
		Name: name, Labels: nodeLabels,
		Spec: corev1.NodeSpec{Taints: pool.Taints},
		Status: corev1.NodeStatus{
			Capacity:    capacity,
			Allocatable: allocatable,
			Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
}
