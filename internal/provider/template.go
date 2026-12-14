package provider

import (
	"context"
	"maps"

	"github.com/digitalocean/godo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/ethpandaops/do-droplet-autoscaler/internal/config"
	"github.com/ethpandaops/do-droplet-autoscaler/internal/protos"
)

const (
	maxPods        = 110
	csiRegionLabel = "region"
)

func (p *Provider) NodeGroupTemplateNodeInfo(ctx context.Context, req *protos.NodeGroupTemplateNodeInfoRequest) (*protos.NodeGroupTemplateNodeInfoResponse, error) {
	pool, err := p.pool(req.GetId())
	if err != nil {
		return nil, err
	}
	size, err := p.size(ctx, pool)
	if err != nil {
		return nil, err
	}
	if err := p.checkImage(ctx, pool); err != nil {
		return nil, err
	}
	node, err := templateNode(pool, size)
	if err != nil {
		return nil, err
	}
	b, err := node.Marshal()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	return &protos.NodeGroupTemplateNodeInfoResponse{NodeBytes: b}, nil
}

func templateNode(pool *config.Pool, size godo.Size) (*corev1.Node, error) {
	capacity := corev1.ResourceList{
		corev1.ResourceCPU:              *resource.NewQuantity(int64(size.Vcpus), resource.DecimalSI),
		corev1.ResourceMemory:           *resource.NewQuantity(int64(size.Memory)<<20, resource.BinarySI),
		corev1.ResourceEphemeralStorage: *resource.NewQuantity(int64(size.Disk)<<30, resource.BinarySI),
		corev1.ResourcePods:             *resource.NewQuantity(maxPods, resource.DecimalSI),
	}
	maps.Copy(capacity, pool.ExtendedResources)
	allocatable := capacity.DeepCopy()
	for name, reserved := range pool.Reserved {
		left := allocatable[name]
		left.Sub(reserved)
		if left.Sign() < 0 {
			return nil, status.Errorf(codes.FailedPrecondition, "pool %s reserves more %s than size %s has", pool.Name, name, size.Slug)
		}
		allocatable[name] = left
	}

	nodeLabels := map[string]string{
		corev1.LabelOSStable:           "linux",
		corev1.LabelArchStable:         "amd64",
		corev1.LabelInstanceTypeStable: size.Slug,
		corev1.LabelTopologyRegion:     pool.Region,
		csiRegionLabel:                 pool.Region,
	}
	maps.Copy(nodeLabels, pool.Labels)

	return &corev1.Node{
		Name: pool.Name, Labels: nodeLabels,
		Spec: corev1.NodeSpec{Taints: pool.Taints},
		Status: corev1.NodeStatus{
			Capacity:    capacity,
			Allocatable: allocatable,
			Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}, nil
}
