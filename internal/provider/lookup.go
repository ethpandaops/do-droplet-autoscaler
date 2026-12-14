package provider

import (
	"context"
	"net/http"
	"slices"
	"strconv"

	"github.com/digitalocean/godo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ethpandaops/do-droplet-autoscaler/internal/config"
)

func (p *Provider) size(ctx context.Context, pool *config.Pool) (godo.Size, error) {
	p.lookupMu.Lock()
	defer p.lookupMu.Unlock()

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
	size, ok := p.sizes[pool.Size]
	switch {
	case !ok:
		return godo.Size{}, status.Errorf(codes.NotFound, "no droplet size %q", pool.Size)
	case size.GPUInfo != nil:
		return godo.Size{}, status.Errorf(codes.FailedPrecondition, "size %q is a GPU size; DigitalOcean does not list GPU Droplets by tag", pool.Size)
	case !slices.Contains(size.Regions, pool.Region):
		return godo.Size{}, status.Errorf(codes.FailedPrecondition, "pool %s: size %q is not offered in %s", pool.Name, pool.Size, pool.Region)
	}

	return size, nil
}

func (p *Provider) checkImage(ctx context.Context, pool *config.Pool) error {
	p.lookupMu.Lock()
	defer p.lookupMu.Unlock()

	key := pool.Image + "@" + pool.Region
	if p.images[key] {
		return nil
	}
	var image *godo.Image
	var resp *godo.Response
	var err error
	if id, convErr := strconv.Atoi(pool.Image); convErr == nil {
		image, resp, err = p.do.Images.GetByID(ctx, id)
	} else {
		image, resp, err = p.do.Images.GetBySlug(ctx, pool.Image)
	}
	switch {
	case resp != nil && resp.StatusCode == http.StatusNotFound:
		return status.Errorf(codes.NotFound, "pool %s: no image %q", pool.Name, pool.Image)
	case err != nil:
		return status.Errorf(codes.Unavailable, "get image %q: %v", pool.Image, err)
	case !slices.Contains(image.Regions, pool.Region):
		return status.Errorf(codes.FailedPrecondition, "pool %s: image %q is not available in %s", pool.Name, pool.Image, pool.Region)
	}
	p.images[key] = true

	return nil
}

func (p *Provider) vpcUUID(ctx context.Context, pool *config.Pool) (string, error) {
	if pool.VPCUUID != "" {
		return pool.VPCUUID, nil
	}

	p.lookupMu.Lock()
	defer p.lookupMu.Unlock()

	key := pool.VPCName + "@" + pool.Region
	if id, ok := p.vpcs[key]; ok {
		return id, nil
	}
	vpcs, err := listAll(ctx, p.do.VPCs.List)
	if err != nil {
		return "", status.Errorf(codes.Unavailable, "list VPCs: %v", err)
	}
	var ids []string
	for _, v := range vpcs {
		if v.Name == pool.VPCName && v.RegionSlug == pool.Region {
			ids = append(ids, v.ID)
		}
	}
	switch len(ids) {
	case 0:
		return "", status.Errorf(codes.NotFound, "pool %s: no VPC named %q in %s", pool.Name, pool.VPCName, pool.Region)
	case 1:
		p.vpcs[key] = ids[0]
		return ids[0], nil
	default:
		return "", status.Errorf(codes.FailedPrecondition, "pool %s: %d VPCs named %q in %s", pool.Name, len(ids), pool.VPCName, pool.Region)
	}
}
