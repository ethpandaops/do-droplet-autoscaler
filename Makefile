.PHONY: build test e2e lint image proto

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
CLUSTER_AUTOSCALER_REF ?= cluster-autoscaler-1.36.2
PROTO_URL := https://raw.githubusercontent.com/kubernetes/autoscaler/$(CLUSTER_AUTOSCALER_REF)/cluster-autoscaler/cloudprovider/externalgrpc/protos

build:
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=$(VERSION)" -o build/bin/do-droplet-autoscaler ./cmd/do-droplet-autoscaler

test:
	go test -race ./...

e2e:
	./hack/e2e.sh

lint:
	golangci-lint run --build-tags e2e ./...
	go run ./hack/nocomments

image:
	docker build -t do-droplet-autoscaler:local --build-arg VERSION=$(VERSION) .

proto:
	for f in externalgrpc.pb.go externalgrpc_grpc.pb.go; do curl -fsSL -o internal/protos/$$f $(PROTO_URL)/$$f; done
