//go:build e2e

package e2e

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/digitalocean/godo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/ethpandaops/do-droplet-autoscaler/internal/config"
	"github.com/ethpandaops/do-droplet-autoscaler/internal/fakedo"
	"github.com/ethpandaops/do-droplet-autoscaler/internal/protos"
	"github.com/ethpandaops/do-droplet-autoscaler/internal/provider"
)

const (
	clusterID = "e2e"
	poolLabel = "example.com/pool"
	vmTaint   = "example.com/vm"
)

var sizes = []godo.Size{
	{Slug: "s-2vcpu-4gb", Vcpus: 2, Memory: 4096, Disk: 80, Regions: []string{"zz1", "zz2"}},
	{Slug: "m-2vcpu-16gb", Vcpus: 2, Memory: 16384, Disk: 50, Regions: []string{"zz1"}},
}

const autoscalerConfig = `
cluster_id: e2e
region: zz1
vpc_uuid: vpc-e2e
image: "4242"
tags: ["example:e2e"]
refresh_interval: 2s
join_timeout: 20s
user_data: '{{ json .Pool }}'
pools:
  - name: workers
    size: s-2vcpu-4gb
    max_nodes: 4
    labels: {example.com/pool: workers}
  - name: vms
    size: m-2vcpu-16gb
    max_nodes: 2
    labels: {example.com/pool: vms}
    taints: [{key: example.com/vm, value: "true", effect: NoSchedule}]
    extended_resources: {example.com/vm: 1}
  - name: lazy
    size: s-2vcpu-4gb
    max_nodes: 1
    labels: {example.com/pool: lazy}
  - name: near
    size: s-2vcpu-4gb
    max_nodes: 1
    labels: {example.com/pool: regional}
  - name: far
    size: s-2vcpu-4gb
    max_nodes: 1
    region: zz2
    vpc_name: e2e
    labels: {example.com/pool: regional}
`

type env struct {
	mu          sync.Mutex
	joined      map[string]types.UID
	selected    map[string]bool
	kube        kubernetes.Interface
	do          *fakedo.Server
	metricsURL  string
	grpcAddress string
	certs       certs
}

func TestEndToEnd(t *testing.T) {
	kubeconfig, autoscalerBinary := os.Getenv("E2E_KUBECONFIG"), os.Getenv("E2E_CLUSTER_AUTOSCALER")
	if kubeconfig == "" || autoscalerBinary == "" {
		t.Fatal("set E2E_KUBECONFIG and E2E_CLUSTER_AUTOSCALER, or run make e2e")
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	restConfig, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	e := &env{kube: kubernetes.NewForConfigOrDie(restConfig), do: fakedo.New(sizes...), certs: newCerts(t), joined: map[string]types.UID{}, selected: map[string]bool{}}
	e.do.AddImage(godo.Image{ID: 4242, Regions: []string{"zz1", "zz2"}})
	e.do.AddVPC(godo.VPC{ID: "vpc-e2e", Name: "e2e", RegionSlug: "zz1"})
	e.do.AddVPC(godo.VPC{ID: "vpc-e2e-zz2", Name: "e2e", RegionSlug: "zz2"})
	api := httptest.NewServer(e.do)
	t.Cleanup(api.Close)

	owner, workersTag := provider.OwnerTagPrefix+clusterID, provider.PoolTagPrefix+"workers"
	bystander := e.do.Add(godo.Droplet{Name: "e2e-workers-0000beef", SizeSlug: "s-2vcpu-4gb"})
	impostor := e.do.Add(godo.Droplet{Name: "e2e-workers-0badf00d", SizeSlug: "s-2vcpu-4gb", Tags: []string{owner, workersTag}})
	for _, d := range []godo.Droplet{bystander, impostor} {
		e.joinNode(ctx, t, d, config.Pool{Labels: map[string]string{poolLabel: "workers"}, Taints: []corev1.Taint{{Key: "example.com/foreign", Effect: corev1.TaintEffectNoSchedule}}})
	}

	if _, err := e.kube.CoreV1().ConfigMaps("kube-system").Create(ctx, &corev1.ConfigMap{Name: "do-droplet-autoscaler", Namespace: "kube-system"}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	dir := logDir(t)
	configPath := writeFile(t, dir, "config.yaml", autoscalerConfig)
	e.grpcAddress, e.metricsURL = freeAddress(t), freeAddress(t)
	binary := filepath.Join(t.TempDir(), "do-droplet-autoscaler")
	if out, err := exec.Command("go", "build", "-o", binary, "../../cmd/do-droplet-autoscaler").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	start(ctx, t, dir, "do-droplet-autoscaler", []string{"DIGITALOCEAN_ACCESS_TOKEN=fake"}, binary,
		"--config", configPath, "--listen", e.grpcAddress, "--metrics-listen", e.metricsURL,
		"--tls-cert", e.certs.serverCert, "--tls-key", e.certs.serverKey, "--tls-ca", e.certs.ca,
		"--kubeconfig", kubeconfig, "--api-url", api.URL+"/")
	e.metricsURL = "http://" + e.metricsURL + "/metrics"

	cloudConfig := writeFile(t, dir, "cloud-config.yaml", fmt.Sprintf("address: %q\ncert: %q\nkey: %q\ncacert: %q\ngrpc_timeout: 30s\n",
		e.grpcAddress, e.certs.clientCert, e.certs.clientKey, e.certs.ca))
	start(ctx, t, dir, "cluster-autoscaler", nil, autoscalerBinary,
		"--cloud-provider=externalgrpc", "--cloud-config="+cloudConfig, "--kubeconfig="+kubeconfig,
		"--leader-elect=false", "--address="+freeAddress(t), "--v=2",
		"--scan-interval=2s", "--new-pod-scale-up-delay=0s", "--max-node-provision-time=30s",
		"--scale-down-unneeded-time=10s", "--scale-down-delay-after-add=10s", "--scale-down-delay-after-delete=0s",
		"--scale-down-delay-after-failure=5s", "--unremovable-node-recheck-timeout=5s",
		"--skip-nodes-with-local-storage=false", "--skip-nodes-with-system-pods=false")

	go e.simulateDroplets(ctx, t)
	client := e.client(t)
	eventually(t, time.Minute, "the service to load droplets", func() bool {
		_, err := client.Refresh(ctx, &protos.RefreshRequest{})
		return err == nil
	})

	t.Run("mTLS is required", func(t *testing.T) {
		conn, err := grpc.NewClient(e.grpcAddress, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: e.certs.pool})))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if _, err := protos.NewCloudProviderClient(conn).NodeGroups(ctx, &protos.NodeGroupsRequest{}); err == nil {
			t.Fatal("call without a client certificate succeeded")
		}
	})

	t.Run("refuses to delete droplets it did not create", func(t *testing.T) {
		for _, d := range []godo.Droplet{bystander, impostor} {
			_, err := client.NodeGroupDeleteNodes(ctx, &protos.NodeGroupDeleteNodesRequest{Id: "workers", Nodes: []*protos.ExternalGrpcNode{{ProviderID: provider.ProviderID(d.ID), Name: d.Name}}})
			if status.Code(err) != codes.FailedPrecondition {
				t.Errorf("delete %s: err = %v, want FailedPrecondition", d.Name, err)
			}
		}
		e.wantOne(t, `do_droplet_autoscaler_refused_deletes_total{pool="workers",reason="owner_tag"}`)
		e.wantOne(t, `do_droplet_autoscaler_refused_deletes_total{pool="workers",reason="unrecorded"}`)
		e.wantOne(t, `do_droplet_autoscaler_suspect_droplets{pool="workers",reason="unrecorded"}`)
	})

	var created []godo.Droplet
	t.Run("scales up for pending pods", func(t *testing.T) {
		e.deploy(ctx, t, "web", 3, "workers", corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1500m")}, nil)

		eventually(t, 3*time.Minute, "3 web replicas to run", func() bool { return e.readyReplicas(ctx, t, "web") == 3 })
		created = e.pool("workers")
		if len(created) != 3 {
			t.Fatalf("workers droplets = %d, want 3", len(created))
		}
		for _, d := range created {
			if !slices.Contains(d.Tags, "example:e2e") || d.Region.Slug != "zz1" || d.VPCUUID != "vpc-e2e" || d.SizeSlug != "s-2vcpu-4gb" || d.Image.ID != 4242 {
				t.Errorf("droplet %s: tags %v region %s vpc %s size %s image %d", d.Name, d.Tags, d.Region.Slug, d.VPCUUID, d.SizeSlug, d.Image.ID)
			}
		}
	})

	t.Run("scale-down deletes exactly the drained droplets", func(t *testing.T) {
		e.scale(ctx, t, "web", 1)

		eventually(t, 3*time.Minute, "workers to shrink to one droplet and the deleted droplets' nodes to be checked", func() bool {
			pool := e.pool("workers")
			if len(pool) != 1 {
				return false
			}
			e.mu.Lock()
			defer e.mu.Unlock()
			for _, d := range created {
				if _, joined := e.joined[d.Name]; joined && d.ID != pool[0].ID {
					return false
				}
			}

			return true
		})
		left := e.pool("workers")[0]
		e.mu.Lock()
		for _, d := range created {
			if d.ID != left.ID && !e.selected[d.Name] {
				t.Errorf("droplet %s was deleted, but cluster-autoscaler had not marked its node for deletion", d.Name)
			}
		}
		e.mu.Unlock()
		pods, err := e.kube.CoreV1().Pods("default").List(ctx, metav1.ListOptions{LabelSelector: "app=web"})
		if err != nil {
			t.Fatal(err)
		}
		for _, pod := range pods.Items {
			if pod.DeletionTimestamp == nil && pod.Spec.NodeName != left.Name {
				t.Errorf("pod %s runs on %s, but the droplet left is %s", pod.Name, pod.Spec.NodeName, left.Name)
			}
		}
		if !slices.ContainsFunc(created, func(d godo.Droplet) bool { return d.ID == left.ID }) {
			t.Errorf("droplet left %s is not one the scale-up created", left.Name)
		}
		for _, d := range []godo.Droplet{bystander, impostor} {
			if !e.exists(d.ID) {
				t.Errorf("droplet %s was deleted", d.Name)
			}
		}
	})

	t.Run("scales a pool up from zero and back", func(t *testing.T) {
		e.deploy(ctx, t, "vm", 1, "vms", corev1.ResourceList{vmTaint: resource.MustParse("1")},
			[]corev1.Toleration{{Key: vmTaint, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}})

		eventually(t, 3*time.Minute, "the vm pod to run", func() bool { return e.readyReplicas(ctx, t, "vm") == 1 })
		if n := len(e.pool("vms")); n != 1 {
			t.Fatalf("vms droplets = %d, want 1", n)
		}

		e.scale(ctx, t, "vm", 0)
		eventually(t, 3*time.Minute, "vms to return to zero", func() bool { return len(e.pool("vms")) == 0 })
	})

	t.Run("scales up the pool in a bound volume's region", func(t *testing.T) {
		e.bindVolume(ctx, t, "data", "zz2")
		e.deploy(ctx, t, "regional", 1, "regional", corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}, nil, func(spec *corev1.PodSpec) {
			spec.Volumes = []corev1.Volume{{Name: "data", PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}}
		})

		eventually(t, 3*time.Minute, "the regional pod to run", func() bool { return e.readyReplicas(ctx, t, "regional") == 1 })
		far := e.pool("far")
		if len(far) != 1 || len(e.pool("near")) != 0 {
			t.Fatalf("far droplets = %d, near droplets = %d, want 1 and 0", len(far), len(e.pool("near")))
		}
		if far[0].Region.Slug != "zz2" || far[0].VPCUUID != "vpc-e2e-zz2" {
			t.Errorf("far droplet in region %s vpc %s, want zz2 and vpc-e2e-zz2", far[0].Region.Slug, far[0].VPCUUID)
		}

		e.scale(ctx, t, "regional", 0)
		eventually(t, 3*time.Minute, "far to return to zero", func() bool { return len(e.pool("far")) == 0 })
	})

	t.Run("alerts on a droplet that never joins and keeps it", func(t *testing.T) {
		e.deploy(ctx, t, "lazy", 1, "lazy", corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}, nil)

		eventually(t, 2*time.Minute, "a lazy droplet", func() bool { return len(e.pool("lazy")) == 1 })
		orphan := e.pool("lazy")[0]
		eventually(t, 3*time.Minute, "cluster-autoscaler to try to remove the unregistered node", func() bool {
			return e.metric(t, `do_droplet_autoscaler_refused_deletes_total{pool="lazy",reason="unregistered"}`) >= 1
		})
		e.wantOne(t, `do_droplet_autoscaler_suspect_droplets{pool="lazy",reason="unregistered"}`)
		if !e.exists(orphan.ID) {
			t.Fatal("the unregistered droplet was deleted")
		}
	})
}

func (e *env) client(t *testing.T) protos.CloudProviderClient {
	t.Helper()
	cert, err := tls.LoadX509KeyPair(e.certs.clientCert, e.certs.clientKey)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient(e.grpcAddress, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: e.certs.pool, Certificates: []tls.Certificate{cert}})))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	return protos.NewCloudProviderClient(conn)
}

func (e *env) simulateDroplets(ctx context.Context, t *testing.T) {
	for ctx.Err() == nil {
		droplets := e.do.Droplets()
		for _, d := range droplets {
			var pool config.Pool
			e.mu.Lock()
			_, joined := e.joined[d.Name]
			e.mu.Unlock()
			if joined || json.Unmarshal([]byte(e.do.UserData(d.ID)), &pool) != nil || pool.Name == "lazy" {
				continue
			}
			e.joinNode(ctx, t, d, pool)
			e.do.SetStatus(d.ID, "active")
		}

		e.mu.Lock()
		for name, uid := range e.joined {
			if slices.ContainsFunc(droplets, func(d godo.Droplet) bool { return d.Name == name }) {
				continue
			}
			if node, err := e.kube.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{}); err == nil {
				e.selected[name] = slices.ContainsFunc(node.Spec.Taints, func(t corev1.Taint) bool { return t.Key == "ToBeDeletedByClusterAutoscaler" })
			}
			err := e.kube.CoreV1().Nodes().Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
			if err == nil || apierrors.IsNotFound(err) {
				delete(e.joined, name)
			}
		}
		e.mu.Unlock()
		time.Sleep(time.Second)
	}
}

func (e *env) joinNode(ctx context.Context, t *testing.T, d godo.Droplet, pool config.Pool) {
	size := sizes[slices.IndexFunc(sizes, func(s godo.Size) bool { return s.Slug == d.SizeSlug })]
	capacity := corev1.ResourceList{
		corev1.ResourceCPU:    *resource.NewQuantity(int64(size.Vcpus), resource.DecimalSI),
		corev1.ResourceMemory: *resource.NewQuantity(int64(size.Memory)<<20, resource.BinarySI),
		corev1.ResourcePods:   *resource.NewQuantity(110, resource.DecimalSI),
	}
	maps.Copy(capacity, pool.ExtendedResources)
	labels := map[string]string{corev1.LabelHostname: d.Name, "type": "kwok"}
	if pool.Region != "" {
		labels[corev1.LabelTopologyRegion], labels["region"] = pool.Region, pool.Region
	}
	maps.Copy(labels, pool.Labels)
	node := &corev1.Node{
		Name: d.Name, Labels: labels, Annotations: map[string]string{"kwok.x-k8s.io/node": "fake"},
		Spec:   corev1.NodeSpec{ProviderID: provider.ProviderID(d.ID), Taints: pool.Taints},
		Status: corev1.NodeStatus{Capacity: capacity, Allocatable: capacity},
	}
	created, err := e.kube.CoreV1().Nodes().Create(ctx, node, metav1.CreateOptions{})
	if err != nil {
		if ctx.Err() == nil {
			t.Errorf("join %s: %v", d.Name, err)
		}
		return
	}
	e.mu.Lock()
	e.joined[d.Name] = created.UID
	e.mu.Unlock()
}

func (e *env) pool(name string) []godo.Droplet {
	return slices.DeleteFunc(e.do.Droplets(), func(d godo.Droplet) bool {
		return e.do.UserData(d.ID) == "" || !slices.Contains(d.Tags, provider.PoolTagPrefix+name)
	})
}

func (e *env) exists(id int) bool {
	return slices.ContainsFunc(e.do.Droplets(), func(d godo.Droplet) bool { return d.ID == id })
}

func (e *env) deploy(ctx context.Context, t *testing.T, name string, replicas int32, pool string, requests corev1.ResourceList, tolerations []corev1.Toleration, edits ...func(*corev1.PodSpec)) {
	t.Helper()
	labels := map[string]string{"app": name}
	deployment := &appsv1.Deployment{
		Name: name,
		Spec: appsv1.DeploymentSpec{
			Replicas: new(replicas),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					NodeSelector:                  map[string]string{poolLabel: pool},
					Tolerations:                   tolerations,
					TerminationGracePeriodSeconds: new(int64(0)),
					Containers:                    []corev1.Container{{Name: name, Image: "example.invalid/" + name, Resources: corev1.ResourceRequirements{Requests: requests, Limits: limitsFor(requests)}}},
				},
			},
		},
	}
	for _, edit := range edits {
		edit(&deployment.Spec.Template.Spec)
	}
	if _, err := e.kube.AppsV1().Deployments("default").Create(ctx, deployment, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func (e *env) bindVolume(ctx context.Context, t *testing.T, name, region string) {
	t.Helper()
	size := corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}
	volume := &corev1.PersistentVolume{
		Name: name,
		Spec: corev1.PersistentVolumeSpec{
			Capacity:               size,
			AccessModes:            []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: "dobs.csi.digitalocean.com", VolumeHandle: name}},
			ClaimRef:               &corev1.ObjectReference{Namespace: "default", Name: name},
			NodeAffinity: &corev1.VolumeNodeAffinity{Required: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
				MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "region", Operator: corev1.NodeSelectorOpIn, Values: []string{region}}},
			}}}},
		},
	}
	claim := &corev1.PersistentVolumeClaim{
		Name: name, Namespace: "default",
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources:        corev1.VolumeResourceRequirements{Requests: size},
			StorageClassName: new(""),
			VolumeName:       name,
		},
	}
	if _, err := e.kube.CoreV1().PersistentVolumes().Create(ctx, volume, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.kube.CoreV1().PersistentVolumeClaims("default").Create(ctx, claim, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	eventually(t, time.Minute, "the claim to bind", func() bool {
		c, err := e.kube.CoreV1().PersistentVolumeClaims("default").Get(ctx, name, metav1.GetOptions{})
		return err == nil && c.Status.Phase == corev1.ClaimBound
	})
}

func limitsFor(requests corev1.ResourceList) corev1.ResourceList {
	limits := corev1.ResourceList{}
	for name, q := range requests {
		if strings.Contains(string(name), "/") {
			limits[name] = q
		}
	}

	return limits
}

func (e *env) scale(ctx context.Context, t *testing.T, name string, replicas int32) {
	t.Helper()
	scale, err := e.kube.AppsV1().Deployments("default").GetScale(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	scale.Spec.Replicas = replicas
	if _, err := e.kube.AppsV1().Deployments("default").UpdateScale(ctx, name, scale, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func (e *env) readyReplicas(ctx context.Context, t *testing.T, name string) int32 {
	t.Helper()
	d, err := e.kube.AppsV1().Deployments("default").Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}

	return d.Status.ReadyReplicas
}

func (e *env) metric(t *testing.T, series string) float64 {
	t.Helper()
	resp, err := http.Get(e.metricsURL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		if value, ok := strings.CutPrefix(scanner.Text(), series+" "); ok {
			v, _ := strconv.ParseFloat(value, 64)
			return v
		}
	}

	return 0
}

func (e *env) wantOne(t *testing.T, series string) {
	t.Helper()
	eventually(t, time.Minute, series+" = 1", func() bool { return e.metric(t, series) == 1 })
}

func eventually(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(time.Second)
	}
}

func start(ctx context.Context, t *testing.T, dir, name string, extraEnv []string, binary string, args ...string) {
	t.Helper()
	logFile, err := os.Create(filepath.Join(dir, name+".log"))
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Env = append(os.Environ(), extraEnv...)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		_ = logFile.Close()
		if t.Failed() {
			t.Logf("%s logs: %s", name, logFile.Name())
		}
	})
}

func logDir(t *testing.T) string {
	dir := os.Getenv("E2E_LOG_DIR")
	if dir == "" {
		return t.TempDir()
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}

	return dir
}

func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	return path
}

func freeAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	return l.Addr().String()
}
