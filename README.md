# do-droplet-autoscaler

A [cluster-autoscaler](https://github.com/kubernetes/autoscaler/tree/master/cluster-autoscaler)
backend for self-managed Kubernetes clusters on plain DigitalOcean Droplets,
such as k3s or kubeadm clusters you run yourself. cluster-autoscaler's own
DigitalOcean provider only drives DOKS node pools; this service serves its
[`externalgrpc`](https://github.com/kubernetes/autoscaler/tree/master/cluster-autoscaler/cloudprovider/externalgrpc)
interface and creates and deletes Droplets directly.

It is built to share a DigitalOcean account with Droplets it must never touch.
It only lists Droplets by its own ownership tag, and before every delete it
checks that tag, the pool tag, the name it generated, a configured pool, and
its own creation record, which binds each name to the Droplet ID DigitalOcean
returned. Deletes are rate limited across restarts, and a Droplet that never
joins the cluster is reported, not deleted, unless you allow it.

## Quick start

Go 1.27 and golangci-lint 2.15 (`.tool-versions`).

```bash
make test          # unit tests
make e2e           # end-to-end tests (Linux amd64)
make lint          # golangci-lint and the no-comments check
make build && build/bin/do-droplet-autoscaler -h
```

To run it in a cluster:

1. Build a Droplet image that joins your cluster on first boot (see
   [Joining nodes](#joining-nodes)), and import it into the region.
2. Write a configuration file, starting from
   [`examples/config.yaml`](examples/config.yaml).
3. Issue a server certificate for the service and a client certificate for
   cluster-autoscaler from the same CA, for example with cert-manager.
4. Run the image `ghcr.io/ethpandaops/do-droplet-autoscaler` with
   `DIGITALOCEAN_ACCESS_TOKEN` set and the flags below, under a service account
   that can list and watch nodes, and get, create and update ConfigMaps in its
   namespace.
5. Run cluster-autoscaler with `--cloud-provider=externalgrpc` and a
   `--cloud-config` that points at the service:

   ```yaml
   address: do-droplet-autoscaler.kube-system.svc:8086
   cert: /etc/do-droplet-autoscaler/tls.crt
   key: /etc/do-droplet-autoscaler/tls.key
   cacert: /etc/do-droplet-autoscaler/ca.crt
   grpc_timeout: 30s
   ```

   Raise `grpc_timeout` from its 5s default. Calls that change Droplets run one
   at a time, and each deleted node costs two API requests, so at the default
   `api_requests_per_minute` cluster-autoscaler's default 10 parallel deletes
   take about 10 seconds.
6. Run one replica. The creation record is updated with optimistic
   concurrency, so a second writer fails rather than corrupts it, but pool
   sizes are only counted correctly by one.

| Flag | Default | Description |
| --- | --- | --- |
| `--config` | `config.yaml` | Configuration file |
| `--listen` | `:8086` | gRPC address cluster-autoscaler connects to |
| `--metrics-listen` | `:9090` | Address of `/metrics` and of `/readyz`, which answers 503 while the Droplet list is stale |
| `--tls-cert`, `--tls-key` | | Server certificate and key, read again on every connection |
| `--tls-ca` | | CA that client certificates must chain to; mTLS is always on |
| `--kubeconfig` | in-cluster | Kubernetes credentials |
| `--namespace` | `kube-system` | Namespace of the creation record ConfigMap |
| `--record-configmap` | `do-droplet-autoscaler` | Name of the creation record ConfigMap |
| `--api-url` | `https://api.digitalocean.com/` | DigitalOcean API |

## Configuration

| Key | Default | Description |
| --- | --- | --- |
| `cluster_id` | required | Identifies the cluster in the ownership tag `do-droplet-autoscaler:<cluster_id>`. Use a value no other cluster has, such as a UUID |
| `name_prefix` | `cluster_id` | Droplets are named `<name_prefix>-<pool>-<8 hex>` |
| `region` | | Region slug, such as `nyc3`; the default for pools that set none |
| `vpc_uuid`, `vpc_name` | | The VPC, by UUID or by name, that pools in the top-level region join unless they set their own |
| `image` | required | Image ID or slug; a pool can override it |
| `ssh_keys` | `[]` | SSH key fingerprints |
| `tags` | `[]` | Extra tags on every Droplet, such as the tag a firewall applies to |
| `user_data` | `""` | Go template for the Droplet's user data, see [Joining nodes](#joining-nodes) |
| `join_timeout` | `15m` | How long a new Droplet has to register as a node |
| `delete_unregistered` | `false` | Let cluster-autoscaler delete Droplets that never registered as a node |
| `max_deletes_per_hour` | `20` | Deletes allowed in any hour; more are refused |
| `refresh_interval` | `30s` | How often to list Droplets |
| `api_requests_per_minute` | `120` | Client-side limit on DigitalOcean API requests, at most 240 of DigitalOcean's 250 |
| `pools` | required | Node pools, below |

Each pool takes the fields of a DigitalOcean node pool, plus what a template
node needs when the pool is empty. Pools can be in different regions, so one
service and one cluster-autoscaler can serve a cluster whose nodes span
regions:

| Key | Description |
| --- | --- |
| `name` | Pool name, a DNS label; it is the cluster-autoscaler node group ID |
| `size` | Droplet size slug; GPU sizes are refused, because DigitalOcean does not list GPU Droplets by tag |
| `min_nodes`, `max_nodes` | Size bounds; `min_nodes: 0` lets the pool scale to zero |
| `region` | Overrides the top-level `region`; every pool needs one |
| `vpc_uuid`, `vpc_name` | The pool's VPC, by UUID or by name in the pool's region. A pool outside the top-level region has to set one |
| `image` | Overrides the top-level `image` |
| `labels`, `taints` | Labels and taints the nodes register with |
| `tags` | Extra tags on this pool's Droplets |
| `extended_resources` | Extended resources a node advertises, such as `example.com/device: 1` |
| `reserved` | Resources the template node holds back from allocatable, such as `memory: 1Gi`; at most the size's capacity |

## How it works

- **Node groups.** Each pool is a node group. Its target size is the number of
  Droplets the service manages in it; `DecreaseTargetSize` is refused, because
  there are never requested-but-uncreated Droplets to cancel.
- **Scale-up.** The service reserves the new Droplet names in the creation
  record ConfigMap, then creates them, 10 per API call, with the ownership
  tag, `do-droplet-autoscaler-pool:<pool>`, your tags, the VPC, and the
  rendered user data, and binds each name to the ID DigitalOcean returns. If
  the record cannot be written, nothing is created. If a create response is
  lost, its names stay reserved against `max_nodes`, and a Droplet that
  appears under one is reported as `unbound`, never managed or deleted.
- **Scale-down.** cluster-autoscaler drains a node and asks for it by provider
  ID (`digitalocean://<droplet id>`). The service records the delete, then
  deletes exactly that Droplet after the checks below. Your cloud controller
  manager removes the Node.
- **Scale from zero.** Template nodes come from the size's vCPUs, memory and
  disk (`GET /v2/sizes`, cached), 110 pods, the pool's labels, taints and
  extended resources, less `reserved`. They carry the pool's region as
  `topology.kubernetes.io/region` and as `region`, the topology key
  csi-digitalocean gives its volumes, so a pod bound to a volume can scale up
  an empty pool in the volume's region. cluster-autoscaler prefers a real node
  as the template while the pool has one.
- **Regions.** Before a scale-up, and before answering for a template node,
  the service checks that the pool's size is offered in its region and that
  its image is available there (`GET /v2/images/<id or slug>`); a pool that
  fails either is refused with `FailedPrecondition`. A `vpc_name` is looked up
  in the pool's region (`GET /v2/vpcs`) and must match exactly one VPC. Checks
  that pass are cached until the service restarts.
- **Reads.** A background loop lists Droplets by the ownership tag every
  `refresh_interval` and answers cluster-autoscaler from that list. A recorded
  Droplet missing from the list is fetched by ID before it is dropped, so a
  short listing does not shrink a pool. While the list is older than three
  intervals, `Refresh`, scale-up and scale-down fail, so cluster-autoscaler
  never acts on stale state. If the record ConfigMap disappears while Droplets
  carry the ownership tag, refreshing fails until you restore it. The service
  creates the ConfigMap on its first scale-up; if Droplets carry the tag
  before then, create an empty one yourself. At the defaults the service makes
  about 2 requests a minute plus one or two per created or deleted Droplet.

## Safety

A DigitalOcean token cannot be scoped to tags, so these checks are what keep
the service away from other Droplets in the account. A delete is refused,
counted in `do_droplet_autoscaler_refused_deletes_total{reason}` and logged,
if any Droplet in the request fails one:

| Reason | Check |
| --- | --- |
| `owner_tag` | The Droplet, fetched again before the delete, has `do-droplet-autoscaler:<cluster_id>` |
| `pool_tag` | It has the tag of the pool cluster-autoscaler named |
| `unknown_pool` | That pool is configured |
| `name` | Its name is `<name_prefix>-<pool>-<8 hex>` |
| `unrecorded` | Its name is in the creation record |
| `unbound` | The record binds that name to this Droplet's ID and pool |
| `node_mismatch` | A Node with its provider ID exists and has the name cluster-autoscaler gave |
| `unregistered` | For cluster-autoscaler's cleanup of nodes that never registered: `delete_unregistered` is set |
| `registered` | For that cleanup: the Droplet has not registered since |
| `min_nodes` | The pool keeps `min_nodes` Droplets |
| `rate_limit` | The record's deletes in the last hour plus this request stay within `max_deletes_per_hour`; checked before any API call |

Droplets with the ownership tag that fail a check are not managed at all:
cluster-autoscaler never sees them, and
`do_droplet_autoscaler_suspect_droplets{pool,reason}` counts them, together
with managed Droplets older than `join_timeout` that have not registered
(`reason="unregistered"`). cluster-autoscaler asks to delete nodes that never
register after its `--max-node-provision-time`, marking them with
`k8s.io/cluster-autoscaler/fake-node-reason`; with `delete_unregistered` off
that is refused, so a Droplet that fails to boot stays for you to inspect.

Alert on any increase of `do_droplet_autoscaler_refused_deletes_total` and on
`do_droplet_autoscaler_suspect_droplets > 0`.

## Joining nodes

The service does not configure the node; the image does. `user_data` is a
[Go template](https://pkg.go.dev/text/template) rendered once per scale-up
with `.ClusterID`, `.Region` (the pool's region) and `.Pool` (the pool's
configuration), and two functions: `json` and `file`, which reads a file at
render time, such as a mounted join token. For example:

```yaml
user_data: |
  {"pool": {{ json .Pool.Name }}, "labels": {{ json .Pool.Labels }}, "taints": {{ json .Pool.Taints }}, "token": {{ file "/etc/join/token" | json }}}
```

On boot the image reads its user data and Droplet ID from the
[metadata service](https://docs.digitalocean.com/reference/api/metadata/),
and registers the node with the pool's labels and taints and
`--provider-id=digitalocean://<droplet id>`. User data can hold a join token,
so block pods from reaching `169.254.169.254`.

## Metrics

| Metric | Description |
| --- | --- |
| `do_droplet_autoscaler_droplets{pool}` | Droplets managed |
| `do_droplet_autoscaler_suspect_droplets{pool,reason}` | Droplets with the ownership tag that fail a check or never registered |
| `do_droplet_autoscaler_refused_deletes_total{pool,reason}` | Deletes refused |
| `do_droplet_autoscaler_created_droplets_total{pool}` | Droplets created |
| `do_droplet_autoscaler_deleted_droplets_total{pool}` | Droplets deleted |
| `do_droplet_autoscaler_api_requests_total{method,code}` | DigitalOcean API requests |

## Tests

`make test` runs unit tests against an in-memory DigitalOcean API
(`internal/fakedo`). `make e2e` starts a [KWOK](https://kwok.sigs.k8s.io/)
cluster from binaries (a real API server, scheduler and controller manager,
with simulated nodes and pods), the service, and the upstream
cluster-autoscaler release in `externalgrpc` mode over mTLS, against the fake
API. A test loop plays the Droplet's part: it registers a node from each new
Droplet's rendered user data, and removes the node when the Droplet is
deleted. The tests cover scale-up, scale-down of exactly the drained Droplets,
scale from zero and back, scaling up only the pool in a bound volume's region, refusing to delete Droplets the service did not
create, and keeping and reporting a Droplet that never joins. The fake API
refuses to list Droplets without a tag filter, and the unit tests cover lost
create responses, restarts, short listings and late joins.

## License

[MIT](LICENSE)
