package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/digitalocean/godo"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"golang.org/x/oauth2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/ethpandaops/do-droplet-autoscaler/internal/config"
	"github.com/ethpandaops/do-droplet-autoscaler/internal/protos"
	"github.com/ethpandaops/do-droplet-autoscaler/internal/provider"
)

var version = "dev"

func main() {
	if err := run(); err != nil {
		slog.Error("exiting", "err", err)
		os.Exit(1)
	}
}

func run() error {
	configPath := flag.String("config", "config.yaml", "configuration file")
	listen := flag.String("listen", ":8086", "gRPC listen address")
	metricsListen := flag.String("metrics-listen", ":9090", "Prometheus metrics listen address")
	tlsCert := flag.String("tls-cert", "", "server certificate file")
	tlsKey := flag.String("tls-key", "", "server key file")
	tlsCA := flag.String("tls-ca", "", "CA file that client certificates must chain to")
	kubeconfig := flag.String("kubeconfig", "", "kubeconfig file, empty for in-cluster configuration")
	namespace := flag.String("namespace", "kube-system", "namespace of the creation record ConfigMap")
	recordName := flag.String("record-configmap", "do-droplet-autoscaler", "name of the creation record ConfigMap")
	apiURL := flag.String("api-url", "https://api.digitalocean.com/", "DigitalOcean API base URL")
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	cfg, err := config.Load(*configPath)
	if err != nil {
		return err
	}
	token := os.Getenv("DIGITALOCEAN_ACCESS_TOKEN")
	if token == "" {
		return errors.New("DIGITALOCEAN_ACCESS_TOKEN is not set")
	}
	tlsConfig, err := serverTLS(*tlsCert, *tlsKey, *tlsCA)
	if err != nil {
		return err
	}

	restConfig, err := clientcmd.BuildConfigFromFlags("", *kubeconfig)
	if err != nil {
		return err
	}
	kube, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	factory := informers.NewSharedInformerFactory(kube, 0)
	nodes := factory.Core().V1().Nodes().Lister()
	factory.Start(ctx.Done())
	for typ, synced := range factory.WaitForCacheSync(ctx.Done()) {
		if !synced {
			return fmt.Errorf("sync %v informer", typ)
		}
	}

	reg := prometheus.NewRegistry()
	requests := promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
		Name: "do_droplet_autoscaler_api_requests_total",
		Help: "DigitalOcean API requests, by method and status code.",
	}, []string{"method", "code"})
	httpClient := &http.Client{
		Timeout: 30 * time.Second,
		Transport: &oauth2.Transport{
			Source: oauth2.StaticTokenSource(&oauth2.Token{AccessToken: token}),
			Base:   promhttp.InstrumentRoundTripperCounter(requests, http.DefaultTransport),
		},
	}
	do, err := godo.New(httpClient,
		godo.SetBaseURL(*apiURL),
		godo.SetUserAgent("do-droplet-autoscaler/"+version),
		godo.SetStaticRateLimit(float64(cfg.APIRequestsPerMinute)/60),
	)
	if err != nil {
		return err
	}

	p, err := provider.New(cfg, do, kube, nodes, *namespace, *recordName, reg, log)
	if err != nil {
		return err
	}
	go p.Run(ctx)

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if err := p.Ready(); err != nil {
			http.Error(w, status.Convert(err).Message(), http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	metricsServer := &http.Server{Addr: *metricsListen, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		if err := metricsServer.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			log.Error("metrics server stopped", "err", err)
		}
	}()

	lis, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(tlsConfig)))
	protos.RegisterCloudProviderServer(server, p)
	go func() {
		<-ctx.Done()
		server.GracefulStop()
		_ = metricsServer.Close()
	}()
	log.Info("serving", "version", version, "listen", lis.Addr().String(), "cluster_id", cfg.ClusterID, "pools", len(cfg.Pools))

	return server.Serve(lis)
}

func serverTLS(certFile, keyFile, caFile string) (*tls.Config, error) {
	load := func() (*tls.Config, error) {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, err
		}
		ca, err := os.ReadFile(caFile)
		if err != nil {
			return nil, err
		}
		clientCAs := x509.NewCertPool()
		if !clientCAs.AppendCertsFromPEM(ca) {
			return nil, fmt.Errorf("no certificates in %s", caFile)
		}

		return &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{cert},
			ClientCAs:    clientCAs,
			ClientAuth:   tls.RequireAndVerifyClientCert,
			NextProtos:   []string{"h2"},
		}, nil
	}
	if _, err := load(); err != nil {
		return nil, fmt.Errorf("tls: %w", err)
	}

	return &tls.Config{MinVersion: tls.VersionTLS13, GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) { return load() }}, nil
}
