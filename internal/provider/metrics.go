package provider

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type metrics struct {
	droplets *prometheus.GaugeVec
	suspects *prometheus.GaugeVec
	refused  *prometheus.CounterVec
	created  *prometheus.CounterVec
	deleted  *prometheus.CounterVec
}

func newMetrics(reg prometheus.Registerer) metrics {
	f := promauto.With(reg)
	name := func(s string) string { return "do_droplet_autoscaler_" + s }

	return metrics{
		droplets: f.NewGaugeVec(prometheus.GaugeOpts{Name: name("droplets"), Help: "Droplets the autoscaler manages, by pool."}, []string{"pool"}),
		suspects: f.NewGaugeVec(prometheus.GaugeOpts{Name: name("suspect_droplets"), Help: "Droplets with the ownership tag that fail an ownership check or never joined the cluster."}, []string{"pool", "reason"}),
		refused:  f.NewCounterVec(prometheus.CounterOpts{Name: name("refused_deletes_total"), Help: "Delete requests refused by a safety check."}, []string{"pool", "reason"}),
		created:  f.NewCounterVec(prometheus.CounterOpts{Name: name("created_droplets_total"), Help: "Droplets created."}, []string{"pool"}),
		deleted:  f.NewCounterVec(prometheus.CounterOpts{Name: name("deleted_droplets_total"), Help: "Droplets deleted."}, []string{"pool"}),
	}
}
