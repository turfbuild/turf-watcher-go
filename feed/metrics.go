package feed

import (
	"errors"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/turfbuild/turf-watcher-go/watcher"
)

// Metrics are the feed's Prometheus metrics, shared by every feed in the
// process and labelled by provider type, as configured, and drift source. An
// input registers its own beside them.
type Metrics struct {
	posts    *prometheus.CounterVec
	events   *prometheus.CounterVec
	refusals *prometheus.CounterVec
	resyncs  *prometheus.CounterVec
	version  *prometheus.GaugeVec
	items    *prometheus.GaugeVec
}

// NewMetrics creates the metrics and registers them with reg, unless reg is
// nil.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		posts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "turf_watcher_posts_total",
			Help: "Batches posted to the engine, by outcome: ok, error, not_registered or unauthorized.",
		}, []string{"provider", "source", "outcome"}),
		events: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "turf_watcher_events_sent_total",
			Help: "CloudEvents the engine answered for, by type: signal, resync or heartbeat.",
		}, []string{"provider", "source", "type"}),
		refusals: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "turf_watcher_refusals_total",
			Help: "What the engine refused or could not place, by reason: not_registered, unauthorized and engine_too_old count answers; " +
				"events_invalid, events_unbound, signals_invalid, signals_unknown and resync_invalid count events or items.",
		}, []string{"provider", "source", "reason"}),
		resyncs: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "turf_watcher_resyncs_total",
			Help: "Resyncs delivered, by cause: startup, watch_set, relist, list_failed, overflow, outage, periodic, other.",
		}, []string{"provider", "source", "cause"}),
		version: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "turf_watcher_watch_set_version",
			Help: "The drift source's watch set version last applied.",
		}, []string{"provider", "source"}),
		items: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "turf_watcher_watch_set_items",
			Help: "Identities in the watch set last applied.",
		}, []string{"provider", "source"}),
	}
	if reg != nil {
		reg.MustRegister(m.posts, m.events, m.refusals, m.resyncs, m.version, m.items)
	}
	return m
}

// feedMetrics are the metrics of one feed.
type feedMetrics struct {
	*Metrics
	provider, source string
}

func (m feedMetrics) post(err error, sent watcher.SentCounts) {
	outcome := "ok"
	switch {
	case errors.Is(err, watcher.ErrNotRegistered):
		outcome = "not_registered"
	case errors.Is(err, watcher.ErrUnauthorized):
		outcome = "unauthorized"
	case err != nil:
		outcome = "error"
	}
	m.posts.WithLabelValues(m.provider, m.source, outcome).Inc()
	m.events.WithLabelValues(m.provider, m.source, "signal").Add(float64(sent.Signals))
	m.events.WithLabelValues(m.provider, m.source, "resync").Add(float64(sent.Resyncs))
	m.events.WithLabelValues(m.provider, m.source, "heartbeat").Add(float64(sent.Heartbeats))
}

func (m feedMetrics) answer(a watcher.Answer) {
	for reason, n := range map[string]int{
		"events_invalid":  a.Events.Invalid,
		"events_unbound":  a.Events.Unbound,
		"signals_invalid": a.Signals.Invalid,
		"signals_unknown": a.Signals.Unknown,
		"resync_invalid":  a.Resync.Invalid,
	} {
		if n > 0 {
			m.refusal(reason, n)
		}
	}
}

func (m feedMetrics) refusal(reason string, n int) {
	m.refusals.WithLabelValues(m.provider, m.source, reason).Add(float64(n))
}

func (m feedMetrics) resync(cause Cause) {
	m.resyncs.WithLabelValues(m.provider, m.source, string(cause)).Inc()
}

func (m feedMetrics) watchSet(version int64, items int) {
	m.version.WithLabelValues(m.provider, m.source).Set(float64(version))
	m.items.WithLabelValues(m.provider, m.source).Set(float64(items))
}
