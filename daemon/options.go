package daemon

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/turfbuild/turf-watcher-go/feed"
	"github.com/turfbuild/turf-watcher-go/signals"
	"github.com/turfbuild/turf-watcher-go/watcher"
)

// DefaultTokenFile is where a deployment mounts the bearer token.
const DefaultTokenFile = "/var/run/secrets/turf.build/watcher/token"

// Options are the flags every watcher has. A watcher adds its own, the drift
// source and the provider type among them, since one process may feed several.
type Options struct {
	flags *Flags

	engineURL, tokenFile        *string
	scopesOff                   *bool
	probeAddr, metricsAddr      *string
	logFormat, logLevel         *string
	coalesce, heartbeat, resync *time.Duration
	outage, ceiling             *time.Duration
	maxPending                  *int
}

// AddFlags defines the flags. Their values are there after f.Parse.
func (o *Options) AddFlags(f *Flags) {
	o.flags = f
	o.engineURL = f.String("engine-url", "", "the engine's ingress: http(s)://host[:port] or unix:/absolute/socket/path (required)")
	o.scopesOff = f.Bool("scopes-off", "address an engine run with scopes off")
	o.tokenFile = f.String("token-file", DefaultTokenFile, "a file holding the bearer token, read on every request; a missing file at the default path sends no token")
	o.probeAddr = f.String("probe-address", ":8081", "the address /healthz and /readyz are served on")
	o.metricsAddr = f.String("metrics-address", ":8080", "the address Prometheus metrics are served on at /metrics; empty disables")
	o.logFormat = f.String("log-format", "json", "json or text")
	o.logLevel = f.String("log-level", "info", "debug logs every signal sent (identity, kinds, version, managers, echo; never content)")
	o.coalesce = f.Duration("coalesce", 2*time.Second, "how long a signal waits for more events on the same object")
	o.heartbeat = f.Duration("heartbeat", 30*time.Second, "heartbeat interval")
	o.resync = f.Duration("resync", 10*time.Minute, "periodic resync interval")
	o.outage = f.Duration("outage-resync", 2*time.Minute, "engine downtime after which queued signals are dropped for a resync")
	o.ceiling = f.Duration("watch-ceiling", 0, "how long a watch set long poll waits at the engine; 0 takes the engine's (30s, at most 5m)")
	o.maxPending = f.Int("max-pending", 10000, "queue bound per feed, in distinct objects; overflow drops to a resync")
}

// Logger is the logger the flags ask for, on standard error.
func (o *Options) Logger() (*slog.Logger, error) {
	var l slog.Level
	if err := l.UnmarshalText([]byte(*o.logLevel)); err != nil {
		return nil, fmt.Errorf("--log-level: %w", err)
	}
	opts := &slog.HandlerOptions{Level: l}
	switch *o.logFormat {
	case "json":
		return slog.New(slog.NewJSONHandler(os.Stderr, opts)), nil
	case "text":
		return slog.New(slog.NewTextHandler(os.Stderr, opts)), nil
	}
	return nil, fmt.Errorf("--log-format %q: want json or text", *o.logFormat)
}

// Client builds the engine client for one drift source, announcing itself by
// the program's name.
func (o *Options) Client(source string) (*signals.Client, error) {
	if *o.engineURL == "" {
		return nil, errors.New("--engine-url is required")
	}
	token, err := o.TokenFile()
	if err != nil {
		return nil, err
	}
	return signals.New(signals.Config{URL: *o.engineURL, Source: source, ScopesOff: *o.scopesOff,
		TokenFile: token, Ceiling: *o.ceiling, UserAgent: o.flags.name})
}

// TokenFile is the file to read the bearer token from on every request, or ""
// for none: a file missing at the default path means no token, while one set
// explicitly must exist.
func (o *Options) TokenFile() (string, error) {
	path := *o.tokenFile
	if path == "" {
		return "", nil
	}
	if _, err := os.Stat(path); err != nil {
		if o.flags.IsSet("token-file") || !errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("--token-file: %w", err)
		}
		return "", nil
	}
	return path, nil
}

// Feed is the configuration of one feed, as the flags tune it.
func (o *Options) Feed(provider, source string, log *slog.Logger, m *feed.Metrics) feed.Config {
	return feed.Config{Provider: provider, Source: source, CoalesceWindow: *o.coalesce, HeartbeatInterval: *o.heartbeat,
		ResyncInterval: *o.resync, OutageResync: *o.outage, MaxPending: *o.maxPending, Logger: log, Metrics: m}
}

// logStart says what is starting, and warns of a token that travels in the
// clear.
func (o *Options) logStart(log *slog.Logger) error {
	token, err := o.TokenFile()
	if err != nil {
		return err
	}
	if token == "" && *o.tokenFile != "" {
		log.Info("no token file at the default path; requests carry no Authorization header", "path", *o.tokenFile)
	}
	if token != "" && strings.HasPrefix(*o.engineURL, "http://") {
		// A proxy in the same cluster or a mesh sidecar may make this safe;
		// across a network it is not.
		log.Warn("the token is sent over plain HTTP; use an https engine URL unless the hop is private", "engine", *o.engineURL)
	}
	log.Info("starting", "version", o.flags.version, "engine", *o.engineURL, "scopes_off", *o.scopesOff,
		"token", token != "", "probes", *o.probeAddr, "metrics", *o.metricsAddr)
	return nil
}

// CheckSource says whether a drift source's name is one the engine takes.
func CheckSource(name string) error {
	if !watcher.ValidSourceName(name) {
		return fmt.Errorf("drift source %q: a name is lower-case letters, digits and '-', at most 36, starting and ending with a letter or digit", name)
	}
	return nil
}

// CheckProvider refuses a provider configuration's address: a watcher names a
// provider type, and the engine refuses an alias.
func CheckProvider(provider string) error {
	if provider == "" || strings.HasPrefix(provider, "provider[") {
		return fmt.Errorf("provider %q: want a provider type, such as hashicorp/kubernetes, and no alias", provider)
	}
	return nil
}
