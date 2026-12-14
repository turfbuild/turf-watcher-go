package daemon

import (
	"context"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/turfbuild/turf-watcher-go/feed"
)

func parse(t *testing.T, args ...string) (*Flags, *Options, *[]string, error) {
	t.Helper()
	f := NewFlags("test-watcher", "v0")
	o := &Options{}
	o.AddFlags(f)
	sources := f.List("source", nil, "the drift sources")
	return f, o, sources, f.Parse(args)
}

func TestFlags(t *testing.T) {
	f, o, sources, err := parse(t, "--engine-url", "http://engine:8080")
	if err != nil {
		t.Fatal(err)
	}
	want := feed.Config{Provider: "p", Source: "s", CoalesceWindow: 2 * time.Second, HeartbeatInterval: 30 * time.Second,
		ResyncInterval: 10 * time.Minute, OutageResync: 2 * time.Minute, MaxPending: 10000}
	if got := o.Feed("p", "s", nil, nil); !reflect.DeepEqual(got, want) {
		t.Errorf("defaults = %+v", got)
	}
	if *o.tokenFile != DefaultTokenFile || f.IsSet("token-file") || *o.probeAddr != ":8081" || *o.metricsAddr != ":8080" || *o.scopesOff || len(*sources) != 0 {
		t.Errorf("defaults: token %q, probes %q, metrics %q, sources %v", *o.tokenFile, *o.probeAddr, *o.metricsAddr, *sources)
	}

	_, _, sources, err = parse(t, "--source", "a", "--source", "b, a,c")
	if err != nil || !reflect.DeepEqual(*sources, []string{"a", "b", "c"}) {
		t.Errorf("sources = %v, %v", *sources, err)
	}
	if _, _, _, err := parse(t, "stray"); err == nil {
		t.Error("a stray argument was accepted")
	}
	if _, _, _, err := parse(t, "--help"); !errors.Is(err, flag.ErrHelp) {
		t.Errorf("--help: %v", err)
	}
}

func TestFlagsFromTheEnvironment(t *testing.T) {
	t.Setenv("TURF_WATCHER_ENGINE_URL", "http://from-env")
	t.Setenv("TURF_WATCHER_SOURCE", "x,y")
	t.Setenv("TURF_WATCHER_HEARTBEAT", "5s")
	t.Setenv("TURF_WATCHER_METRICS_ADDRESS", "")
	t.Setenv("TURF_WATCHER_SCOPES_OFF", "true")
	t.Setenv("TURF_WATCHER_MAX_PENDING", "7")
	_, o, sources, err := parse(t)
	if err != nil {
		t.Fatal(err)
	}
	if *o.engineURL != "http://from-env" || !reflect.DeepEqual(*sources, []string{"x", "y"}) || *o.heartbeat != 5*time.Second ||
		*o.metricsAddr != "" || !*o.scopesOff || *o.maxPending != 7 {
		t.Errorf("from the environment: %q %v %v %q %v %d", *o.engineURL, *sources, *o.heartbeat, *o.metricsAddr, *o.scopesOff, *o.maxPending)
	}
	// A flag wins over its variable, and replaces a list whole.
	if _, o, sources, err = parse(t, "--source", "z", "--heartbeat", "1s"); err != nil || !reflect.DeepEqual(*sources, []string{"z"}) || *o.heartbeat != time.Second {
		t.Errorf("flag over environment: %v %v %v", *sources, *o.heartbeat, err)
	}

	t.Setenv("TURF_WATCHER_COALESCE", "soon")
	if _, _, _, err := parse(t); err == nil || !strings.Contains(err.Error(), "TURF_WATCHER_COALESCE") {
		t.Errorf("a bad duration in the environment: %v", err)
	}
	// --version looks no further.
	if f, _, _, err := parse(t, "--version"); err != nil || !f.ShowVersion {
		t.Errorf("--version: %v %v", f.ShowVersion, err)
	}
}

func TestTokenFile(t *testing.T) {
	token := func(args ...string) (string, error) {
		_, o, _, err := parse(t, args...)
		if err != nil {
			t.Fatal(err)
		}
		return o.TokenFile()
	}
	// Missing at the default path: no token.
	if got, err := token(); err != nil || got != "" {
		t.Errorf("missing default: %q, %v", got, err)
	}
	// Set explicitly and missing: an error, by flag or by variable.
	missing := filepath.Join(t.TempDir(), "absent")
	if _, err := token("--token-file", missing); err == nil {
		t.Error("an explicit missing token file was accepted")
	}
	present := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(present, []byte("t"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := token("--token-file", present); err != nil || got != present {
		t.Errorf("present: %q, %v", got, err)
	}
	if got, err := token("--token-file", ""); err != nil || got != "" {
		t.Errorf("none: %q, %v", got, err)
	}
	t.Setenv("TURF_WATCHER_TOKEN_FILE", missing)
	if _, err := token(); err == nil {
		t.Error("a missing token file named in the environment was accepted")
	}
}

func TestLogger(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string // in the error; "" for none
	}{
		{nil, ""},
		{[]string{"--log-format", "text", "--log-level", "debug"}, ""},
		{[]string{"--log-format", "xml"}, "--log-format"},
		{[]string{"--log-level", "loud"}, "--log-level"},
	} {
		_, o, _, _ := parse(t, tc.args...)
		_, err := o.Logger()
		if (err == nil) != (tc.want == "") || err != nil && !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v: %v", tc.args, err)
		}
	}
}

func TestClient(t *testing.T) {
	_, o, _, _ := parse(t)
	if _, err := o.Client("prod"); err == nil || !strings.Contains(err.Error(), "--engine-url") {
		t.Errorf("no engine URL: %v", err)
	}
	_, o, _, _ = parse(t, "--engine-url", "https://engine")
	if _, err := o.Client("prod"); err != nil {
		t.Error(err)
	}
}

func TestChecks(t *testing.T) {
	if CheckSource("prod-east") != nil || CheckSource("Prod_East") == nil {
		t.Error("CheckSource")
	}
	if CheckProvider("hashicorp/aws") != nil || CheckProvider("") == nil ||
		CheckProvider(`provider["registry.opentofu.org/hashicorp/aws"].east`) == nil {
		t.Error("CheckProvider")
	}
}

func TestProbes(t *testing.T) {
	var east, west error
	h := probes([]Task{{Ready: func() error { return east }}, {}, {Ready: func() error { return west }}})
	get := func(path string) (int, string) {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		return w.Code, w.Body.String()
	}
	if code, _ := get("/readyz"); code != http.StatusOK {
		t.Errorf("ready: %d", code)
	}
	east, west = errors.New("east waits"), errors.New("west waits")
	if code, body := get("/readyz"); code != http.StatusServiceUnavailable || !strings.Contains(body, "east waits\nwest waits") {
		t.Errorf("not ready: %d %q", code, body)
	}
	if code, _ := get("/healthz"); code != http.StatusOK {
		t.Errorf("healthy: %d", code)
	}
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// Run serves while the tasks run, ends cleanly with its context, and waits
// for the tasks.
func TestRunServesUntilTheContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	l := listen(t)
	finished := false
	task := Task{Run: func(ctx context.Context) error { <-ctx.Done(); finished = true; return ctx.Err() }}
	done := make(chan error, 1)
	go func() { done <- run(ctx, map[net.Listener]http.Handler{l: probes(nil)}, []Task{task}) }()
	res, err := http.Get("http://" + l.Addr().String() + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	cancel()
	if err := <-done; err != nil || !finished {
		t.Errorf("run = %v, task finished %v", err, finished)
	}
}

// A task or a server that fails ends everything, with its error.
func TestRunFails(t *testing.T) {
	boom := errors.New("boom")
	wait := Task{Run: func(ctx context.Context) error { <-ctx.Done(); return nil }}
	if err := run(context.Background(), nil, []Task{wait, {Run: func(context.Context) error { return boom }}}); !errors.Is(err, boom) {
		t.Errorf("a failed task: %v", err)
	}
	l := listen(t)
	_ = l.Close()
	if err := run(context.Background(), map[net.Listener]http.Handler{l: probes(nil)}, []Task{wait}); err == nil || !strings.Contains(err.Error(), "serving") {
		t.Errorf("a failed server: %v", err)
	}
}

// An address that cannot be served is an error before any task runs.
func TestRunRefusesABadAddress(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	l := listen(t)
	defer func() { _ = l.Close() }()
	never := Task{Run: func(context.Context) error { t.Error("the task ran"); return nil }}
	for _, args := range [][]string{
		{"--probe-address", l.Addr().String(), "--metrics-address", ""},
		{"--probe-address", "127.0.0.1:1", "--metrics-address", "127.0.0.1:1"},
	} {
		_, o, _, _ := parse(t, args...)
		if err := Run(context.Background(), o, log, NewRegistry(), never); err == nil {
			t.Errorf("%v accepted", args)
		}
	}
}
