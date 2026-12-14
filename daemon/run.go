package daemon

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Task is something that runs for as long as the process does: a feed, or a
// tail that several feeds share.
type Task struct {
	// Run returns when ctx ends. If it returns an error before that, the
	// process ends with it.
	Run func(ctx context.Context) error
	// Ready, when not nil, has a say in /readyz.
	Ready func() error
}

// NewRegistry is a metrics registry with the Go runtime's and the process's
// metrics in it.
func NewRegistry() *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return reg
}

// Run serves the probes and the metrics and runs the tasks, until an
// interrupt, a SIGTERM, the end of ctx, or a failure, which it returns.
//
// /healthz answers as long as the process does. /readyz answers 503 with
// every reason while a task is not ready.
func Run(ctx context.Context, o *Options, log *slog.Logger, reg *prometheus.Registry, tasks ...Task) error {
	if err := o.logStart(log); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	servers := map[string]http.Handler{*o.probeAddr: probes(tasks)}
	if addr := *o.metricsAddr; addr != "" {
		if addr == *o.probeAddr {
			return errors.New("--probe-address and --metrics-address are the same")
		}
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{Registry: reg}))
		servers[addr] = mux
	}
	listeners := map[net.Listener]http.Handler{}
	for addr, h := range servers {
		l, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
		if err != nil {
			for l := range listeners {
				_ = l.Close()
			}
			return fmt.Errorf("serving %s: %w", addr, err)
		}
		listeners[l] = h
	}
	return run(ctx, listeners, tasks)
}

// run serves and runs until ctx ends or something fails, then waits for every
// task before it stops serving.
func run(ctx context.Context, listeners map[net.Listener]http.Handler, tasks []Task) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	failures := make(chan error, len(listeners)+len(tasks))
	fail := func(err error) { failures <- err; cancel() }
	var servers []*http.Server
	for l, h := range listeners {
		s := &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second}
		servers = append(servers, s)
		go func() {
			if err := s.Serve(l); !errors.Is(err, http.ErrServerClosed) {
				fail(fmt.Errorf("serving %s: %w", l.Addr(), err))
			}
		}()
	}
	var wg sync.WaitGroup
	for _, t := range tasks {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := t.Run(ctx); err != nil && ctx.Err() == nil {
				fail(err)
			}
		}()
	}
	<-ctx.Done()
	wg.Wait()
	sctx, done := context.WithTimeout(context.Background(), 5*time.Second)
	defer done()
	for _, s := range servers {
		_ = s.Shutdown(sctx)
	}
	select {
	case err := <-failures:
		return err
	default:
		return nil
	}
}

func probes(tasks []Task) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		var why []error
		for _, t := range tasks {
			if t.Ready != nil {
				why = append(why, t.Ready())
			}
		}
		if err := errors.Join(why...); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	return mux
}
