package feed_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/turfbuild/turf-watcher-go/feed"
	"github.com/turfbuild/turf-watcher-go/signals"
	"github.com/turfbuild/turf-watcher-go/signalstest"
	"github.com/turfbuild/turf-watcher-go/watcher"
)

// files is a minimal input: it watches files, whose identity is their path
// and whose version is their modification time, by looking every 10 ms.
type files struct {
	sink feed.Sink

	mu   sync.Mutex
	seen map[watcher.Object]string // the version last seen; "" is absent
	stop context.CancelFunc
}

var _ feed.Input = (*files)(nil)

func (f *files) Apply(ctx context.Context, set watcher.WatchSet, why feed.Reason) {
	if f.stop != nil {
		f.stop()
	}
	ctx, f.stop = context.WithCancel(ctx)
	seen := map[watcher.Object]string{}
	for _, it := range set.Items {
		seen[it.Object] = version(it.Object)
	}
	f.mu.Lock()
	f.seen = seen
	f.mu.Unlock()
	go f.poll(ctx)
	f.sink.RequestResync(why)
}

func (f *files) poll(ctx context.Context) {
	for ctx.Err() == nil {
		time.Sleep(10 * time.Millisecond)
		f.mu.Lock()
		for o, was := range f.seen {
			if now := version(o); now != was && ctx.Err() == nil {
				f.seen[o] = now
				f.sink.Signal(watcher.Signal{Object: o, ResourceVersion: now, Kinds: []watcher.ChangeKind{watcher.Data}})
			}
		}
		f.mu.Unlock()
	}
}

func (f *files) Stop() { f.stop() }

// Resync reports what is there. A lost signal needs nothing more, since the
// engine compares versions.
func (f *files) Resync(context.Context, feed.ResyncRequest) ([]watcher.ResyncItem, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var items []watcher.ResyncItem
	for o, v := range f.seen {
		items = append(items, watcher.ResyncItem{Object: o, ResourceVersion: v, Absent: v == ""})
	}
	return items, true
}

func (f *files) Watching() error { return nil }
func (f *files) Ready() error    { return nil }

func version(o watcher.Object) string {
	var id struct{ Path string }
	if json.Unmarshal([]byte(o.IdentityJSON), &id) != nil {
		return ""
	}
	fi, err := os.Stat(id.Path)
	if err != nil {
		return ""
	}
	return fi.ModTime().UTC().Format(time.RFC3339)
}

// A watcher is an engine client, a feed and an input.
func ExampleInput() {
	dir, _ := os.MkdirTemp("", "example")
	defer func() { _ = os.RemoveAll(dir) }()
	path := filepath.Join(dir, "motd")
	file := watcher.Object{ResourceType: "local_file", IdentityJSON: fmt.Sprintf(`{"path":%q}`, path)}

	// The engine, in memory. It asks for one file.
	engine := signalstest.New("my-host", false)
	engine.SetWatchSet("hashicorp/local", file)
	server := httptest.NewServer(engine)
	defer server.Close()

	client, err := signals.New(signals.Config{URL: server.URL, Source: "my-host"})
	if err != nil {
		panic(err)
	}
	f, err := feed.New(feed.Config{Provider: "hashicorp/local", Source: "my-host",
		CoalesceWindow: 10 * time.Millisecond, Logger: slog.New(slog.DiscardHandler)}, client)
	if err != nil {
		panic(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = f.Run(ctx, &files{sink: f}) }()

	engine.Await(5*time.Second, func() bool { return len(engine.Resyncs()) > 0 })
	fmt.Println("absent at first:", engine.Resyncs()[0].Items[0].Absent)

	_ = os.WriteFile(path, []byte("hello"), 0o600)
	engine.Await(5*time.Second, func() bool { return len(engine.Signals()) > 0 })
	fmt.Println("the signal is for the file:", engine.Signals()[0].Object == file)
	cancel()
	<-done

	// Output:
	// absent at first: true
	// the signal is for the file: true
}
