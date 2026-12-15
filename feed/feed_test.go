package feed

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/turfbuild/turf-watcher-go/signals"
	"github.com/turfbuild/turf-watcher-go/signalstest"
	"github.com/turfbuild/turf-watcher-go/watcher"
)

const (
	provider = "hashicorp/example"
	// canonical is how the engine spells provider, and so how every event
	// names it once a watch set has been read.
	canonical = "registry.opentofu.org/hashicorp/example"
	source    = "test-source"
)

// id is an object the tests watch.
func id(name string) watcher.Object { return typed("example_thing", name) }

func typed(typ, name string) watcher.Object {
	return watcher.Object{ResourceType: typ, IdentityJSON: fmt.Sprintf(`{"account":"1","name":%q}`, name)}
}

type harness struct {
	t    *testing.T
	eng  *signalstest.Server
	f    *Feed
	stop func() // ends Run and waits for it
}

// start runs a feed against the in-memory endpoint, over HTTP through the real
// client. attach gives the input its sink.
func start(t *testing.T, cfg Config, limits signals.Limits, attach func(Sink) Input) *harness {
	t.Helper()
	h := &harness{t: t, eng: signalstest.New(source, false)}
	// With no set at all the endpoint answers an empty one, built. Until the
	// test sets one, there is nothing to apply.
	h.eng.SetUnbuilt(provider)
	srv := httptest.NewServer(h.eng)
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
		if v := h.eng.Violations(); len(v) > 0 {
			t.Errorf("the feed broke the endpoint's contract: %v", v)
		}
	})
	eng, err := signals.New(signals.Config{URL: srv.URL, Source: source, Limits: limits})
	if err != nil {
		t.Fatal(err)
	}
	h.f, h.stop = run(t, cfg, eng, attach)
	return h
}

func run(t *testing.T, cfg Config, eng watcher.Engine, attach func(Sink) Input) (*Feed, func()) {
	t.Helper()
	if cfg.Provider == "" {
		cfg.Provider = provider
	}
	if cfg.Source == "" {
		cfg.Source = source
	}
	cfg.CoalesceWindow = 10 * time.Millisecond
	if cfg.MinBackoff == 0 {
		cfg.MinBackoff, cfg.MaxBackoff = 5*time.Millisecond, 20*time.Millisecond
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = time.Hour
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	f, err := New(cfg, eng)
	if err != nil {
		t.Fatal(err)
	}
	in := attach(f)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := f.Run(ctx, in); err != nil {
			t.Error(err)
		}
	}()
	stop := func() { cancel(); <-done }
	t.Cleanup(stop)
	return f, stop
}

// startList runs a feed whose input holds these objects, all at version 1.
func startList(t *testing.T, cfg Config, names ...string) (*harness, *listInput) {
	t.Helper()
	in := newListInput(t, names...)
	return start(t, cfg, signals.Limits{}, in.attach), in
}

func newListInput(t *testing.T, names ...string) *listInput {
	in := &listInput{contract: contract{t: t}, objects: map[watcher.Object]string{}}
	for _, n := range names {
		in.objects[id(n)] = "1"
	}
	return in
}

func (in *listInput) attach(s Sink) Input { in.sink = s; return in }

func startTail(t *testing.T, cfg Config) (*harness, *tailInput) {
	t.Helper()
	in := &tailInput{contract: contract{t: t}}
	return start(t, cfg, signals.Limits{}, func(s Sink) Input { in.sink = s; return in }), in
}

func (h *harness) await(what string, cond func() bool) {
	h.t.Helper()
	if !h.eng.Await(5*time.Second, cond) {
		h.t.Fatalf("timed out waiting for %s; signals %+v, resyncs %+v, stats %+v", what, h.eng.Signals(), h.eng.Resyncs(), h.f.Stats())
	}
}

// awaitResync waits for a resync, after the first `after`, satisfying cond.
func (h *harness) awaitResync(after int, cond func([]watcher.ResyncItem) bool) []watcher.ResyncItem {
	h.t.Helper()
	var got []watcher.ResyncItem
	h.await("a resync", func() bool {
		rs := h.eng.Resyncs()
		for _, r := range rs[min(after, len(rs)):] {
			if cond(r.Items) {
				got = r.Items
				return true
			}
		}
		return false
	})
	return got
}

func anyItems([]watcher.ResyncItem) bool { return true }

func at(rv string, n int) func([]watcher.ResyncItem) bool {
	return func(items []watcher.ResyncItem) bool {
		for _, it := range items {
			if it.ResourceVersion != rv {
				return false
			}
		}
		return len(items) == n
	}
}

// awaitSignal waits for a signal on an object.
func (h *harness) awaitSignal(o watcher.Object) watcher.Signal {
	h.t.Helper()
	var got watcher.Signal
	h.await("a signal on "+o.ResourceType+" "+o.IdentityJSON, func() bool {
		for _, s := range h.eng.Signals() {
			if s.Object == o {
				got = s
				return true
			}
		}
		return false
	})
	return got
}

// awaitReady waits until Ready answers as want (nil for "", or an error
// containing want).
func (h *harness) awaitReady(want string) {
	h.t.Helper()
	h.await("readiness "+want, func() bool {
		err := h.f.Ready()
		if want == "" {
			return err == nil
		}
		return err != nil && strings.Contains(err.Error(), want)
	})
}

// The whole path: the set reaches the input, its startup resync the engine,
// and a change arrives as a signal, naming the engine's spelling of the
// provider type throughout.
func TestSignalsAndResyncs(t *testing.T) {
	h, in := startList(t, Config{}, "a")
	if n := len(h.eng.Resyncs()); n != 0 {
		t.Fatalf("%d resyncs before a watch set", n)
	}
	h.eng.SetWatchSet(provider, id("a"), id("gone"))
	items := h.awaitResync(0, anyItems)
	if want := []watcher.ResyncItem{{Object: id("a"), ResourceVersion: "1"}, {Object: id("gone"), Absent: true}}; !reflect.DeepEqual(items, want) {
		t.Fatalf("first resync = %+v", items)
	}
	if got := in.requests()[0].Reasons; !reflect.DeepEqual(got, []Reason{{Startup, fmt.Sprintf("version %d", h.eng.Version())}}) {
		t.Errorf("first resync's reasons = %v", got)
	}
	in.move(id("a"), "2")
	s := h.awaitSignal(id("a"))
	if s.ResourceVersion != "2" || s.Echo || !reflect.DeepEqual(s.Managers, []string{"someone"}) ||
		!reflect.DeepEqual(s.Kinds, []watcher.ChangeKind{watcher.Spec}) || s.ObservedAt.IsZero() {
		t.Errorf("signal = %+v", s)
	}
	if ps := h.eng.SignalProviders(); ps[0] != canonical {
		t.Errorf("signal names provider %q, want %q", ps[0], canonical)
	}

	// A changed set is applied, and resynced for its own reason.
	n := len(h.eng.Resyncs())
	h.eng.SetWatchSet(provider, id("a"))
	h.awaitResync(n, at("2", 1))
	if reqs := in.requests(); !reqs[len(reqs)-1].Has(WatchSet) {
		t.Errorf("the second set's resync was asked for by %v", reqs[len(reqs)-1])
	}
}

// While the engine is down signals queue; past the outage window they are
// dropped, and a resync goes out when it is back.
func TestEngineOutageFallsBackToResync(t *testing.T) {
	h, in := startList(t, Config{OutageResync: 100 * time.Millisecond}, "a")
	h.eng.SetWatchSet(provider, id("a"))
	h.awaitResync(0, anyItems)

	h.eng.SetDown(true)
	n := len(h.eng.Resyncs())
	in.move(id("a"), "2")
	h.await("the queue to be dropped", func() bool {
		h.f.q.mu.Lock()
		defer h.f.q.mu.Unlock()
		return h.f.q.resync.Has(Outage)
	})
	h.eng.SetDown(false)
	h.awaitResync(n, at("2", 1))
	if ss := h.eng.Signals(); len(ss) != 0 {
		t.Errorf("signals survived the outage window: %+v", ss)
	}
}

// An input that replays a log is asked to once, when the engine is back, not
// at every retry; it is told how far to go, and nothing is lost.
func TestOutageReplays(t *testing.T) {
	h, in := startTail(t, Config{OutageResync: 100 * time.Millisecond})
	h.eng.SetWatchSet(provider, id("a"), id("b"), id("c"))
	h.await("startup", func() bool { return len(in.requests()) == 1 })

	in.write(change{id: id("c"), rv: "0", at: sec(1)})
	h.awaitSignal(id("c"))
	h.eng.SetDown(true)
	// Someone's write to a, then the provider's. Merged, they are no echo, and
	// a replay from the second alone would be one.
	in.write(change{id: id("a"), rv: "1", at: sec(10)})
	in.write(change{id: id("a"), rv: "2", at: sec(20), echo: true})
	in.write(change{id: id("b"), rv: "1", at: sec(15)})
	h.await("the queue to be dropped", func() bool {
		h.f.q.mu.Lock()
		defer h.f.q.mu.Unlock()
		return h.f.q.resync.Dropped >= 2
	})
	time.Sleep(100 * time.Millisecond) // several retries
	if n := len(in.requests()); n != 1 {
		t.Errorf("asked to replay %d times while the engine was down", n-1)
	}
	h.eng.SetDown(false)
	a, b := h.awaitSignal(id("a")), h.awaitSignal(id("b"))
	if a.ResourceVersion != "2" || a.Echo || b.ResourceVersion != "1" {
		t.Errorf("after the outage: a %+v, b %+v", a, b)
	}
	reqs := in.requests()
	if len(reqs) != 2 || !reqs[1].Has(Outage) || reqs[1].Dropped != 2 || !reqs[1].Since.Equal(sec(10)) {
		t.Errorf("requests = %+v", reqs)
	}
	// It recovered by signals alone: no resync went out.
	if rs := h.eng.Resyncs(); len(rs) != 0 {
		t.Errorf("resyncs = %+v", rs)
	}
	if n := len(h.eng.Signals()); n != 3 {
		t.Errorf("%d signals; the one delivered before the outage is not to be replayed", n)
	}
}

// What a replaying input reports is only what it cannot see.
func TestPartialResync(t *testing.T) {
	in := &tailInput{contract: contract{t: t}, uncovered: []watcher.Object{id("b")}}
	h := start(t, Config{}, signals.Limits{}, func(s Sink) Input { in.sink = s; return in })
	h.eng.SetWatchSet(provider, id("a"), id("b"))
	items := h.awaitResync(0, anyItems)
	if want := []watcher.ResyncItem{{Object: id("b"), Uncovered: true, Reason: "denied"}}; !reflect.DeepEqual(items, want) {
		t.Errorf("items = %+v", items)
	}
}

// A queue overflow ends in a resync, not a blocked input.
func TestOverflowResyncs(t *testing.T) {
	names := []string{"d0", "d1", "d2", "d3", "d4"}
	h, in := startList(t, Config{MaxPending: 2}, names...)
	ids := make([]watcher.Object, len(names))
	for i, n := range names {
		ids[i] = id(n)
	}
	h.eng.SetWatchSet(provider, ids...)
	h.awaitResync(0, anyItems)
	h.eng.SetDown(true) // hold the queue so it fills
	n := len(h.eng.Resyncs())
	for _, x := range ids {
		in.move(x, "2")
	}
	h.eng.SetDown(false)
	h.awaitResync(n, at("2", 5))
	if got := len(h.eng.Signals()); got > 2 {
		t.Errorf("%d signals sent; the queue holds 2", got)
	}
	if req := in.requests()[1]; !req.Has(Overflow) || req.Dropped != 3 || req.Since.IsZero() {
		t.Errorf("request = %+v", req)
	}
}

// A replay larger than the queue gets through, because each one starts where
// the last overflowed.
func TestOverflowingReplayFinishes(t *testing.T) {
	h, in := startTail(t, Config{MaxPending: 2})
	var ids []watcher.Object
	for i := range 7 {
		ids = append(ids, id(fmt.Sprintf("d%d", i)))
	}
	h.eng.SetWatchSet(provider, ids...)
	h.await("startup", func() bool { return len(in.requests()) == 1 })
	for i, x := range ids {
		in.write(change{id: x, rv: "1", at: sec(i)})
	}
	for _, x := range ids {
		h.awaitSignal(x)
	}
}

// An unbuilt watch set is polled, never applied, until the engine's table is
// built.
func TestUnbuiltWatchSetIsPolled(t *testing.T) {
	h, in := startList(t, Config{}, "a")
	calls := len(h.eng.WatchSetCalls())
	h.await("several polls", func() bool { return len(h.eng.WatchSetCalls()) > calls+4 })
	if n, _ := in.counts(); n != 0 || len(h.eng.Resyncs()) != 0 {
		t.Fatalf("%d sets applied and %d resyncs before the table was built", n, len(h.eng.Resyncs()))
	}
	h.eng.SetWatchSetSilently(provider, id("a")) // built; only a poll sees it
	h.awaitResync(0, at("1", 1))
	if n := h.eng.UnbuiltResyncs(); n != 0 {
		t.Errorf("%d resyncs reached an unbuilt engine", n)
	}
}

// Heartbeats flow on their interval once a watch set is applied, an empty one
// too, while the input says it is watching.
func TestHeartbeat(t *testing.T) {
	h, _ := startList(t, Config{HeartbeatInterval: 20 * time.Millisecond})
	h.eng.SetWatchSet(provider)
	h.await("three heartbeats", func() bool { return h.eng.Heartbeats() >= 3 })
}

// A heartbeat is a claim of coverage, so none goes out while the input is not
// watching. Readiness has no say in it.
func TestHeartbeatIsGated(t *testing.T) {
	in := newListInput(t, "a")
	in.setState(errBlind, nil)
	h := start(t, Config{HeartbeatInterval: 10 * time.Millisecond}, signals.Limits{}, in.attach)
	h.eng.SetWatchSet(provider, id("a"))
	h.awaitResync(0, anyItems)
	h.awaitReady("")
	time.Sleep(60 * time.Millisecond)
	if n := h.eng.Heartbeats(); n != 0 {
		t.Fatalf("%d heartbeats while the input was not watching", n)
	}

	// Watching, though not ready: the Kubernetes watcher heartbeats while an
	// informer syncs.
	in.setState(nil, fmt.Errorf("informer has not synced"))
	h.await("heartbeats", func() bool { return h.eng.Heartbeats() >= 2 })
	h.awaitReady("has not synced")

	// Blind again: at most the one under way still goes out.
	in.setState(errBlind, nil)
	n := h.eng.Heartbeats()
	time.Sleep(60 * time.Millisecond)
	if got := h.eng.Heartbeats(); got > n+1 {
		t.Errorf("%d heartbeats after the input stopped watching", got-n)
	}
}

// An answer carrying another watch set version than the one held cuts a long
// poll whose wake-up was lost: a heartbeat's, and a signal's.
func TestAnswerRefetchesAStaleWatchSet(t *testing.T) {
	for _, by := range []string{"heartbeat", "signal"} {
		t.Run(by, func(t *testing.T) {
			cfg := Config{}
			if by == "heartbeat" {
				cfg.HeartbeatInterval = 20 * time.Millisecond
			}
			h, in := startList(t, cfg, "a", "b")
			h.eng.SetWatchSet(provider, id("a"))
			h.awaitResync(0, anyItems)
			n := len(h.eng.Resyncs())
			h.eng.SetWatchSetSilently(provider, id("a"), id("b"))
			if by == "signal" {
				in.move(id("a"), "2")
				h.awaitSignal(id("a"))
			}
			h.awaitResync(n, func(it []watcher.ResyncItem) bool { return len(it) == 2 })
			if v := h.f.Stats().Version; v != h.eng.Version() {
				t.Errorf("held version = %d, want %d", v, h.eng.Version())
			}
		})
	}
}

// A resync larger than a post's item bound goes in several resync events,
// together the whole set, in order.
func TestResyncIsChunked(t *testing.T) {
	in := newListInput(t)
	h := start(t, Config{}, signals.Limits{ResyncItems: 2}, in.attach)
	var ids []watcher.Object
	for i := range 5 {
		ids = append(ids, id(fmt.Sprintf("d%d", i)))
	}
	h.eng.SetWatchSet(provider, ids...)
	h.await("three resync events", func() bool { return len(h.eng.Resyncs()) >= 3 })
	var got []watcher.Object
	for i, r := range h.eng.Resyncs()[:3] {
		if want := []int{2, 2, 1}[i]; len(r.Items) != want {
			t.Errorf("chunk %d has %d items, want %d", i, len(r.Items), want)
		}
		for _, it := range r.Items {
			got = append(got, it.Object)
		}
	}
	if !reflect.DeepEqual(got, ids) {
		t.Errorf("chunks together = %v", got)
	}
}

// A watch set version that moves with the same objects (the version is
// the source's) is not applied again, and costs no resync.
func TestIdenticalWatchSetSkipsResync(t *testing.T) {
	h, in := startList(t, Config{}, "a")
	h.eng.SetWatchSet(provider, id("a"))
	h.awaitResync(0, anyItems)
	h.eng.SetWatchSet(provider, id("a"))
	h.await("the new version", func() bool { return h.f.Stats().Version == h.eng.Version() })
	time.Sleep(50 * time.Millisecond)
	if n, _ := in.counts(); n != 1 || len(h.eng.Resyncs()) != 1 {
		t.Errorf("an identical watch set: %d applied, resyncs %+v", n, h.eng.Resyncs())
	}
}

// Two resource types with one identity are two objects: each has its own
// signals, version and coverage, and neither stands in for the other.
func TestTypesOfOneIdentityStayApart(t *testing.T) {
	bucket, versioning, policy := typed("example_bucket", "b"), typed("example_bucket_versioning", "b"), typed("example_bucket_policy", "b")
	in := newListInput(t)
	in.objects[bucket], in.objects[versioning] = "1", "1"
	in.denied = map[watcher.Object]bool{versioning: true}
	h := start(t, Config{}, signals.Limits{}, in.attach)
	h.eng.SetWatchSet(provider, bucket, versioning)
	want := []watcher.ResyncItem{{Object: bucket, ResourceVersion: "1"}, {Object: versioning, Uncovered: true, Reason: "denied"}}
	if items := h.awaitResync(0, anyItems); !reflect.DeepEqual(items, want) {
		t.Errorf("first resync = %+v", items)
	}

	// Moved within one window: the queue does not merge them.
	in.move(bucket, "2")
	in.move(versioning, "3")
	if a, b := h.awaitSignal(bucket), h.awaitSignal(versioning); a.ResourceVersion != "2" || b.ResourceVersion != "3" {
		t.Errorf("signals %+v and %+v", a, b)
	}

	// A third type on the same identity is another object to watch.
	h.eng.SetWatchSet(provider, bucket, policy, versioning)
	h.awaitResync(1, func(it []watcher.ResyncItem) bool { return len(it) == 3 && it[1].Object == policy && it[1].Absent })
	if n, _ := in.counts(); n != 2 {
		t.Errorf("%d sets applied, want 2", n)
	}
}

// An engine that serves identities without resource types is too old. The
// watcher watches nothing, says why, claims nothing by a heartbeat, and starts
// over once the engine is upgraded.
func TestEngineTooOld(t *testing.T) {
	in := newListInput(t, "a")
	h := start(t, Config{HeartbeatInterval: 10 * time.Millisecond}, signals.Limits{}, in.attach)
	h.eng.SetWatchSet(provider) // empty: an older engine cannot be told apart yet
	h.await("a heartbeat", func() bool { return h.eng.Heartbeats() > 0 })
	typeless := []watcher.WatchItem{{Object: watcher.Object{IdentityJSON: id("a").IdentityJSON}}}
	h.eng.SetItems(provider, true, typeless)
	h.awaitReady("Turf 1.7.1 or later")
	n := h.eng.Heartbeats()
	time.Sleep(60 * time.Millisecond)
	if got := h.eng.Heartbeats(); got > n+1 { // one may have been under way
		t.Errorf("%d heartbeats to an engine too old", got-n)
	}
	if applies, stops := in.counts(); applies != 1 || stops != 1 {
		t.Errorf("%d sets applied and %d stops; want the empty set's, then a stop", applies, stops)
	}

	h.eng.SetWatchSet(provider, id("a")) // upgraded
	h.awaitResync(0, at("1", 1))
	h.awaitReady("")
	n = h.eng.Heartbeats()
	h.await("heartbeats", func() bool { return h.eng.Heartbeats() > n })

	h.eng.SetItems(provider, true, typeless) // and back
	h.awaitReady("Turf 1.7.1 or later")
	h.await("the input to stop", func() bool { _, stops := in.counts(); return stops == 2 })
}

// A watcher that starts against an engine too old never heartbeats, not even
// once before it has read the watch set.
func TestNoHeartbeatBeforeTheEngineAnswers(t *testing.T) {
	eng := signalstest.New(source, false)
	eng.SetItems(provider, true, []watcher.WatchItem{{Object: watcher.Object{IdentityJSON: id("a").IdentityJSON}}})
	srv := httptest.NewServer(eng)
	t.Cleanup(func() { srv.CloseClientConnections(); srv.Close() })
	client, err := signals.New(signals.Config{URL: srv.URL, Source: source})
	if err != nil {
		t.Fatal(err)
	}
	in := newListInput(t, "a")
	f, stop := run(t, Config{HeartbeatInterval: 5 * time.Millisecond}, client, in.attach)
	h := &harness{t: t, eng: eng, f: f, stop: stop}
	h.awaitReady("Turf 1.7.1 or later")
	time.Sleep(50 * time.Millisecond)
	if n := eng.Heartbeats(); n != 0 {
		t.Errorf("%d heartbeats", n)
	}
}

// An item that was uncovered and can be seen again goes out as any other. The
// engine learns from it that the object is covered.
func TestCoveredAgain(t *testing.T) {
	in := newListInput(t, "a", "b")
	in.denied = map[watcher.Object]bool{id("b"): true}
	h := start(t, Config{}, signals.Limits{}, in.attach)
	h.eng.SetWatchSet(provider, id("a"), id("b"))
	if items := h.awaitResync(0, anyItems); !items[1].Uncovered {
		t.Fatalf("first resync = %+v", items)
	}
	in.objMu.Lock()
	in.denied = nil
	in.objMu.Unlock()
	h.f.RequestResync(Reason{Cause: Relist})
	if items := h.awaitResync(1, anyItems); !reflect.DeepEqual(items[1], watcher.ResyncItem{Object: id("b"), ResourceVersion: "1"}) {
		t.Errorf("second resync = %+v", items)
	}
}

// Signals the engine could not take while a workspace was building its
// identity table are sent again once the watch set moves, even when the move
// leaves the objects as they were.
func TestBuildingResendsAfterTheWatchSetMoves(t *testing.T) {
	h, in := startList(t, Config{}, "a")
	h.eng.SetWatchSet(provider, id("a"))
	h.awaitResync(0, anyItems)

	h.eng.SetBuilding(1)
	in.move(id("a"), "2")
	h.await("the signal to be held", func() bool { return h.f.Stats().Held == 1 })
	time.Sleep(50 * time.Millisecond)
	if ss := h.eng.Signals(); len(ss) != 0 {
		t.Fatalf("the endpoint took signals while building: %+v", ss)
	}

	h.eng.SetWatchSet(provider, id("a")) // the table is built: the version moves
	if s := h.awaitSignal(id("a")); s.ResourceVersion != "2" {
		t.Errorf("resent signal = %+v", s)
	}
	if held := h.f.Stats().Held; held != 0 {
		t.Errorf("%d signals still held", held)
	}
}

// A batch answered as building after the watch set has already moved is
// queued again at once: the move it would wait for is past.
func TestBuildingAnswerAfterTheMove(t *testing.T) {
	f, err := New(Config{Provider: provider, Source: source, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}, stubEngine{})
	if err != nil {
		t.Fatal(err)
	}
	batch := []entry{{Signal: sig("a", "1", 1, nil), since: sec(1)}}
	f.haveSet, f.version = true, 6
	f.hold(batch, 5)
	if f.q.len() != 1 || len(f.held) != 0 {
		t.Errorf("posted at 5, held at 6: %d queued, %d held", f.q.len(), len(f.held))
	}
	f.q.take(1)
	f.hold(batch, 6)
	if f.q.len() != 0 || len(f.held) != 1 {
		t.Errorf("posted at 6, held at 6: %d queued, %d held", f.q.len(), len(f.held))
	}
}

type stubEngine struct{ watcher.Engine }

// A drift source that is not registered (404), or credentials refused (401,
// 403), stop the input and make the watcher unready; taken again, it watches
// and resyncs from scratch.
func TestRefusalStopsAndRecovers(t *testing.T) {
	for _, tc := range []struct {
		name, why string
		refuse    func(*signalstest.Server, bool)
	}{
		{"404", "not registered", func(e *signalstest.Server, on bool) { e.SetRegistered(!on) }},
		{"401", "credentials", func(e *signalstest.Server, on bool) { e.SetStatus(map[bool]int{true: http.StatusUnauthorized}[on]) }},
		{"403", "credentials", func(e *signalstest.Server, on bool) { e.SetStatus(map[bool]int{true: http.StatusForbidden}[on]) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, in := startList(t, Config{}, "a")
			h.eng.SetWatchSet(provider, id("a"))
			h.awaitResync(0, anyItems)
			h.awaitReady("")

			tc.refuse(h.eng, true) // wakes the long poll, which answers it
			h.awaitReady(tc.why)
			h.await("the input to stop", func() bool { _, stops := in.counts(); return stops == 1 })
			if s := h.f.Stats(); s.Items != 0 {
				t.Errorf("stats while refused = %+v", s)
			}

			n := len(h.eng.Resyncs())
			tc.refuse(h.eng, false)
			h.awaitResync(n, at("1", 1))
			h.awaitReady("")
			if applies, stops := in.counts(); applies != 2 || stops != 1 {
				t.Errorf("%d applies and %d stops, want 2 and 1", applies, stops)
			}
			if reqs := in.requests(); !reqs[len(reqs)-1].Has(Startup) {
				t.Errorf("the resync after the refusal was asked for by %v", reqs[len(reqs)-1])
			}
		})
	}
}

// A signal the engine refuses is lost, and the resync after the refusal says
// so, so that an input that replays a log goes back for it.
func TestRefusedSignalIsReplayed(t *testing.T) {
	h, in := startTail(t, Config{})
	h.eng.SetWatchSet(provider, id("a"))
	h.await("startup", func() bool { return len(in.requests()) == 1 })
	h.eng.SetBuilding(1)
	in.write(change{id: id("a"), rv: "1", at: sec(5)})
	h.await("the signal to be held", func() bool { return h.f.Stats().Held == 1 })
	h.eng.SetStatus(http.StatusUnauthorized)
	in.write(change{id: id("a"), rv: "2", at: sec(9)})
	h.awaitReady("credentials")
	h.await("the loss to be counted", func() bool {
		h.f.q.mu.Lock()
		defer h.f.q.mu.Unlock()
		return h.f.q.resync.Dropped == 2
	})
	h.eng.SetStatus(0)
	if s := h.awaitSignal(id("a")); s.ResourceVersion != "2" {
		t.Errorf("replayed signal = %+v", s)
	}
	if req := in.requests()[1]; !req.Has(Startup) || !req.Since.Equal(sec(5)) {
		t.Errorf("request = %+v", req)
	}
}

// A long poll answered as capped waits CappedWait before asking again.
func TestCappedLongPollWaits(t *testing.T) {
	h, _ := startList(t, Config{CappedWait: 100 * time.Millisecond}, "a")
	h.eng.SetWatchSet(provider, id("a"))
	h.awaitResync(0, anyItems)
	h.eng.SetCapped(true)
	h.eng.SetWatchSet(provider, id("a")) // wakes the poll under way
	n := len(h.eng.WatchSetCalls())
	time.Sleep(350 * time.Millisecond)
	if got := len(h.eng.WatchSetCalls()) - n; got < 1 || got > 6 {
		t.Errorf("%d watch set reads in 350 ms while capped; want a pause between them", got)
	}
}

// Before any watch set there is no heartbeat, and readiness waits for the
// first one. Events then name the provider as the engine spells it.
func TestNotReadyBeforeTheWatchSet(t *testing.T) {
	h, _ := startList(t, Config{HeartbeatInterval: 20 * time.Millisecond})
	h.awaitReady("no watch set")
	time.Sleep(60 * time.Millisecond)
	if n := h.eng.Heartbeats(); n != 0 {
		t.Errorf("%d heartbeats before any watch set", n)
	}
	h.eng.SetWatchSet(provider)
	h.awaitReady("")
	h.await("the engine's spelling", func() bool {
		hb := h.eng.HeartbeatEvents()
		return len(hb) > 0 && hb[len(hb)-1].Provider == canonical
	})
}

// Ready has an answer before Run, and names the source, since one process may
// run several feeds.
func TestReadyBeforeRun(t *testing.T) {
	f, err := New(Config{Provider: provider, Source: source}, stubEngine{})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Ready(); err == nil || err.Error() != "test-source hashicorp/example: not started" {
		t.Errorf("Ready() = %v", err)
	}
}

func TestNewAndRunValidate(t *testing.T) {
	for _, cfg := range []Config{{Source: source}, {Provider: provider}} {
		if _, err := New(cfg, stubEngine{}); err == nil {
			t.Errorf("New(%+v) accepted", cfg)
		}
	}
	if _, err := New(Config{Provider: provider, Source: source}, nil); err == nil {
		t.Error("New without an engine accepted")
	}
	f, _ := New(Config{Provider: provider, Source: source}, stubEngine{})
	if err := f.Run(context.Background(), nil); err == nil {
		t.Error("Run without an input accepted")
	}
}

// The periodic resync reaches the input by name, since some use it to look
// again for what they could not find.
func TestPeriodicResync(t *testing.T) {
	h, in := startList(t, Config{ResyncInterval: 30 * time.Millisecond}, "a")
	time.Sleep(40 * time.Millisecond)
	if n := len(in.requests()); n != 0 {
		t.Errorf("%d resyncs asked for before a watch set", n)
	}
	h.eng.SetWatchSet(provider, id("a"))
	h.await("a periodic resync", func() bool {
		for _, r := range in.requests() {
			if r.Has(Periodic) {
				return true
			}
		}
		return false
	})
}

// Run stops the input on its way out, if it had anything to watch.
func TestRunStopsTheInput(t *testing.T) {
	h, in := startList(t, Config{}, "a")
	h.eng.SetWatchSet(provider, id("a"))
	h.awaitResync(0, anyItems)
	h.stop()
	if _, stops := in.counts(); stops != 1 {
		t.Errorf("%d stops", stops)
	}
	h, in = startList(t, Config{}, "a")
	h.stop()
	if _, stops := in.counts(); stops != 0 {
		t.Errorf("%d stops with nothing applied", stops)
	}
}

// Feeds for two drift sources and two provider types share one process and
// one set of metrics, and stay apart.
func TestSeveralFeeds(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)
	var hs []*harness
	var ins []*listInput
	engines := map[string]*signalstest.Server{}
	for _, fd := range []struct{ source, provider string }{{"east", provider}, {"west", provider}, {"west", "hashicorp/other"}} {
		eng := engines[fd.source]
		if eng == nil {
			eng = signalstest.New(fd.source, false)
			engines[fd.source] = eng
		}
		srv := httptest.NewServer(eng)
		t.Cleanup(func() { srv.CloseClientConnections(); srv.Close() })
		client, err := signals.New(signals.Config{URL: srv.URL, Source: fd.source})
		if err != nil {
			t.Fatal(err)
		}
		eng.SetWatchSet(fd.provider, id("a"))
		in := newListInput(t, "a")
		f, stop := run(t, Config{Source: fd.source, Provider: fd.provider, Metrics: m, HeartbeatInterval: time.Hour}, client, in.attach)
		hs, ins = append(hs, &harness{t: t, eng: eng, f: f, stop: stop}), append(ins, in)
	}
	for _, h := range hs {
		h.awaitReady("")
	}
	for i, h := range hs {
		h.await("its resync", func() bool { return len(ins[i].requests()) > 0 && h.f.Stats().Items == 1 })
	}
	ins[1].move(id("a"), "2")
	hs[1].awaitSignal(id("a"))
	// The endpoint has a signal before the feed has its answer, and counts it.
	sent := func() map[string]float64 {
		got := map[string]float64{}
		for name, series := range gather(t, reg) {
			for _, s := range series {
				if name == "turf_watcher_events_sent_total" && s.labels["type"] == "signal" {
					got[s.labels["source"]+" "+s.labels["provider"]] = s.value
				}
			}
		}
		return got
	}
	want := map[string]float64{"east " + provider: 0, "west " + provider: 1, "west hashicorp/other": 0}
	hs[1].await("the count", func() bool { return reflect.DeepEqual(sent(), want) })
	if n := len(engines["east"].Signals()); n != 0 {
		t.Errorf("%d signals reached the other source", n)
	}

	all := gather(t, reg)
	for name, series := range all {
		for _, s := range series {
			if s.labels["source"] == "" || s.labels["provider"] == "" {
				t.Errorf("%s has a series without a source or a provider: %v", name, s.labels)
			}
		}
	}
	for _, n := range []string{"turf_watcher_posts_total", "turf_watcher_events_sent_total", "turf_watcher_resyncs_total",
		"turf_watcher_watch_set_version", "turf_watcher_watch_set_items"} {
		if len(all[n]) == 0 {
			t.Errorf("no metric %s", n)
		}
	}
}

type series struct {
	labels map[string]string
	value  float64
}

// gather reads a registry's counters and gauges, by name.
func gather(t *testing.T, reg *prometheus.Registry) map[string][]series {
	t.Helper()
	fams, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string][]series{}
	for _, fam := range fams {
		for _, m := range fam.GetMetric() {
			s := series{labels: map[string]string{}, value: m.GetCounter().GetValue() + m.GetGauge().GetValue()}
			for _, l := range m.GetLabel() {
				s.labels[l.GetName()] = l.GetValue()
			}
			out[fam.GetName()] = append(out[fam.GetName()], s)
		}
	}
	return out
}

// Each signal delivered is logged at debug, and only then.
func TestSignalsAreLogged(t *testing.T) {
	var buf lockedBuffer
	h, in := startList(t, Config{Logger: slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))}, "a")
	h.eng.SetWatchSet(provider, id("a"))
	h.awaitResync(0, anyItems)
	in.move(id("a"), "2")
	h.awaitSignal(id("a"))
	h.await("the log line", func() bool { return strings.Contains(buf.String(), "msg=signal ") })
	for line := range strings.Lines(buf.String()) {
		if strings.Contains(line, "msg=signal ") {
			for _, want := range []string{"level=DEBUG", "provider=" + provider, "source=" + source, "kinds=[spec]", "rv=2", "managers=[someone]", "echo=false"} {
				if !strings.Contains(line, want) {
					t.Errorf("no %s in %s", want, line)
				}
			}
		}
	}
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

// A repeated warning is logged once an interval, and at debug in between.
func TestWarnLimiter(t *testing.T) {
	var buf bytes.Buffer
	l := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	w := warnLimiter{every: time.Hour, last: map[string]time.Time{}}
	w.log(l, slog.LevelWarn, "a", "m")
	w.log(l, slog.LevelWarn, "a", "m")
	w.log(l, slog.LevelWarn, "b", "m")
	if got := buf.String(); strings.Count(got, "level=WARN") != 2 || strings.Count(got, "level=DEBUG") != 1 {
		t.Errorf("logged:\n%s", got)
	}
}

// A route that admits the watch set and refuses posts makes the feed stop and
// start over on each refused heartbeat. It does so with backoff, not as fast as
// the watch set can be read again.
func TestPostOnlyRefusalBacksOff(t *testing.T) {
	eng := signalstest.New(source, false)
	eng.SetWatchSet(provider, id("a"))
	post, _ := signals.Paths(source, false)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == post {
			http.Error(w, "RBAC: access denied", http.StatusForbidden)
			return
		}
		eng.ServeHTTP(w, r)
	}))
	t.Cleanup(func() { srv.CloseClientConnections(); srv.Close() })
	client, err := signals.New(signals.Config{URL: srv.URL, Source: source})
	if err != nil {
		t.Fatal(err)
	}
	in := newListInput(t, "a")
	_, stop := run(t, Config{HeartbeatInterval: 10 * time.Millisecond, MinBackoff: 50 * time.Millisecond,
		MaxBackoff: 200 * time.Millisecond}, client, in.attach)
	time.Sleep(600 * time.Millisecond)
	stop()
	if applies, _ := in.counts(); applies > 12 {
		t.Errorf("%d sets applied in 600 ms against a route that refuses posts; want a pause between them", applies)
	}
}

// A signal or resync item the engine could not read is dropped alone; the rest
// go out.
func TestBadObjectIsDroppedAlone(t *testing.T) {
	h, in := startList(t, Config{}, "a")
	h.eng.SetWatchSet(provider, id("a"))
	h.awaitResync(0, anyItems)

	h.f.Signal(watcher.Signal{Object: watcher.Object{IdentityJSON: id("a").IdentityJSON}, ResourceVersion: "2"})
	h.f.Signal(watcher.Signal{Object: watcher.Object{ResourceType: id("a").ResourceType, IdentityJSON: `"a"`}, ResourceVersion: "2"})
	in.move(id("a"), "2")
	if s := h.awaitSignal(id("a")); s.ResourceVersion != "2" {
		t.Errorf("signal = %+v", s)
	}
	if v := h.eng.Violations(); len(v) != 0 {
		t.Errorf("violations: %v", v)
	}

	in.objMu.Lock()
	in.objects[watcher.Object{IdentityJSON: `{"account":"1","name":"typeless"}`}] = "1"
	in.objMu.Unlock()
	h.f.RequestResync(Reason{Cause: Periodic})
	h.awaitResync(1, func(it []watcher.ResyncItem) bool { return len(it) == 1 && it[0].Object == id("a") })
}

// Signals held while a workspace builds its table are coalesced by object, so
// a long build costs one entry per object, not one per event.
func TestHeldSignalsCoalesce(t *testing.T) {
	f, err := New(Config{Provider: provider, Source: source, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}, stubEngine{})
	if err != nil {
		t.Fatal(err)
	}
	f.haveSet, f.version = true, 5
	for i := 1; i <= 100; i++ {
		f.hold([]entry{{Signal: sig("a", fmt.Sprint(i), i, nil), since: sec(i)}}, 5)
	}
	f.hold([]entry{{Signal: sig("b", "1", 1, nil), since: sec(1)}}, 5)
	if len(f.held) != 2 || f.held[0].ResourceVersion != "100" || !f.held[0].since.Equal(sec(1)) {
		t.Errorf("held = %+v", f.held)
	}
}
