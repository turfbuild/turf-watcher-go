// Package feed is the half of a watcher that knows no platform: for one
// provider type of one drift source, it follows the engine's watch set, hands
// it to an Input, and delivers what the Input reports.
//
// Four goroutines matter. The watch-set loop long-polls the engine and gives
// the input each new set. The deliverer coalesces the queue on a short window
// and posts it, with backoff, falling back to a resync when it had to drop
// anything. The heartbeat says the watcher is alive, for as long as the input
// says it is watching. The resync loop asks for a resync now and then. Every
// post's answer carries the source's watch set version, and one that differs
// from the version held cuts the long poll short.
//
// A feed and its input are built in this order, since each needs the other:
//
//	f, err := feed.New(cfg, engine)
//	in := newInput(f) // f is the input's Sink
//	err = f.Run(ctx, in)
package feed

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/turfbuild/turf-watcher-go/watcher"
)

// Config is a feed's tuning. Provider and Source are required; other zero
// values take the defaults given.
type Config struct {
	// Provider is the provider type this feed watches for, as configured
	// (hashicorp/kubernetes). Once the engine has answered a watch set, the
	// feed posts the engine's spelling of it instead.
	Provider string
	// Source is the drift source, for logs, metrics and readiness. The
	// engine client decides where events go.
	Source string

	// CoalesceWindow is how long a signal waits for more events on the same
	// object before it is sent. 2 s.
	CoalesceWindow time.Duration
	// MaxPending bounds the queue, in distinct objects. Overflow drops to
	// a resync. 10,000.
	MaxPending int
	// MaxBatch bounds the signals one Post call takes from the queue. The
	// engine client splits a batch across posts at the endpoint's own bounds
	// either way. 1,000.
	MaxBatch int
	// HeartbeatInterval spaces heartbeats. 30 s.
	HeartbeatInterval time.Duration
	// ResyncInterval spaces the periodic resync. 10 min.
	ResyncInterval time.Duration
	// MinBackoff and MaxBackoff bound the retry delay on engine errors. 1 s
	// and 30 s.
	MinBackoff, MaxBackoff time.Duration
	// OutageResync is how long the engine may fail before the feed drops what
	// it has queued and resyncs when the engine is back. 2 min.
	OutageResync time.Duration
	// CappedWait is how long to wait after the engine answered a long poll
	// as capped (too many waiters) before asking again. 5 s.
	CappedWait time.Duration
	// WarnEvery spaces repeated warnings about the engine's counts (invalid
	// or unknown events). 1 min.
	WarnEvery time.Duration

	// Logger is slog's default when nil. The feed adds the provider type and
	// the source to every line.
	Logger *slog.Logger
	// Metrics are shared by every feed in the process. When nil, the feed
	// counts into metrics that are not registered anywhere.
	Metrics *Metrics
}

func (c Config) withDefaults() Config {
	def := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	def(&c.CoalesceWindow, 2*time.Second)
	def(&c.HeartbeatInterval, 30*time.Second)
	def(&c.ResyncInterval, 10*time.Minute)
	def(&c.MinBackoff, time.Second)
	def(&c.MaxBackoff, 30*time.Second)
	def(&c.OutageResync, 2*time.Minute)
	def(&c.CappedWait, 5*time.Second)
	def(&c.WarnEvery, time.Minute)
	if c.MaxPending <= 0 {
		c.MaxPending = 10000
	}
	if c.MaxBatch <= 0 {
		c.MaxBatch = 1000
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Metrics == nil {
		c.Metrics = NewMetrics(nil)
	}
	return c
}

// refusal is why the engine is refusing the watcher, if it is.
type refusal string

const (
	notRefused    refusal = ""
	notRegistered refusal = "not_registered"
	unauthorized  refusal = "unauthorized"
	engineTooOld  refusal = "engine_too_old"
)

// Feed feeds one provider type of one drift source. It is the Sink its Input
// reports to.
type Feed struct {
	cfg     Config
	engine  watcher.Engine
	log     *slog.Logger
	metrics feedMetrics
	q       *queue
	refetch chan struct{} // an answer carried another watch set version
	beatNow chan struct{} // the first watch set is applied; a heartbeat need not wait its turn
	warn    warnLimiter

	// inputMu keeps Apply, Stop and Resync apart, and haveSet in step with
	// them. It is taken before mu, never under it.
	inputMu sync.Mutex

	mu      sync.Mutex
	input   Input  // Run's
	wire    string // the provider type as posted: the engine's spelling once known
	haveSet bool   // a set is applied and the engine has not refused since
	version int64
	items   []watcher.WatchItem
	// held are signals the engine could not take because a workspace was
	// building its identity table; they are queued again when the watch set
	// version next moves.
	held    []entry
	refused refusal
}

var _ Sink = (*Feed)(nil)

// New builds a feed. It does nothing until Run.
func New(cfg Config, engine watcher.Engine) (*Feed, error) {
	switch {
	case cfg.Provider == "":
		return nil, errors.New("no provider type")
	case cfg.Source == "":
		return nil, errors.New("no drift source")
	case engine == nil:
		return nil, errors.New("no engine")
	}
	cfg = cfg.withDefaults()
	return &Feed{
		cfg: cfg, engine: engine, wire: cfg.Provider,
		log:     cfg.Logger.With("provider", cfg.Provider, "source", cfg.Source),
		metrics: feedMetrics{cfg.Metrics, cfg.Provider, cfg.Source},
		q:       newQueue(cfg.MaxPending),
		refetch: make(chan struct{}, 1),
		beatNow: make(chan struct{}, 1),
		warn:    warnLimiter{every: cfg.WarnEvery, last: map[string]time.Time{}},
	}, nil
}

// Signal implements Sink.
//
// A signal for an object the engine could not read (no resource type, or an
// identity that is not a JSON object) is dropped with a warning, so that one
// bug in the input does not hold up every other signal.
func (f *Feed) Signal(s watcher.Signal) {
	if err := s.Check(); err != nil {
		f.warnf("bad-signal", "dropping a signal the engine could not read; this is a bug in the watcher", "err", err)
		return
	}
	if s.ObservedAt.IsZero() {
		s.ObservedAt = time.Now()
	}
	f.q.add(s)
}

// RequestResync implements Sink.
func (f *Feed) RequestResync(r Reason) { f.q.requestResync(r) }

// Run feeds the engine from input until ctx ends. It returns nil then; it
// never returns early, since every failure it meets (the engine down or
// refusing) is one it retries. A feed is run once.
func (f *Feed) Run(ctx context.Context, input Input) error {
	if input == nil {
		return errors.New("no input")
	}
	f.mu.Lock()
	if f.input != nil {
		f.mu.Unlock()
		return errors.New("the feed has already run")
	}
	f.input = input
	f.mu.Unlock()
	f.log.Info("watching")

	var wg sync.WaitGroup
	for _, loop := range []func(context.Context){f.watchSetLoop, f.deliver, f.heartbeat, f.resyncLoop} {
		wg.Add(1)
		go func() { defer wg.Done(); loop(ctx) }()
	}
	wg.Wait()
	if f.applied() {
		input.Stop()
	}
	return nil
}

// Ready says whether the feed is watching: it has read a built watch set, the
// input is ready, and the engine's last word was not a refusal. The error
// says what is missing.
func (f *Feed) Ready() error {
	f.mu.Lock()
	input, refused, haveSet := f.input, f.refused, f.haveSet
	f.mu.Unlock()
	err := func() error {
		switch {
		case input == nil:
			return errors.New("not started")
		case refused == notRegistered:
			return errors.New("the drift source is not registered at the engine for this provider type")
		case refused == unauthorized:
			return errors.New("the engine refused the watcher's credentials")
		case refused == engineTooOld:
			return watcher.ErrEngineTooOld
		case !haveSet:
			return errors.New("no watch set read yet")
		}
		return input.Ready()
	}()
	if err != nil {
		return fmt.Errorf("%s %s: %w", f.cfg.Source, f.cfg.Provider, err)
	}
	return nil
}

// provider is the provider type as the next post names it.
func (f *Feed) provider() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.wire
}

func (f *Feed) applied() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.haveSet
}

func (f *Feed) heldVersion() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.version
}

// watchSetLoop follows the engine's watch set: a snapshot, then long polls.
// While the engine cannot answer, the input keeps watching what it has; while
// it refuses (not registered, unauthorized) or is too old to serve this
// watcher, the input is stopped.
//
// Until every workspace's identity table is built the snapshot is not Built,
// and the loop polls it with backoff instead of applying it: anything sent
// against it would be dropped. An answer to any post that carries a version
// other than the one held cuts the long poll short for a fresh snapshot
// (refetch), so a lost wake-up cannot leave the watcher on a stale set.
func (f *Feed) watchSetLoop(ctx context.Context) {
	since := int64(-1)
	var b backoff
	for ctx.Err() == nil {
		ws, refetched, err := f.poll(ctx, since)
		switch {
		case ctx.Err() != nil:
			return
		case refetched:
			f.log.Debug("re-reading the watch set from a snapshot")
			since = -1
			continue
		case f.refuse(err):
			since = -1
			sleep(ctx, b.next(f.cfg.MinBackoff, f.cfg.MaxBackoff))
			continue
		case err != nil:
			d := b.next(f.cfg.MinBackoff, f.cfg.MaxBackoff)
			f.log.Warn("cannot read the watch set; retrying", "err", err, "in", d)
			sleep(ctx, d)
			continue
		}
		f.accepted()
		if !ws.Built {
			d := b.next(f.cfg.MinBackoff, f.cfg.MaxBackoff)
			f.log.Info("the engine is still building an identity table; polling", "in", d)
			since = -1
			sleep(ctx, d)
			continue
		}
		b.reset()
		if since < 0 || ws.Version != since {
			since = ws.Version
			f.apply(ctx, ws)
		}
		if ws.Capped {
			f.log.Debug("the engine holds too many long polls; waiting before the next", "in", f.cfg.CappedWait)
			sleep(ctx, f.cfg.CappedWait)
		}
	}
}

// poll reads the watch set. refetched says that a refetch was asked for
// meanwhile, and so whatever came back is not to be used.
func (f *Feed) poll(ctx context.Context, since int64) (ws watcher.WatchSet, refetched bool, err error) {
	pollCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-f.refetch:
			refetched = true
			cancel()
		case <-stop:
		}
	}()
	ws, err = f.engine.WatchSet(pollCtx, f.provider(), since)
	close(stop)
	// Not before the goroutine is gone: it may have taken the request for a
	// refetch just as the poll answered, and that request must not be lost.
	<-done
	return ws, refetched, err
}

// cutPoll makes the watch-set loop start over from a snapshot.
func (f *Feed) cutPoll() {
	select {
	case f.refetch <- struct{}{}:
	default:
	}
}

// apply hands a watch set to the input, which asks for a resync once it can
// report on it. A version that moved also queues again any signals held while
// a workspace was building its identity table.
func (f *Feed) apply(ctx context.Context, ws watcher.WatchSet) {
	f.inputMu.Lock()
	defer f.inputMu.Unlock()
	f.mu.Lock()
	first := !f.haveSet
	same := !first && sameItems(f.items, ws.Items)
	var held []entry
	if first || ws.Version != f.version {
		held, f.held = f.held, nil
	}
	if ws.Provider != "" && ws.Provider != f.wire {
		f.log.Info("posting the provider type as the engine spells it", "engine", ws.Provider)
		f.wire = ws.Provider
	}
	f.version, f.items = ws.Version, ws.Items
	f.mu.Unlock()
	f.metrics.watchSet(ws.Version, len(ws.Items))
	if len(held) > 0 {
		f.log.Info("the watch set moved; sending again the signals held while the engine was building", "signals", len(held))
		f.q.putBack(held)
		f.q.poke()
	}
	if same {
		// The version moved for something this provider type does not see
		// (the version is the source's, not the type's): nothing to watch
		// differently, so no resync either.
		f.log.Debug("watch set version moved with the same items", "version", ws.Version)
		return
	}
	why := Reason{Cause: WatchSet, Detail: fmt.Sprintf("version %d", ws.Version)}
	if first {
		why.Cause = Startup
	}
	f.input.Apply(ctx, ws, why)
	f.mu.Lock()
	f.haveSet = true
	f.mu.Unlock()
	f.log.Info("watch set applied", "version", ws.Version, "items", len(ws.Items))
	if first {
		select {
		case f.beatNow <- struct{}{}:
		default:
		}
	}
}

// resyncLoop asks for the periodic resync.
func (f *Feed) resyncLoop(ctx context.Context) {
	for sleep(ctx, f.cfg.ResyncInterval) {
		if f.applied() {
			f.q.requestResync(Reason{Cause: Periodic})
		}
	}
}

// watching says whether a heartbeat would be true, or why not. None goes out
// before a watch set is applied: a watcher that watches nothing would have the
// engine read its objects less often on its word. That covers an engine too
// old for this watcher, which takes heartbeats as any other.
func (f *Feed) watching() error {
	if !f.applied() {
		return errors.New("no watch set applied yet")
	}
	return f.input.Watching()
}

func (f *Feed) heartbeat(ctx context.Context) {
	t := time.NewTicker(f.cfg.HeartbeatInterval)
	defer t.Stop()
	withheld := false
	var b backoff
	for {
		if why := f.watching(); why != nil {
			if !withheld {
				level := slog.LevelWarn
				if !f.applied() {
					level = slog.LevelInfo // nothing to watch yet
				}
				f.log.Log(ctx, level, "not watching; heartbeats wait until it is", "why", why)
			}
			withheld = true
		} else {
			if withheld {
				f.log.Info("watching; heartbeats go out")
			}
			withheld = false
			if f.beat(ctx) {
				// Refused: the watch set is read again at once, and its
				// answer pokes beatNow. Without a pause, a route that
				// admits the watch set and refuses posts would loop.
				if !sleep(ctx, b.next(f.cfg.MinBackoff, f.cfg.MaxBackoff)) {
					return
				}
				continue
			}
			b.reset()
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-f.beatNow:
		}
	}
}

// beat posts a heartbeat, and reports whether the engine refused it.
func (f *Feed) beat(ctx context.Context) bool {
	ans, err := f.post(ctx, watcher.Batch{Provider: f.provider(), Heartbeat: true, HeartbeatAt: time.Now()})
	switch {
	case ctx.Err() != nil:
	case f.refuse(err):
		f.cutPoll()
		return true
	case err != nil:
		f.log.Warn("heartbeat failed", "err", err)
	default:
		f.answered(ans)
	}
	return false
}

// deliver posts what the queue holds: signals first, then a resync if one is
// due, so a resync's resource versions are never older than a signal that
// precedes it.
func (f *Feed) deliver(ctx context.Context) {
	var b backoff
	var failingSince time.Time
	fail := func(what string, err error) {
		if f.refuse(err) {
			f.cutPoll()
			sleep(ctx, b.next(f.cfg.MinBackoff, f.cfg.MaxBackoff))
			return
		}
		now := time.Now()
		if failingSince.IsZero() {
			failingSince = now
		}
		if now.Sub(failingSince) >= f.cfg.OutageResync && f.q.len() > 0 {
			f.log.Warn("engine unreachable past the outage window; dropping queued signals for a resync", "for", now.Sub(failingSince).Round(time.Second))
			f.q.dropAll(Reason{Cause: Outage})
			// A new window, so that what arrives from here on is kept for as
			// long again rather than dropped at the next failure.
			failingSince = now
		}
		d := b.next(f.cfg.MinBackoff, f.cfg.MaxBackoff)
		f.log.Warn("delivery failed; retrying", "what", what, "err", err, "in", d)
		sleep(ctx, d)
	}
	ok := func() {
		b.reset()
		failingSince = time.Time{}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-f.q.wake:
		}
		// Let a burst on one object collapse into one signal.
		if !sleep(ctx, f.cfg.CoalesceWindow) {
			return
		}
		for ctx.Err() == nil {
			if batch := f.q.take(f.cfg.MaxBatch); len(batch) > 0 {
				if err := f.sendSignals(ctx, batch); err != nil {
					fail("signals", err)
					continue
				}
				ok()
				continue
			}
			req, due := f.q.takeResync()
			if !due {
				break
			}
			// After a failure, wait for the engine to answer something before
			// asking the input for a resync. One that replays a log would
			// otherwise do it again at every retry, into a queue that cannot
			// drain.
			if b.failing() {
				if _, err := f.engine.WatchSet(ctx, f.provider(), -1); err != nil {
					f.q.restore(req)
					fail("resync", err)
					continue
				}
			}
			if err := f.sendResync(ctx, req); err != nil {
				fail("resync", err)
				continue
			}
			ok()
		}
	}
}

// sendSignals posts a batch. On an error the batch is back in the queue, or
// counted as lost if the engine refused it.
func (f *Feed) sendSignals(ctx context.Context, batch []entry) error {
	signals := make([]watcher.Signal, len(batch))
	for i, e := range batch {
		signals[i] = e.Signal
	}
	version := f.heldVersion()
	ans, err := f.post(ctx, watcher.Batch{Provider: f.provider(), Signals: signals})
	if err != nil {
		if isRefusal(err) {
			f.q.lose(batch)
		} else {
			f.q.putBack(batch)
		}
		return err
	}
	for _, sg := range signals {
		// Metadata only: type, identity, kinds, version, managers.
		f.log.Debug("signal", "type", sg.ResourceType, "identity", sg.IdentityJSON, "kinds", sg.Kinds, "rv", sg.ResourceVersion,
			"managers", sg.Managers, "echo", sg.Echo)
	}
	f.answered(ans)
	f.logSignals(len(batch), ans)
	if ans.Signals.Building {
		f.hold(batch, version)
	}
	return nil
}

// readable drops, with a warning, the resync items the engine could not read,
// so that one bug in the input does not fail every resync.
func (f *Feed) readable(items []watcher.ResyncItem) []watcher.ResyncItem {
	out := items[:0:0]
	for _, it := range items {
		if err := it.Check(); err != nil {
			f.warnf("bad-resync-item", "dropping a resync item the engine could not read; this is a bug in the watcher", "err", err)
			continue
		}
		out = append(out, it)
	}
	return out
}

// sendResync asks the input to make good a loss, and posts its report if it
// has one. On an error the request is back in the queue.
func (f *Feed) sendResync(ctx context.Context, req ResyncRequest) error {
	at := time.Now()
	f.inputMu.Lock()
	if !f.applied() {
		// No watch set: the next one asks for its own resync, and is told
		// what was lost.
		f.q.restore(ResyncRequest{Dropped: req.Dropped, Since: req.Since})
		f.inputMu.Unlock()
		return nil
	}
	items, post := f.input.Resync(ctx, req)
	f.inputMu.Unlock()
	items = f.readable(items)
	if !post {
		f.log.Info("resync: nothing to report", "reason", req.String(), "dropped_signals", req.Dropped)
		return nil
	}
	ans, err := f.post(ctx, watcher.Batch{Provider: f.provider(), Resync: &watcher.Resync{Items: items, ObservedAt: at}})
	if err != nil {
		f.q.restore(req)
		return err
	}
	f.metrics.resync(req.Reasons[0].Cause)
	f.answered(ans)
	f.logResync(req, len(items), ans)
	return nil
}

// post sends a batch and counts it.
func (f *Feed) post(ctx context.Context, b watcher.Batch) (watcher.Answer, error) {
	ans, err := f.engine.Post(ctx, b)
	f.metrics.post(err, ans.Sent)
	return ans, err
}

// answered reads what every answer says beyond its counts: the source's
// watch set version, which cuts the long poll short when it is not the one
// held, and the refusals worth an operator's attention.
func (f *Feed) answered(a watcher.Answer) {
	f.metrics.answer(a)
	if a.HasVersion && f.applied() && a.WatchSetVersion != f.heldVersion() {
		f.cutPoll()
	}
	if a.Events.Invalid > 0 {
		f.warnf("events.invalid", "the engine refused some events as malformed or past a bound; check the drift source and the watcher's version",
			"invalid", a.Events.Invalid, "received", a.Events.Received)
	}
	if a.Signals.Invalid > 0 {
		f.warnf("signals.invalid", "the engine refused some signals as invalid: no resource type, an identity it cannot parse, or a provider type the drift source is not registered for",
			"invalid", a.Signals.Invalid)
	}
	if a.Resync.Invalid > 0 {
		f.warnf("resync.invalid", "the engine refused some resync items as invalid", "invalid", a.Resync.Invalid)
	}
	if a.Signals.Unknown > 0 {
		f.warnf("signals.unknown", "the engine manages none of some signalled objects; normal for a moment after the watch set changes, otherwise check the provider type",
			"unknown", a.Signals.Unknown)
	}
	if a.Events.Unbound > 0 {
		f.warn.log(f.log, slog.LevelInfo, "events.unbound", "no workspace binds this provider type to the drift source yet; events went nowhere",
			"unbound", a.Events.Unbound)
	}
}

func (f *Feed) warnf(key, msg string, attrs ...any) {
	f.warn.log(f.log, slog.LevelWarn, key, msg, attrs...)
}

// hold keeps signals the engine dropped while a workspace was building its
// identity table, to queue them again once the watch set moves (apply). A
// resync would not do: the newly built table holds no resource version to
// compare against, so the engine would record the objects and mark nothing.
//
// posted is the version held when the batch was posted. If the set has moved
// since, the move to wait for may be past, so the batch is queued again.
func (f *Feed) hold(batch []entry, posted int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.haveSet && f.version != posted {
		f.q.putBack(batch)
		return
	}
	// Coalesced by object, as the queue is, so that a table that takes long
	// to build costs one entry per object and not one per event.
	at := make(map[watcher.Object]int, len(f.held))
	for i, e := range f.held {
		at[e.Object] = i
	}
	for _, e := range batch {
		if i, ok := at[e.Object]; ok {
			f.held[i] = merge(f.held[i], e)
			continue
		}
		at[e.Object] = len(f.held)
		f.held = append(f.held, e)
	}
	f.log.Info("the engine is building an identity table; holding signals until the watch set moves", "signals", len(batch))
}

func isRefusal(err error) bool {
	return refusalOf(err) != notRefused
}

func refusalOf(err error) refusal {
	switch {
	case errors.Is(err, watcher.ErrNotRegistered):
		return notRegistered
	case errors.Is(err, watcher.ErrUnauthorized):
		return unauthorized
	case errors.Is(err, watcher.ErrEngineTooOld):
		return engineTooOld
	}
	return notRefused
}

// refuse handles an error that is the engine's refusal: a source that is not
// registered (404), credentials refused (401, 403), or an engine too old to
// name resource types. It stops the input and
// drops what is queued, since nothing can be delivered and the watch set is no
// longer known; the watch-set loop keeps asking with backoff and starts over
// when the engine answers. It reports whether err was one.
//
// A caller other than the watch-set loop then cuts the long poll: one still
// waiting would answer an unchanged version and leave nothing watched.
func (f *Feed) refuse(err error) bool {
	why := refusalOf(err)
	if why == notRefused {
		return false
	}
	f.metrics.refusal(string(why), 1)
	f.inputMu.Lock()
	f.mu.Lock()
	changed, stop, held := f.refused != why, f.haveSet, f.held
	f.refused = why
	f.haveSet, f.items, f.held = false, nil, nil
	f.mu.Unlock()
	f.q.clear(held)
	if stop {
		f.input.Stop()
	}
	f.inputMu.Unlock()
	if !changed {
		return true
	}
	switch why {
	case notRegistered:
		f.log.Error("the drift source is not registered at the engine for this provider type; stopped watching, asking again with backoff", "err", err)
	case unauthorized:
		f.log.Error("the engine refused the watcher's credentials; stopped watching, asking again with backoff (check the token file)", "err", err)
	case engineTooOld:
		f.log.Error("the engine is too old for this watcher; stopped watching, asking again with backoff", "err", err)
	}
	return true
}

// accepted notes that the engine answered a watch set read, and clears a
// refusal.
func (f *Feed) accepted() {
	f.mu.Lock()
	was := f.refused
	f.refused = notRefused
	f.mu.Unlock()
	if was != notRefused {
		f.log.Info("the engine answers the watcher again; resuming", "was", string(was))
	}
}

// logSignals and logResync report the engine's counts; answered warns about
// the ones an operator needs: unknown or invalid above zero is the first sign
// of a watcher posting the wrong provider spelling (a state Terraform wrote
// names registry.terraform.io; OpenTofu's, registry.opentofu.org).
func (f *Feed) logSignals(sent int, a watcher.Answer) {
	f.log.Info("signals sent", "sent", sent, "accepted", a.Signals.Accepted, "unknown", a.Signals.Unknown, "invalid", a.Signals.Invalid,
		"marked", a.Signals.Marked, "overflowed", a.Signals.Overflowed, "building", a.Signals.Building, "unbound", a.Events.Unbound)
}

func (f *Feed) logResync(req ResyncRequest, sent int, a watcher.Answer) {
	f.log.Info("resync sent", "reason", req.String(), "items", sent, "dropped_signals", req.Dropped, "moved", a.Resync.Moved,
		"deleted", a.Resync.Deleted, "recorded", a.Resync.Recorded, "unknown", a.Resync.Unknown, "invalid", a.Resync.Invalid,
		"overflowed", a.Resync.Overflowed, "uncovered", a.Resync.Uncovered, "unbound", a.Events.Unbound)
}

// Stats is a point-in-time view for tests and logs.
type Stats struct {
	// Version is the watch set version held, and Items how many objects it
	// has. Items is zero while the engine refuses the watcher.
	Version int64
	Items   int
	// Held counts the signals waiting for the engine to build a table.
	Held int
}

// Stats reads the feed's state.
func (f *Feed) Stats() Stats {
	f.mu.Lock()
	defer f.mu.Unlock()
	return Stats{Version: f.version, Items: len(f.items), Held: len(f.held)}
}

// sameItems says whether two watch sets name the same objects in the same order (the engine sorts both). Resource
// versions are not compared: they are the engine's last-seen values and move
// without the set moving.
func sameItems(a, b []watcher.WatchItem) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Object != b[i].Object {
			return false
		}
	}
	return true
}

// warnLimiter logs a message at most once per interval per key, and at Debug
// in between, so a steady stream of the same count does not flood the log.
type warnLimiter struct {
	mu    sync.Mutex
	every time.Duration
	last  map[string]time.Time
}

func (w *warnLimiter) log(l *slog.Logger, level slog.Level, key, msg string, attrs ...any) {
	w.mu.Lock()
	now := time.Now()
	due := now.Sub(w.last[key]) >= w.every
	if due {
		w.last[key] = now
	}
	w.mu.Unlock()
	if !due {
		level = slog.LevelDebug
	}
	l.Log(context.Background(), level, msg, append(attrs, "count", key)...)
}

type backoff struct{ d time.Duration }

func (b *backoff) next(lo, hi time.Duration) time.Duration {
	switch {
	case b.d == 0:
		b.d = lo
	case b.d < hi:
		b.d *= 2
	}
	if b.d > hi {
		b.d = hi
	}
	return b.d
}

func (b *backoff) reset() { b.d = 0 }

// failing says whether the last attempt failed.
func (b *backoff) failing() bool { return b.d != 0 }

// sleep waits d, and reports false if ctx ended first.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
