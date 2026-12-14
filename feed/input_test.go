package feed

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/turfbuild/turf-watcher-go/watcher"
)

// contract is the part every fake input shares: it checks that the feed calls
// an input as Input's comments say it does, and records the calls.
type contract struct {
	t       *testing.T
	sink    Sink
	busy    atomic.Bool
	mu      sync.Mutex
	on      bool // between an Apply and a Stop
	applies int
	stops   int
	set     watcher.WatchSet
	reqs    []ResyncRequest
	blind   error // what Watching answers
	behind  error // what Ready answers
}

func (c *contract) enter(call string) func() {
	if !c.busy.CompareAndSwap(false, true) {
		c.t.Errorf("%s called during another call", call)
	}
	return func() { c.busy.Store(false) }
}

func (c *contract) applied(set watcher.WatchSet) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !set.Built {
		c.t.Error("Apply called with an unbuilt set")
	}
	c.on, c.set = true, set
	c.applies++
}

func (c *contract) Stop() {
	defer c.enter("Stop")()
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.on {
		c.t.Error("Stop called with nothing applied")
	}
	c.on = false
	c.stops++
}

func (c *contract) resync(req ResyncRequest) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.on {
		c.t.Error("Resync called with nothing applied")
	}
	if len(req.Reasons) == 0 {
		c.t.Error("Resync called without a reason")
	}
	c.reqs = append(c.reqs, req)
}

func (c *contract) Watching() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.blind
}

func (c *contract) Ready() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.behind
}

func (c *contract) setState(watching, ready error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.blind, c.behind = watching, ready
}

func (c *contract) counts() (applies, stops int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.applies, c.stops
}

func (c *contract) requests() []ResyncRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]ResyncRequest(nil), c.reqs...)
}

// listInput can ask its platform for an object's version, as a Kubernetes
// informer can. It reports every item on a resync.
type listInput struct {
	contract
	objMu   sync.Mutex
	objects map[string]string // identity to version
	denied  map[string]bool   // identities it may not read
}

var _ Input = (*listInput)(nil)

func (in *listInput) Apply(_ context.Context, set watcher.WatchSet, why Reason) {
	defer in.enter("Apply")()
	in.applied(set)
	in.sink.RequestResync(why)
}

func (in *listInput) Resync(_ context.Context, req ResyncRequest) ([]watcher.ResyncItem, bool) {
	defer in.enter("Resync")()
	in.resync(req)
	in.objMu.Lock()
	defer in.objMu.Unlock()
	var items []watcher.ResyncItem
	for _, it := range in.set.Items {
		if in.denied[it.IdentityJSON] {
			items = append(items, watcher.ResyncItem{IdentityJSON: it.IdentityJSON, Uncovered: true, Reason: "denied"})
			continue
		}
		rv, ok := in.objects[it.IdentityJSON]
		items = append(items, watcher.ResyncItem{IdentityJSON: it.IdentityJSON, ResourceVersion: rv, Absent: !ok})
	}
	return items, true
}

// move changes an object and signals it.
func (in *listInput) move(id, rv string) {
	in.objMu.Lock()
	in.objects[id] = rv
	in.objMu.Unlock()
	in.sink.Signal(watcher.Signal{IdentityJSON: id, ResourceVersion: rv, Kinds: []watcher.ChangeKind{watcher.Spec}, Managers: []string{"someone"}})
}

// change is one entry of a tailInput's log.
type change struct {
	id, rv string
	at     time.Time
	echo   bool
}

// tailInput follows a log of changes, as a watcher over a cloud's audit log
// does. It cannot ask for a version, so on a resync it reads the log again
// from the loss, and reports only the identities in uncovered.
type tailInput struct {
	contract
	logMu     sync.Mutex
	log       []change
	uncovered []string
}

var _ Input = (*tailInput)(nil)

func (in *tailInput) Apply(_ context.Context, set watcher.WatchSet, why Reason) {
	defer in.enter("Apply")()
	in.applied(set)
	in.sink.RequestResync(why)
}

func (in *tailInput) Resync(_ context.Context, req ResyncRequest) ([]watcher.ResyncItem, bool) {
	defer in.enter("Resync")()
	in.resync(req)
	if req.Dropped > 0 {
		in.logMu.Lock()
		for _, c := range in.log {
			if !c.at.Before(req.Since) {
				in.signal(c)
			}
		}
		in.logMu.Unlock()
	}
	var items []watcher.ResyncItem
	for _, id := range in.uncovered {
		items = append(items, watcher.ResyncItem{IdentityJSON: id, Uncovered: true, Reason: "denied"})
	}
	return items, len(items) > 0
}

func (in *tailInput) signal(c change) {
	in.sink.Signal(watcher.Signal{IdentityJSON: c.id, ResourceVersion: c.rv, Echo: c.echo, ObservedAt: c.at})
}

// write appends to the log and reads the entry.
func (in *tailInput) write(c change) {
	in.logMu.Lock()
	defer in.logMu.Unlock()
	in.log = append(in.log, c)
	in.signal(c)
}

var errBlind = errors.New("cannot read the log")
