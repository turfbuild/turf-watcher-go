package feed

import (
	"slices"
	"sync"
	"time"

	"github.com/turfbuild/turf-watcher-go/watcher"
)

// entry is a signal in the queue.
type entry struct {
	watcher.Signal
	// since is the earliest ObservedAt folded into the signal, whose own is
	// the latest. If the entry is lost, a replay has to start here: from the
	// latest, it would see only the last of the writes, and could take a
	// merged signal for an echo.
	since time.Time
}

// queue holds the signals waiting to be sent, coalesced by identity, and the
// request for a resync that stands in for whatever it had to drop.
//
// add never blocks and never fails, because it runs on the input's event
// handler: a handler that blocked would stall the input's whole event stream.
// When the queue is full, a signal for an identity it does not already hold is
// dropped and a resync is asked for instead.
type queue struct {
	mu      sync.Mutex
	max     int
	pending map[string]*entry // by identity JSON
	order   []string          // first-arrival order of pending's keys

	// resync is the next resync's request: due when it has a reason. What was
	// dropped is kept until an input has been told of it, whoever asks.
	resync ResyncRequest

	wake chan struct{} // capacity 1: a poke, not a count
}

func newQueue(max int) *queue {
	return &queue{max: max, pending: map[string]*entry{}, wake: make(chan struct{}, 1)}
}

func (q *queue) poke() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// add folds s into the pending signal for its identity, or queues it.
func (q *queue) add(s watcher.Signal) {
	q.mu.Lock()
	defer q.mu.Unlock()
	e := entry{Signal: s, since: s.ObservedAt}
	if p, ok := q.pending[s.IdentityJSON]; ok {
		*p = merge(*p, e)
		q.poke()
		return
	}
	if len(q.pending) >= q.max {
		q.loseLocked(e)
		q.requestLocked(Reason{Cause: Overflow})
		return
	}
	q.pending[s.IdentityJSON] = &e
	q.order = append(q.order, s.IdentityJSON)
	q.poke()
}

// merge coalesces two signals for one identity: the union of their kinds and
// managers, the resource version of the later one, and an echo only if both
// were.
func merge(a, b entry) entry {
	later, earlier := b, a
	if a.ObservedAt.After(b.ObservedAt) {
		later, earlier = a, b
	}
	out := later
	if out.ResourceVersion == "" {
		out.ResourceVersion = earlier.ResourceVersion
	}
	out.Kinds = union(a.Kinds, b.Kinds)
	out.Managers = union(a.Managers, b.Managers)
	out.Echo = a.Echo && b.Echo
	out.since = earliest(a.since, b.since)
	return out
}

// requestResync asks for a resync at the next flush.
func (q *queue) requestResync(r Reason) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.requestLocked(r)
}

func (q *queue) requestLocked(r Reason) {
	if r = r.known(); !q.resync.Has(r.Cause) {
		q.resync.Reasons = append(q.resync.Reasons, r)
	}
	q.poke()
}

func (q *queue) loseLocked(lost ...entry) {
	for _, e := range lost {
		q.resync.Dropped++
		q.resync.Since = earliest(q.resync.Since, e.since)
	}
}

// take removes up to n pending signals, oldest first.
func (q *queue) take(n int) []entry {
	q.mu.Lock()
	defer q.mu.Unlock()
	if n > len(q.order) {
		n = len(q.order)
	}
	out := make([]entry, 0, n)
	for _, k := range q.order[:n] {
		out = append(out, *q.pending[k])
		delete(q.pending, k)
	}
	q.order = append([]string(nil), q.order[n:]...)
	return out
}

// putBack returns a batch that could not be sent, merging with whatever
// arrived for the same identities meanwhile. The batch goes back to the
// front. What no longer fits is dropped for a resync, as in add.
func (q *queue) putBack(batch []entry) {
	q.mu.Lock()
	defer q.mu.Unlock()
	var front []string
	for _, e := range batch {
		if p, ok := q.pending[e.IdentityJSON]; ok {
			*p = merge(e, *p)
			continue
		}
		if len(q.pending) >= q.max {
			q.loseLocked(e)
			q.requestLocked(Reason{Cause: Overflow})
			continue
		}
		q.pending[e.IdentityJSON] = &e
		front = append(front, e.IdentityJSON)
	}
	q.order = append(front, q.order...)
}

// dropAll discards every pending signal for a resync: the engine has been
// unreachable for longer than the watcher buffers for.
func (q *queue) dropAll(r Reason) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.dropLocked()
	q.requestLocked(r)
}

// clear discards every pending signal, the signals given, and any resync asked
// for: the engine refuses the watcher, and whatever it next accepts starts
// from a fresh watch set and its own resync. That resync is told what was
// lost here.
func (q *queue) clear(lost []entry) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.dropLocked()
	q.loseLocked(lost...)
	q.resync.Reasons = nil
}

// lose records signals that will not be sent again.
func (q *queue) lose(lost []entry) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.loseLocked(lost...)
}

func (q *queue) dropLocked() {
	for _, e := range q.pending {
		q.loseLocked(*e)
	}
	q.pending, q.order = map[string]*entry{}, nil
}

// takeResync takes the request for a resync, if one is due. The caller puts it
// back with restore if the resync then fails.
func (q *queue) takeResync() (ResyncRequest, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.resync.Reasons) == 0 {
		return ResyncRequest{}, false
	}
	r := q.resync
	q.resync = ResyncRequest{}
	return r, true
}

// restore puts back a request that was not met, ahead of what was asked since.
func (q *queue) restore(r ResyncRequest) {
	q.mu.Lock()
	defer q.mu.Unlock()
	later := q.resync
	q.resync = ResyncRequest{
		Reasons: slices.Clone(r.Reasons),
		Dropped: r.Dropped + later.Dropped,
		Since:   earliest(r.Since, later.Since),
	}
	for _, x := range later.Reasons {
		q.requestLocked(x)
	}
	q.poke()
}

func (q *queue) len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.order)
}

// earliest is the earlier of two times, where zero is none.
func earliest(a, b time.Time) time.Time {
	if a.IsZero() || !b.IsZero() && b.Before(a) {
		return b
	}
	return a
}

// union is the distinct values of both, sorted; nil when there are none.
func union[T ~string](a, b []T) []T {
	out := slices.Concat(a, b)
	slices.Sort(out)
	return slices.Compact(out)
}
