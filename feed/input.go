package feed

import (
	"context"
	"strings"
	"time"

	"github.com/turfbuild/turf-watcher-go/watcher"
)

// Input is the platform's half of a watcher: it knows how to follow a watch
// set there, and how to make good what was missed. It reports to the feed
// through a Sink (a *Feed is one), which it is built with.
//
// Two kinds are in mind. One can ask its platform for an object's current
// version, as a Kubernetes informer does: after a loss it reports every
// item's version and the engine compares. The other follows a log of changes,
// such as a cloud's audit log: after a loss it reads the log again.
//
// The feed never calls Apply, Stop and Resync at the same time as one
// another. It may call Watching and Ready at any time, from any goroutine,
// the first before any Apply.
type Input interface {
	// Apply follows set from now on, in place of any set before it. The feed
	// calls it with a built set, and only when its objects are not the ones
	// last applied. It may do I/O, but what
	// it starts must not hold it up: ctx lasts until Run ends, so a goroutine
	// may live on it.
	//
	// Once the input can report on the set, it calls Sink.RequestResync(why),
	// from here or later. Without that call the engine hears nothing until
	// something moves.
	Apply(ctx context.Context, set watcher.WatchSet, why Reason)

	// Stop watches nothing until the next Apply: the engine refuses the
	// watcher, or Run is ending. It is only called after an Apply.
	Stop()

	// Resync makes good whatever req says was lost, and answers what to
	// report. It is only called between an Apply and a Stop.
	//
	// With post true, items go out as a resync, even when there are none:
	// each is an object at its version, absent, or uncovered. With post
	// false nothing goes out: the input has recovered, or is on its way, by
	// signals alone.
	//
	// An object reported uncovered stays so at the engine until a later
	// item or signal for it says otherwise. One that can be seen again has to
	// be reported again, since leaving it out says nothing. The engine may also
	// hold what a watcher that ran before this one said, so when req has the
	// cause Startup the report lists every object, those in sight included.
	//
	// A signal handed over before this call was delivered, is still with the
	// feed, or is counted in req. Delivery waits for the call, so an input
	// with much to replay rewinds here and lets its own goroutine read. A
	// replay goes oldest first: one that overflows the queue then starts
	// later the next time, and so gets through.
	//
	// If the report cannot be posted, the feed asks again with the same
	// request.
	Resync(ctx context.Context, req ResyncRequest) (items []watcher.ResyncItem, post bool)

	// Watching says whether the input is covering its watch set, or why not.
	// The feed sends heartbeats only while it answers nil, and not before the
	// engine has answered with a watch set. A heartbeat is a
	// claim: the engine reads the objects of a live source less often, since
	// the watcher would have seen a change. So an input that has lost sight of
	// part of its set either reports those items uncovered or answers an
	// error here.
	Watching() error

	// Ready says whether the input has caught up with the set last applied,
	// or what it waits for. It feeds the readiness probe and nothing else. An
	// input that is still syncing may be watching and not ready.
	Ready() error
}

// Sink is what an input reports to. Neither method blocks or calls the input,
// so both are safe from an event handler that holds the input's own lock.
type Sink interface {
	// Signal queues a signal. Its object is the watch set's, verbatim. A
	// zero ObservedAt becomes now.
	Signal(watcher.Signal)
	// RequestResync asks for a resync, once the signals queued before it are
	// delivered.
	RequestResync(Reason)
}

// ResyncRequest is why a resync is due, and what was lost since the last one.
type ResyncRequest struct {
	// Reasons are what asked for it, in order, at most one for each cause.
	Reasons []Reason
	// Dropped counts the signals the feed was handed and could not deliver:
	// the queue was full, the engine was away for too long, or it refused
	// them.
	Dropped int
	// Since is the earliest ObservedAt among the dropped signals, counting
	// every signal that was merged into one of them. An input that replays a
	// log rewinds at least this far. Zero when nothing was dropped. It says
	// nothing of what the input never handed over: only the input knows how
	// far it had read.
	Since time.Time
}

// Has says whether cause is among the reasons.
func (r ResyncRequest) Has(cause Cause) bool {
	for _, x := range r.Reasons {
		if x.Cause == cause {
			return true
		}
	}
	return false
}

// String is the reasons, for a log.
func (r ResyncRequest) String() string {
	parts := make([]string, len(r.Reasons))
	for i, x := range r.Reasons {
		parts[i] = x.String()
	}
	return strings.Join(parts, "; ")
}

// Cause is why a resync is due, and the value of the cause label on
// turf_watcher_resyncs_total.
type Cause string

const (
	// Startup: the first watch set, or the first after the engine refused
	// the watcher.
	Startup Cause = "startup"
	// WatchSet: the watch set changed.
	WatchSet Cause = "watch_set"
	// Relist: the input listed again, after a watch that broke.
	Relist Cause = "relist"
	// ListFailed: the input can no longer read something it watches.
	ListFailed Cause = "list_failed"
	// Overflow: the queue was full and signals were dropped.
	Overflow Cause = "overflow"
	// Outage: the engine was away for too long and signals were dropped.
	Outage Cause = "outage"
	// Periodic: Config.ResyncInterval passed.
	Periodic Cause = "periodic"
	// Other: anything else. Detail says what.
	Other Cause = "other"
)

// Reason is a cause and, for the log, what it was about.
type Reason struct {
	Cause  Cause
	Detail string
}

func (r Reason) String() string {
	if r.Detail == "" {
		return string(r.Cause)
	}
	return string(r.Cause) + ": " + r.Detail
}

// known maps a cause the feed does not know to Other, so that an input cannot
// add values to the metric's label.
func (r Reason) known() Reason {
	switch r.Cause {
	case Startup, WatchSet, Relist, ListFailed, Overflow, Outage, Periodic, Other:
		return r
	case "":
		r.Cause = Other
	default:
		r = Reason{Cause: Other, Detail: r.String()}
	}
	return r
}
