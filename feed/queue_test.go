package feed

import (
	"reflect"
	"testing"
	"time"

	"github.com/turfbuild/turf-watcher-go/watcher"
)

// own stands in for an input's rule: these managers are the provider's.
var own = map[string]bool{"Terraform": true, "HashiCorp": true}

func obj(id string) watcher.Object {
	return watcher.Object{ResourceType: "example_thing", IdentityJSON: id}
}

func sig(id, rv string, at int, kinds []watcher.ChangeKind, managers ...string) watcher.Signal {
	echo := len(managers) > 0
	for _, m := range managers {
		echo = echo && own[m]
	}
	return watcher.Signal{Object: obj(id), ResourceVersion: rv, Kinds: kinds, Managers: managers, Echo: echo, ObservedAt: sec(at)}
}

func sec(s int) time.Time { return time.Unix(int64(s), 0) }

// Many events on one object inside the window become one signal: the latest
// resource version, the union of kinds and managers, and an echo only if all
// of them were.
func TestQueueCoalesces(t *testing.T) {
	q := newQueue(10)
	q.add(sig("a", "1", 1, []watcher.ChangeKind{watcher.Spec}, "Terraform"))
	q.add(sig("b", "7", 2, []watcher.ChangeKind{watcher.Data}))
	q.add(sig("a", "2", 3, []watcher.ChangeKind{watcher.Metadata}, "kubectl-label"))
	q.add(sig("a", "3", 4, []watcher.ChangeKind{watcher.Spec}, "Terraform"))
	got := q.take(10)
	if len(got) != 2 {
		t.Fatalf("took %d signals, want 2: %+v", len(got), got)
	}
	a := got[0]
	if a.IdentityJSON != "a" || a.ResourceVersion != "3" {
		t.Errorf("first = %s@%s, want a@3 (arrival order, latest version)", a.IdentityJSON, a.ResourceVersion)
	}
	if !reflect.DeepEqual(a.Kinds, []watcher.ChangeKind{watcher.Metadata, watcher.Spec}) {
		t.Errorf("kinds = %v", a.Kinds)
	}
	if !reflect.DeepEqual(a.Managers, []string{"Terraform", "kubectl-label"}) || a.Echo {
		t.Errorf("managers = %v echo = %v; want the union and no echo", a.Managers, a.Echo)
	}
	if !a.ObservedAt.Equal(sec(4)) || !a.since.Equal(sec(1)) {
		t.Errorf("observed %v since %v; want the latest and the earliest", a.ObservedAt, a.since)
	}
	if q.len() != 0 {
		t.Errorf("queue not drained")
	}
}

// Two signals merge to an echo only when both were echoes, whatever their
// managers say: the rule for an echo is the input's.
func TestQueueMergesEcho(t *testing.T) {
	for _, tc := range []struct{ a, b, want bool }{
		{true, true, true}, {true, false, false}, {false, true, false}, {false, false, false},
	} {
		q := newQueue(10)
		q.add(watcher.Signal{Object: obj("a"), Managers: []string{"role"}, Echo: tc.a, ObservedAt: sec(1)})
		q.add(watcher.Signal{Object: obj("a"), Managers: []string{"role"}, Echo: tc.b, ObservedAt: sec(2)})
		if got := q.take(1)[0]; got.Echo != tc.want {
			t.Errorf("%v with %v: echo = %v, want %v", tc.a, tc.b, got.Echo, tc.want)
		}
	}
}

// One identity under two resource types is two objects, and never one signal.
func TestQueueKeepsTypesApart(t *testing.T) {
	q := newQueue(10)
	a, b := sig("a", "1", 1, nil, "someone"), sig("a", "2", 2, nil, "Terraform")
	b.ResourceType = "example_other"
	q.add(a)
	q.add(b)
	batch := q.take(10)
	if len(batch) != 2 || batch[0].ResourceVersion != "1" || batch[0].Echo || !batch[1].Echo {
		t.Fatalf("took %+v", batch)
	}
	q.add(b)
	q.putBack(batch)
	if got := q.take(10); len(got) != 2 || got[0].ResourceType != a.ResourceType || got[1].ResourceType != b.ResourceType {
		t.Errorf("after putBack: %+v", got)
	}
}

// The later signal wins by its time, not its arrival, and a version it lacks
// comes from the earlier one.
func TestQueueMergesByTime(t *testing.T) {
	q := newQueue(10)
	q.add(sig("a", "2", 2, nil))
	q.add(sig("a", "1", 1, nil))
	if got := q.take(1)[0]; got.ResourceVersion != "2" || !got.since.Equal(sec(1)) {
		t.Errorf("merged = %+v", got)
	}
	q.add(sig("a", "2", 2, nil))
	q.add(sig("a", "", 3, []watcher.ChangeKind{watcher.Deleted}))
	if got := q.take(1)[0]; got.ResourceVersion != "2" || !got.ObservedAt.Equal(sec(3)) {
		t.Errorf("merged = %+v", got)
	}
}

// A full queue never blocks: a new object is dropped and a resync asked for;
// an object already queued still coalesces.
func TestQueueOverflowDropsToResync(t *testing.T) {
	q := newQueue(2)
	q.add(sig("a", "1", 1, []watcher.ChangeKind{watcher.Spec}))
	q.add(sig("b", "1", 1, []watcher.ChangeKind{watcher.Spec}))
	if _, due := q.takeResync(); due {
		t.Fatal("resync due before overflow")
	}
	q.add(sig("c", "1", 7, []watcher.ChangeKind{watcher.Spec}))
	q.add(sig("d", "1", 5, []watcher.ChangeKind{watcher.Spec}))
	q.add(sig("a", "2", 8, []watcher.ChangeKind{watcher.Metadata}))
	req, due := q.takeResync()
	if !due || !reflect.DeepEqual(req.Reasons, []Reason{{Cause: Overflow}}) || req.Dropped != 2 || !req.Since.Equal(sec(5)) {
		t.Errorf("takeResync = %+v %v; want overflow, 2 dropped since 5", req, due)
	}
	got := q.take(10)
	if len(got) != 2 || got[0].ResourceVersion != "2" {
		t.Errorf("after overflow: %+v", got)
	}
	if _, due := q.takeResync(); due {
		t.Error("takeResync did not clear the request")
	}
}

// A failed batch goes back to the front, merged with what arrived meanwhile,
// keeping the later resource version.
func TestQueuePutBack(t *testing.T) {
	q := newQueue(10)
	q.add(sig("a", "1", 1, []watcher.ChangeKind{watcher.Spec}))
	q.add(sig("b", "1", 1, []watcher.ChangeKind{watcher.Spec}))
	batch := q.take(10)
	q.add(sig("c", "1", 3, []watcher.ChangeKind{watcher.Data}))
	q.add(sig("a", "5", 3, []watcher.ChangeKind{watcher.Metadata}))
	q.putBack(batch)
	got := q.take(10)
	var ids []string
	for _, s := range got {
		ids = append(ids, s.IdentityJSON+"@"+s.ResourceVersion)
	}
	if !reflect.DeepEqual(ids, []string{"b@1", "c@1", "a@5"}) {
		t.Errorf("order after putBack = %v", ids)
	}
	if !reflect.DeepEqual(got[2].Kinds, []watcher.ChangeKind{watcher.Metadata, watcher.Spec}) {
		t.Errorf("merged kinds = %v", got[2].Kinds)
	}
}

// What a batch no longer has room for is lost, and counted.
func TestQueuePutBackOverflows(t *testing.T) {
	q := newQueue(1)
	q.add(sig("a", "1", 1, nil))
	batch := q.take(1)
	q.add(sig("b", "1", 2, nil))
	q.putBack(batch)
	if req, due := q.takeResync(); !due || req.Dropped != 1 || !req.Since.Equal(sec(1)) {
		t.Errorf("takeResync = %+v %v", req, due)
	}
}

// Dropping a merged signal loses every write in it, so the loss reaches back
// to the first of them.
func TestQueueDropAll(t *testing.T) {
	q := newQueue(10)
	q.add(sig("a", "1", 3, []watcher.ChangeKind{watcher.Spec}))
	q.add(sig("a", "2", 9, []watcher.ChangeKind{watcher.Spec}))
	q.dropAll(Reason{Cause: Outage})
	if q.len() != 0 {
		t.Error("dropAll left signals")
	}
	if req, due := q.takeResync(); !due || !req.Has(Outage) || req.Dropped != 1 || !req.Since.Equal(sec(3)) {
		t.Errorf("takeResync = %+v %v", req, due)
	}
}

// A refusal drops the resyncs asked for and keeps the account of what was
// lost for the next one.
func TestQueueClearKeepsTheLoss(t *testing.T) {
	q := newQueue(10)
	q.add(sig("a", "1", 4, nil))
	q.requestResync(Reason{Cause: Periodic})
	q.clear([]entry{{Signal: sig("held", "1", 2, nil), since: sec(2)}})
	if _, due := q.takeResync(); due || q.len() != 0 {
		t.Fatalf("clear left a resync due (%v) or %d signals", due, q.len())
	}
	q.requestResync(Reason{Cause: Startup, Detail: "version 3"})
	req, due := q.takeResync()
	if !due || !reflect.DeepEqual(req, ResyncRequest{Reasons: []Reason{{Startup, "version 3"}}, Dropped: 2, Since: sec(2)}) {
		t.Errorf("takeResync = %+v %v", req, due)
	}
}

// Requests coalesce into one resync that knows every cause, and one that
// failed goes back ahead of what was asked since.
func TestQueueReasons(t *testing.T) {
	q := newQueue(10)
	q.requestResync(Reason{Cause: Relist, Detail: "x"})
	q.requestResync(Reason{Cause: Relist, Detail: "y"})
	q.requestResync(Reason{Cause: Periodic})
	req, _ := q.takeResync()
	if got := req.String(); got != "relist: x; periodic" || !req.Has(Periodic) || req.Has(Outage) {
		t.Errorf("reasons = %q", got)
	}
	q.requestResync(Reason{Cause: Overflow})
	q.requestResync(Reason{Cause: Periodic})
	q.restore(req)
	// Causes the feed does not know do not reach the metric's label.
	q.requestResync(Reason{Cause: "made up", Detail: "z"})
	q.requestResync(Reason{})
	if req, _ = q.takeResync(); req.String() != "relist: x; periodic; overflow; other: made up: z" {
		t.Errorf("reasons = %q", req)
	}
}
