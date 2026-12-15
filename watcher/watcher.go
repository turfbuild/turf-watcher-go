// Package watcher is the vocabulary between a Turf watcher and the Turf
// engine's turf.Signals endpoint: the watch set the engine serves for a drift
// source, and the signals, resyncs and heartbeats a watcher posts back.
//
// A watcher is read-only and dials out. It holds no state the engine needs:
// it is told what to watch (WatchSet), reports that something moved (Signal),
// and makes good whatever it may have missed (Resync). Everything it sends is
// metadata. An object's content never leaves the process.
//
// Nothing here knows a platform. Engine is the seam: package feed is written
// against it, and package signals implements it over HTTP. Package
// signalstest is an in-memory endpoint for tests.
package watcher

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"
)

// Engine is what a feed needs from the engine, for one drift source. Every
// call names a provider type: one source may be watched for several
// (hashicorp/kubernetes, hashicorp/helm), one feed each.
type Engine interface {
	// WatchSet reads the source's watch set for a provider type. A negative
	// since asks for it at once. Otherwise the call long-polls: it answers
	// when the source's version is no longer since, or when the engine's
	// ceiling fires (TimedOut, the set unchanged), or when ctx ends. A set
	// that is not Built is not an empty one: see WatchSet.Built.
	WatchSet(ctx context.Context, provider string, since int64) (WatchSet, error)
	// Post sends one batch and answers the engine's counts, summed over the
	// posts the batch took: an implementation splits a batch that exceeds
	// what one post may carry. An error part-way leaves the earlier posts
	// delivered; resending them is harmless, since every event is a hint the
	// engine checks.
	Post(ctx context.Context, b Batch) (Answer, error)
}

// ErrNotRegistered is the engine's 404: the drift source is not registered,
// is not registered for the provider type asked about, or was removed.
var ErrNotRegistered = errors.New("the drift source is not registered at the engine")

// ErrUnauthorized is a 401 or 403, from the engine or from a proxy in front
// of it: the watcher's token was missing, expired or refused.
var ErrUnauthorized = errors.New("the engine refused the watcher's credentials")

// ErrEngineTooOld is a watch set whose items name no resource type: the engine
// predates this protocol, and would not tell apart two objects that share an
// identity.
var ErrEngineTooOld = errors.New("the engine's watch set names no resource types: this watcher needs Turf 1.7.1 or later")

// Object names one managed object: the Terraform resource type that holds it
// and its resource identity. Neither is enough alone. Several resources can
// share an identity (a bucket and its settings), and two unrelated ones can
// have equal identities (a cluster and a parameter of the same name).
//
// It is the engine's name for the object. A watcher sends it back in every
// signal and resync item exactly as it was given, and may use it as a map key.
type Object struct {
	// ResourceType is the Terraform resource type, such as aws_s3_bucket.
	ResourceType string
	// IdentityJSON is the identity's JSON object exactly as the engine sent
	// it. A watcher never rebuilds it from the live object, so the engine's
	// exact match holds.
	IdentityJSON string
}

// Check reports why the engine could not read o: no resource type, or an
// identity that is not a JSON object. Such an object is a bug in the input.
func (o Object) Check() error {
	if o.ResourceType == "" {
		return fmt.Errorf("the object with identity %s has no resource type", short(o.IdentityJSON))
	}
	raw := bytes.TrimSpace([]byte(o.IdentityJSON))
	if len(raw) == 0 || raw[0] != '{' || !json.Valid(raw) {
		return fmt.Errorf("identity %s is not a JSON object", short(o.IdentityJSON))
	}
	return nil
}

func short(s string) string {
	const max = 200
	if len(s) <= max {
		return s
	}
	return s[:max] + "…"
}

// WatchSet is the engine's list of what one provider type's workspaces manage
// through this drift source, versioned so the watcher can long-poll for the
// next one.
type WatchSet struct {
	// Version is the drift source's counter, the same one every post's answer
	// carries. It moves for any change to the source, so it can move without
	// this provider type's items changing.
	Version int64
	// Provider is the provider type as the engine spells it (canonical, such
	// as registry.opentofu.org/hashicorp/kubernetes). The watcher echoes it in
	// every event.
	Provider string
	Items    []WatchItem
	// Built is false until every workspace's identity table has been read
	// once. Items is then incomplete because something has not been read yet,
	// not because nothing is managed.
	Built bool
	// TimedOut: a long poll reached its ceiling with nothing moved.
	TimedOut bool
	// Capped: the engine held too many long polls and answered at once; wait
	// a little before asking again.
	Capped bool
}

// WatchItem is one managed object, as the engine serves it. A set has one item
// for each resource type and identity.
type WatchItem struct {
	Object
	// ResourceVersion is the last resource version reported for the object,
	// or empty. A watcher that resyncs with every object's version need not
	// use it, since the engine compares. One that replays a log may use it to
	// skip what the engine already knows.
	ResourceVersion string
}

// ChangeKind says what moved on an object. A signal carries one or more.
type ChangeKind string

const (
	// Deleted: the object is gone.
	Deleted ChangeKind = "deleted"
	// Created: an object the watcher had seen absent now exists.
	Created ChangeKind = "created"
	// Spec: the object's desired state moved (on Kubernetes, its generation).
	Spec ChangeKind = "spec"
	// Metadata: what describes the object moved: labels, annotations, tags.
	Metadata ChangeKind = "metadata"
	// Data: the content moved on an object that keeps no version of its
	// desired state (on Kubernetes: a ConfigMap, a Secret). A watcher that
	// compares content does so in-process and never sends it, nor a digest.
	Data ChangeKind = "data"
)

// Signal is one watched object that moved. Metadata only.
type Signal struct {
	// Object is the watch set's, verbatim.
	Object
	// Kinds is the union of what moved over the coalescing window, sorted.
	// Empty when the watcher knows that the object was written but not what
	// moved.
	Kinds []ChangeKind
	// ResourceVersion is the latest seen: an opaque string that names one
	// state of the object. Empty when the watcher does not know it, such as
	// for a deletion it learned of after the fact.
	ResourceVersion string
	// Managers is whoever wrote: the field managers on Kubernetes, the
	// calling principal on AWS. Sorted, distinct.
	Managers []string
	// Echo: every write folded into this signal was the provider's own, as
	// far as the watcher can tell, so this is most likely the engine's own
	// apply coming back.
	Echo bool
	// ObservedAt is when the latest change folded into this signal happened,
	// where the platform says, and otherwise when the watcher saw it.
	ObservedAt time.Time
}

// ResyncItem is one watch set object as the watcher sees it at resync time.
type ResyncItem struct {
	Object
	// ResourceVersion is the version seen. Empty on an item that is neither
	// absent nor uncovered, it says that the watcher sees the object and not at
	// which version.
	ResourceVersion string
	// Absent: the object does not exist, or nothing of its kind can.
	Absent bool
	// Uncovered: the watcher cannot see this object right now (it is
	// forbidden to, it has not caught up, or the identity does not parse).
	// Neither present nor absent; the engine counts it and reads nothing on
	// its account. It stays so for the drift source until a later item or
	// signal for it, from the same source, says otherwise.
	Uncovered bool
	// Reason says why an item is uncovered or why its kind is absent.
	Reason string
}

// Resync is the watch set as the watcher saw it at ObservedAt. A watcher that
// can ask its platform for every object's version reports the whole set. One
// that replays a log instead sends the signals again, and reports here only
// what it cannot see: an object left out says nothing about its object. An
// empty resync is still sent: it is the watcher's word that it looked again.
// The first after a start reports the whole set either way.
type Resync struct {
	Items      []ResyncItem
	ObservedAt time.Time
}

// Batch is what a feed posts at once, for one provider type: signals,
// then a resync, then a heartbeat, in that order, so a resync's resource
// versions are never older than a signal that precedes it in the same post.
type Batch struct {
	// Provider is the provider type: the engine's spelling once a watch set
	// has been read, the configured one before.
	Provider string
	Signals  []Signal
	// Resync, when not nil, reports on the watch set.
	Resync *Resync
	// Heartbeat says the watcher is alive and watching this provider type.
	Heartbeat bool
	// HeartbeatAt is the heartbeat's time; zero means now.
	HeartbeatAt time.Time
}

// Answer is the engine's account of a batch, summed over the posts it took.
type Answer struct {
	// WatchSetVersion is the source's version as the last post found it; a
	// watcher holding another re-reads its watch set. HasVersion is false
	// when no answer carried one.
	WatchSetVersion int64
	HasVersion      bool

	Events     EventCounts
	Signals    SignalCounts
	Resync     ResyncCounts
	Heartbeats HeartbeatCounts

	// Sent is what the batch went out as.
	Sent SentCounts
}

// EventCounts is what happened to the envelopes, before any per-type count.
type EventCounts struct {
	Received int
	// Invalid: malformed, a source other than the URL's, or past a per-post
	// bound.
	Invalid int
	// Ignored: a type the engine does not know.
	Ignored int
	// Unbound: a provider type no workspace binds to this source yet.
	Unbound int
}

// SignalCounts is the engine's account of the signals.
type SignalCounts struct {
	// Accepted: some workspace manages the object. Unknown: none does, which
	// is normal for a moment after a watch set change. Invalid: the signal
	// names no resource type, its identity does not parse, or the provider
	// type is not one the source covers.
	Accepted, Unknown, Invalid int
	// Marked and Overflowed are summed over the workspaces that took a
	// signal.
	Marked, Overflowed int
	// Building: some workspace had no identity table yet and was sent
	// nothing. The signals are to be sent again once the watch set moves.
	Building bool
}

// ResyncCounts is the engine's account of the resync items.
type ResyncCounts struct {
	Moved, Deleted, Recorded, Unknown, Invalid, Overflowed, Uncovered int
}

// HeartbeatCounts is the engine's account of the heartbeats.
type HeartbeatCounts struct {
	Accepted, Invalid int
}

// SentCounts counts the events and posts a batch went out as.
type SentCounts struct {
	Posts, Signals, Resyncs, ResyncItems, Heartbeats int
}

// Add sums another answer into a, keeping the later version.
func (a *Answer) Add(b Answer) {
	if b.HasVersion {
		a.WatchSetVersion, a.HasVersion = b.WatchSetVersion, true
	}
	a.Events.Received += b.Events.Received
	a.Events.Invalid += b.Events.Invalid
	a.Events.Ignored += b.Events.Ignored
	a.Events.Unbound += b.Events.Unbound
	a.Signals.Accepted += b.Signals.Accepted
	a.Signals.Unknown += b.Signals.Unknown
	a.Signals.Invalid += b.Signals.Invalid
	a.Signals.Marked += b.Signals.Marked
	a.Signals.Overflowed += b.Signals.Overflowed
	a.Signals.Building = a.Signals.Building || b.Signals.Building
	a.Resync.Moved += b.Resync.Moved
	a.Resync.Deleted += b.Resync.Deleted
	a.Resync.Recorded += b.Resync.Recorded
	a.Resync.Unknown += b.Resync.Unknown
	a.Resync.Invalid += b.Resync.Invalid
	a.Resync.Overflowed += b.Resync.Overflowed
	a.Resync.Uncovered += b.Resync.Uncovered
	a.Heartbeats.Accepted += b.Heartbeats.Accepted
	a.Heartbeats.Invalid += b.Heartbeats.Invalid
	a.Sent.Posts += b.Sent.Posts
	a.Sent.Signals += b.Sent.Signals
	a.Sent.Resyncs += b.Sent.Resyncs
	a.Sent.ResyncItems += b.Sent.ResyncItems
	a.Sent.Heartbeats += b.Sent.Heartbeats
}

// SourceNamePattern is what a drift source may be called: lower-case letters,
// digits and '-', starting and ending with a letter or digit, at most 36
// characters. The name is a path segment of the endpoint's URL and, on an
// engine that scopes, a scope.
const SourceNamePattern = `^[a-z0-9]([a-z0-9-]{0,34}[a-z0-9])?$`

var sourceName = regexp.MustCompile(SourceNamePattern)

// ValidSourceName reports whether name matches SourceNamePattern.
func ValidSourceName(name string) bool { return sourceName.MatchString(name) }
