# The drift signals protocol

This is the HTTP contract between a watcher and the Turf engine.
[Turf watcher for Kubernetes](https://github.com/turfbuild/turf-watcher-kubernetes) is one
client of it; anything that can make these two requests can be another.

The engine serves the protocol on its ingress. This is the protocol of Turf 1.7.1 and later.
Turf 1.6 and 1.7.0 serve an earlier form of it, in which an object is named by its identity
alone; see [Versions](#versions). What belongs in front of it is under
[Authentication](#authentication).

## The model

- **A drift source** is the thing being watched: one cluster, or one cloud account. An
  operator registers it at the engine under a name, with the provider types it covers:

  ```
  turf-engine drift source add prod-east --provider hashicorp/kubernetes
  ```

- **A workspace binds** one of its provider configurations to a source, or, from Turf 1.7,
  one instance of a `provider` block with `for_each` (`kubernetes.cluster["east"]`). Each
  instance binds a source of its own, because a source's events name a provider type and
  nothing else. From then on, the resources that configuration or instance manages are what
  the source is asked to watch.
- **A watcher feeds one source.** It reads the source's watch set, watches those objects, and
  posts what it sees. It never names a workspace: the engine routes each event to the
  workspaces that manage the object.

A source's name is lower-case letters, digits and `-`, at most 36 characters, starting and
ending with a letter or digit.

## Objects

`resource_type` and `identity` together name one object, in the watch set, in a signal and in
a resync item.

- **`resource_type`** is the Terraform resource type that manages the object, such as
  `aws_s3_bucket_versioning`.
- **`identity`** is the resource identity the provider recorded, as a JSON object. Its
  attributes are the provider's own, and a value may be null.

Both are needed. A bucket and its versioning have the same identity, and so do an ECS
cluster and an SSM parameter that share a name:

```json
{ "resource_type": "aws_ecs_cluster",   "identity": { "account_id": "111122223333", "name": "web", "region": "us-east-1" } }
{ "resource_type": "aws_ssm_parameter", "identity": { "account_id": "111122223333", "name": "web", "region": "us-east-1" } }
```

A watcher takes both from the watch set and sends both back exactly as given. The engine
matches on the type and on the identity's attributes and values, so a rebuilt identity that
differs in any value, or that adds or drops a key, does not match.

## Paths

Both requests are `POST`. The engine has two URL shapes, and which one it serves depends on
how it was started.

| Engine | Post | Watch set |
|---|---|---|
| default | `/restate/scope/<source>/call/turf.Signals/<source>/Post` | `/restate/scope/<source>/call/turf.Signals/<source>/WatchSet` |
| scopes off | `/turf.Signals/<source>/Post` | `/turf.Signals/<source>/WatchSet` |

`turf-engine drift source add` prints the paths for the engine it spoke to.

## Provider types

A watcher names a **provider type**, never a provider configuration or an instance of one:
`hashicorp/kubernetes`, or in full `registry.opentofu.org/hashicorp/kubernetes`. A short
address gets the default registry host. State written by Terraform names
`registry.terraform.io`, which is a different type; a source that serves such workspaces is
registered with that address in full.

The watch set's answer carries the type in its canonical spelling. A watcher sends that
string back in every event.

An event that names an alias is refused. The source already says which cluster or account.

## The watch set

Request, `Content-Type: application/json`:

```json
{ "provider": "hashicorp/kubernetes", "version": 12, "ceiling_ms": 30000 }
```

- Without `version`, the answer is immediate.
- With the version the watcher holds, the call waits until the version moves or the ceiling
  passes. The ceiling defaults to 30 seconds and is at most 5 minutes.

Answer:

```json
{
  "version": 13,
  "provider": "registry.opentofu.org/hashicorp/kubernetes",
  "built": true,
  "items": [
    { "resource_type": "kubernetes_deployment_v1",
      "identity": { "api_version": "apps/v1", "kind": "Deployment", "name": "checkout", "namespace": "shop" },
      "resource_version": "8812345" }
  ]
}
```

- **`items`** are the objects to watch: every one that a bound workspace manages through this
  provider type, one item for each resource type and identity, sorted by identity and then by
  type. There are no regions, namespaces or selectors; a watcher derives what to watch from
  the objects.
- **`resource_type`** and **`identity`** name the [object](#objects).
- **`resource_version`** is the last version the engine was told for this object, when it has
  one. Two types that share an identity each have their own.
- **`built: false`** means a workspace's table is not ready. Ask again shortly; the items
  given may be incomplete.
- **`timed_out: true`** means the ceiling passed with no change.
- **`capped: true`** means too many callers are waiting on this source. Wait a few seconds
  before asking again.
- **The version is the source's,** not the type's. It can move without these items changing.

For `hashicorp/kubernetes`, an identity has `api_version`, `kind` and `name`, and
`namespace` for a namespaced object. `kubernetes_manifest` records `namespace: ""` for a
cluster-scoped object where the typed resources record no namespace at all. One cluster object
can be several items: held as `kubernetes_deployment` in one workspace and as
`kubernetes_deployment_v1` in another, for example. Each is answered under its own name.

## Posting

`Content-Type: application/cloudevents-batch+json`. The body is a JSON array of
[CloudEvents](https://cloudevents.io) 1.0 in JSON format. Only the batch format is taken: one
event alone is still sent as an array of one. A sender that cannot set the batch content type
may send the same body as `application/json`.

Every event has:

| Attribute | Value |
|---|---|
| `specversion` | `"1.0"` |
| `type` | one of the three below |
| `source` | the drift source's name, the same as in the URL |
| `id` | any non-empty string, unique for the source |
| `time` | optional, RFC 3339 |
| `data` | an object, by type |

Other attributes are ignored.

### `build.turf.signal`

One object may have changed.

```json
{
  "specversion": "1.0", "type": "build.turf.signal", "source": "prod-east",
  "id": "5f2c9a-41", "time": "2026-11-22T19:04:11Z",
  "data": {
    "provider": "registry.opentofu.org/hashicorp/kubernetes",
    "resource_type": "kubernetes_deployment_v1",
    "identity": { "api_version": "apps/v1", "kind": "Deployment", "name": "checkout", "namespace": "shop" },
    "kinds": ["spec"],
    "resource_version": "8812346",
    "managers": ["kubectl-edit"]
  }
}
```

- **`resource_type`** and **`identity`** name the [object](#objects), as the watch set gave
  them. A signal is about that object alone. A change that moves several, such as the deletion
  of a bucket whose versioning is also managed, is a signal for each.
- **`kinds`** say what moved: `created`, `deleted`, `spec`, `metadata`, `data`, `moved`. A
  deletion is a signal whose kinds are `["deleted"]`. The list is empty when the watcher
  knows only that the object was written.
- **`resource_version`** is the object's version after the change: an opaque string that
  names one state of the object.
- **`managers`** say who wrote, when the platform tells: the field managers on Kubernetes,
  the calling principal on AWS.
- **`echo: true`** marks a change the watcher believes the provider itself made.

A signal is a hint. The engine confirms it by reading the resource through its provider
before it reports drift.

### `build.turf.resync`

The watcher's view of the watch set, sent when it may have missed events. A watcher that
can read every object's version sends the whole set. One that follows a log of changes reads
the log again instead, sends those signals, and lists here only what it cannot see. An item
left out says nothing about its object.

```json
{
  "specversion": "1.0", "type": "build.turf.resync", "source": "prod-east", "id": "5f2c9a-42",
  "data": {
    "provider": "registry.opentofu.org/hashicorp/kubernetes",
    "items": [
      { "resource_type": "kubernetes_deployment_v1",
        "identity": { "api_version": "apps/v1", "kind": "Deployment", "name": "checkout", "namespace": "shop" },
        "resource_version": "8812346" },
      { "resource_type": "kubernetes_config_map_v1",
        "identity": { "api_version": "v1", "kind": "ConfigMap", "name": "flags", "namespace": "shop" },
        "absent": true },
      { "resource_type": "kubernetes_manifest",
        "identity": { "api_version": "example.com/v1", "kind": "Widget", "name": "w1", "namespace": "shop" },
        "uncovered": true, "reason": "forbidden" }
    ]
  }
}
```

Each item names its [object](#objects) and is one of:

- a `resource_version`: the object exists at that version. One that differs from the last the
  engine was told marks the object for a read; the first one it is told does not
- nothing more: the watcher sees the object and does not know its version. This marks nothing
- `absent: true`: the object does not exist
- `uncovered: true` with a `reason`: the watcher cannot see it (no permission, a watch that
  never synced). An object the watcher cannot see is never reported absent. A kind the
  platform does not serve at all is different: none of its objects can exist, so they are
  absent.

An item marked uncovered stays so for that source until a later item or signal for it from
the same source says otherwise. Until then the engine reads the object as often as one that
nothing watches. An item left out says nothing, so a watcher that can see the object again sends
an item for it, or a signal.

A watcher that starts does not know what was said under its source's name before, so its first
resync lists every object, the ones it sees included.

### `build.turf.heartbeat`

The watcher is running and watching for this type.

```json
{
  "specversion": "1.0", "type": "build.turf.heartbeat", "source": "prod-east", "id": "5f2c9a-43",
  "data": { "provider": "registry.opentofu.org/hashicorp/kubernetes" }
}
```

A workspace counts a source as live while it has heard from it within its limit, 90 seconds
unless the workspace sets another. Any event counts. A watcher sends a heartbeat about every
30 seconds, from the time it has a watch set to follow.

### Limits for one post

- 1,000 events
- 16 resync events, each with at most 1,000 items
- 16 heartbeats

A larger resync is sent as several posts.

### The answer

```json
{
  "watch_set_version": 13,
  "events":     { "received": 3, "invalid": 0, "ignored": 0, "unbound": 0 },
  "signals":    { "accepted": 1, "unknown": 0, "invalid": 0, "marked": 1, "overflowed": 0 },
  "resync":     { "moved": 0, "deleted": 1, "recorded": 1, "unknown": 0, "invalid": 0, "overflowed": 0, "uncovered": 1 },
  "heartbeats": { "accepted": 1, "invalid": 0 }
}
```

- **`watch_set_version`** is in every answer. When it differs from the version the watcher
  holds, the watch set has changed: read it again.
- **`events.invalid`** counts events refused whole: a wrong `source`, a missing `id`, another
  `specversion`, or one past a limit. It should be zero.
- **`events.ignored`** counts event types the engine does not know.
- **`events.unbound`** counts events for a type no workspace has bound to this source. This
  is normal until a workspace binds it.
- **`signals.accepted`** were for an object some workspace manages. **`signals.unknown`**
  were for an object none does: the watch set moved, or the type and identity were not sent
  back as given. **`signals.invalid`** have an identity that is not a JSON object, or are for
  a provider type the source does not cover. A signal with no resource type is not invalid: it
  means every object with that identity (see [Versions](#versions)). **`signals.marked`** is how
  many resources were queued for a confirming read.
- **`signals.building: true`** means a workspace was not ready and took nothing. Send again
  after the watch set moves.
- **`resync.moved`** and **`resync.deleted`** are what the resync showed had changed.
  **`resync.recorded`** are versions the engine noted for the first time.

Nothing in the answer asks for a resync. A watcher resyncs when it starts, when the watch
set changes, after it lists again, after it drops events, after the engine was unreachable
for a while, and on a timer. One that recovers by signals alone need not send one.

## Status codes

| Status | Meaning |
|---|---|
| 200 | Taken. Refusals of single events are counted in the answer. |
| 400 | The body is not a JSON array, the source's name is malformed, or the URL shape is not the one the engine serves. |
| 404 | The source is not registered, or not for this provider type, or was removed while a watch set call waited. |
| 415 | The content type is neither the CloudEvents batch type nor `application/json`. |
| 401, 403 | From a proxy in front of the engine: the credential was refused. |

## Authentication

The engine's endpoint checks no credential itself. It is meant to sit behind a proxy that
does, and that admits a watcher to its own source's two paths and nothing else. The
[Envoy example](https://github.com/turfbuild/turf-watcher-kubernetes/tree/main/examples/envoy)
of Turf watcher for Kubernetes is one that verifies a Kubernetes service account token.

## What a covering watcher promises

A workspace sweeps the resources of a live source less often, because the source is
watching them. A watcher that heartbeats is making three promises:

1. It watches every object in the watch set, and follows the watch set as it changes.
2. It makes good anything that may have lost events, by a resync or by reading its log
   again, and reports what it cannot see as uncovered.
3. It heartbeats only while it is running and watching.

## Versions

In Turf 1.6 and 1.7.0 a watch set item, a signal and a resync item have no `resource_type`.
The two forms meet in two ways:

- **A watcher of this protocol with an older engine** finds watch set items that name no
  resource type. It sends no heartbeat, since it watches nothing, and says that it needs
  Turf 1.7.1 or later.
- **An older watcher with Turf 1.7.1 or later** goes on working as it did. The engine reads a
  signal or an item with no `resource_type` as one for every object with that identity. A watcher
  written against this document always sends the type.

Both sides ignore fields they do not know.
