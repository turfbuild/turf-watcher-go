# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

The platform-neutral half of a Turf watcher, as a Go library. A watcher long-polls a drift
source's watch set at the Turf engine, watches those objects on its platform, and posts
CloudEvents batches to the engine's `turf.Signals` endpoint. `docs/protocol.md` is the wire
contract. The README shows how to write a watcher and must stay in sync with `feed.Input`
and `daemon`.

## Commands

```sh
make test   # go test ./... -race
make lint   # go vet, gofmt check, golangci-lint (pinned in GNUmakefile)
make pure   # no platform's SDK among the dependencies, and one direct dependency
```

A single test: `go test ./feed -run TestOutageReplays -count=1`.

## Architecture

- `watcher`: the shared types, and `Engine`, the seam between `feed` and `signals`.
- `signals`: the HTTP client. CloudEvents encoding, splitting at the endpoint's per-post
  bounds, the token file read per request.
- `feed`: the watch-set loop, the coalescing queue, delivery with backoff, heartbeats,
  metrics. `input.go` is the contract with the platform; its comments are the specification.
- `daemon`: flags, logger, token file, probe and metrics servers, the run loop.
- `signalstest`: an in-memory endpoint. `cmd/fake-signals` serves it.

## Constraints

- **Pure.** No `k8s.io`, `sigs.k8s.io` or AWS import, in tests either. The only direct
  dependency is `github.com/prometheus/client_golang`.
- **`Input` has two kinds of implementation:** one that lists current versions (an informer)
  and one that replays a log. `feed/input_test.go` has one of each. A change to the interface
  must leave both simple.
- **`Signal` and `RequestResync` never block and never call the input.** Inputs call them
  from event handlers, with their own lock held.
- **`Apply`, `Stop` and `Resync` never overlap.** `inputMu` sees to it.
- **A dropped signal is always counted** in the next `ResyncRequest`, with the earliest time
  merged into it.
- **A heartbeat is a claim of coverage.** It goes out only while `Input.Watching` is nil, and
  never before the engine has answered with a watch set: one too old for the protocol takes
  heartbeats too.
- **A resource type and an identity name an object** (`watcher.Object`). Key by both. They go
  back byte for byte; never rebuild one.
- **No content in a signal or a log line.** Metadata only.
- **Metric names and flag names are an interface.** Deployments depend on them.
- **Workflows** pin every action to a full commit SHA with a `# vX.Y.Z` comment.
  `permissions: {}` sits at the top, with grants per job, and checkouts use
  `persist-credentials: false`. A pinned tool version carries a `# renovate:` comment.
- No licence headers in source files; `LICENSE` (Apache-2.0) and `NOTICE` cover the repo.
- This repo is public and standalone. Code, comments and docs describe behaviour. They name
  no downstream consumer, internal project or ticket id.
