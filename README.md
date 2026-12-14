# Turf watcher library for Go

A Turf watcher tells the Turf engine when an object that Turf manages may have changed
outside Turf. The engine then reads the object through its provider and reports the drift.
This library is the part of a watcher that is the same on every platform.
[Turf watcher for Kubernetes](https://github.com/turfbuild/turf-watcher-kubernetes) is a
complete watcher.

The library imports no platform's SDK. Its one direct dependency is the Prometheus client.

> A watcher needs a Turf engine that serves this version of the drift signals protocol: Turf 1.7.1 or later.

## Packages

| Package | What it has |
|---|---|
| [`watcher`](watcher) | The types both sides share: the watch set, signals, resyncs, heartbeats. |
| [`signals`](signals) | The HTTP client of the engine's `turf.Signals` endpoint. |
| [`feed`](feed) | Everything between the engine and your platform: the watch set's long poll, the queue, delivery, heartbeats, metrics. You write its `Input`. |
| [`daemon`](daemon) | What a watcher's `main` needs: flags with environment defaults, the logger, the token file, probes, metrics, shutdown. |
| [`signalstest`](signalstest) | An in-memory endpoint for tests. `cmd/fake-signals` serves it from its own process. |

[`docs/protocol.md`](docs/protocol.md) is the HTTP contract.

## Writing a watcher

You write one interface, [`feed.Input`](feed/input.go):

```go
type Input interface {
	// Follow this set from now on. Call RequestResync(why) once you can report on it.
	Apply(ctx context.Context, set watcher.WatchSet, why Reason)
	// Watch nothing until the next Apply.
	Stop()
	// Make good what was lost, and answer what to report, if anything.
	Resync(ctx context.Context, req ResyncRequest) (items []watcher.ResyncItem, post bool)
	// Are you covering the set? Heartbeats go out only while this is nil.
	Watching() error
	// Have you caught up? This feeds the readiness probe.
	Ready() error
}
```

When an object moves, the input calls `Signal` on the feed. A resource type and an identity
name the object, and go back exactly as the watch set gave them.

How `Resync` recovers depends on the platform:

- **You can read an object's current version.** Answer every item with its version, or as
  absent. The engine compares.
- **You follow a log of changes.** Go back to `req.Since`, the earliest change whose signal
  was lost, or to where you had read if that is earlier, and send the signals again, oldest
  first. Answer only the items you cannot see, or `post` false when there are none.

Either way, an object you cannot see is `Uncovered`, never `Absent`.

A watcher is then an engine client, a feed and an input:

```go
func main() {
	if err := run(os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "my-watcher:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	flags := daemon.NewFlags("my-watcher", version)
	var o daemon.Options
	o.AddFlags(flags)
	source := flags.String("source", "", "the drift source this watcher feeds (required)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.ShowVersion {
		fmt.Println("my-watcher", version)
		return nil
	}
	log, err := o.Logger()
	if err != nil {
		return err
	}
	client, err := o.Client(*source)
	if err != nil {
		return err
	}
	reg := daemon.NewRegistry()
	f, err := feed.New(o.Feed("hashicorp/example", *source, log, feed.NewMetrics(reg)), client)
	if err != nil {
		return err
	}
	in := newInput(f) // the feed is where the input sends signals
	return daemon.Run(context.Background(), &o, log, reg, daemon.Task{
		Run:   func(ctx context.Context) error { return f.Run(ctx, in) },
		Ready: f.Ready,
	})
}
```

[`feed/example_test.go`](feed/example_test.go) has a whole input that watches files, run
against the in-memory endpoint.

One process may run several feeds, one for each drift source and provider type. They share a
`feed.Metrics`, whose series carry `provider` and `source` labels.

## Development

```sh
make test   # go test ./... -race
make lint   # go vet, gofmt, golangci-lint
make pure   # fails if a platform's SDK is among the dependencies
```

## License

[Apache-2.0](LICENSE)
