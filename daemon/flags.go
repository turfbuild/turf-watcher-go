// Package daemon is what every watcher's main needs around its feeds: flags
// with an environment variable for each, the logger, the bearer token's file,
// the probe and metrics servers, and the loop that runs it all until a signal.
//
//	flags := daemon.NewFlags("my-watcher", version)
//	var o daemon.Options
//	o.AddFlags(flags)
//	source := flags.String("source", "", "the drift source this watcher feeds (required)")
//	if err := flags.Parse(os.Args[1:]); err != nil { ... }
package daemon

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

// EnvPrefix starts the environment variable of every flag: --engine-url is
// TURF_WATCHER_ENGINE_URL.
const EnvPrefix = "TURF_WATCHER_"

// Env is a flag's environment variable.
func Env(flagName string) string {
	return EnvPrefix + strings.ToUpper(strings.ReplaceAll(flagName, "-", "_"))
}

// Flags is a flag set whose defaults come from the environment, so that a
// manifest can configure a watcher with env alone. A flag on the command line
// wins over its variable.
type Flags struct {
	// ShowVersion is --version, after Parse.
	ShowVersion bool

	name, version string
	fs            *flag.FlagSet
	errs          []error // environment values that do not parse
}

// NewFlags starts a program's flags, with --version among them.
func NewFlags(name, version string) *Flags {
	f := &Flags{name: name, version: version, fs: flag.NewFlagSet(name, flag.ContinueOnError)}
	f.fs.BoolVar(&f.ShowVersion, "version", false, "print the version and exit")
	return f
}

// Parse reads the command line. With --version it looks no further, so that
// no other flag is required. The error is flag.ErrHelp after --help.
func (f *Flags) Parse(args []string) error {
	if err := f.fs.Parse(args); err != nil {
		return err
	}
	if f.ShowVersion {
		return nil
	}
	if f.fs.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", f.fs.Arg(0))
	}
	return errors.Join(f.errs...)
}

// IsSet says whether a flag was given, on the command line or in the
// environment.
func (f *Flags) IsSet(name string) bool {
	_, set := os.LookupEnv(Env(name))
	f.fs.Visit(func(x *flag.Flag) { set = set || x.Name == name })
	return set
}

// fromEnv is a flag's default: its variable's value if that is set and
// parses, def otherwise.
func fromEnv[T any](f *Flags, name string, def T, parse func(string) (T, error)) T {
	s, ok := os.LookupEnv(Env(name))
	if !ok {
		return def
	}
	v, err := parse(s)
	if err != nil {
		f.errs = append(f.errs, fmt.Errorf("$%s: %w", Env(name), err))
		return def
	}
	return v
}

func usage(name, text string) string { return text + " ($" + Env(name) + ")" }

// String defines a string flag.
func (f *Flags) String(name, def, text string) *string {
	def = fromEnv(f, name, def, func(s string) (string, error) { return s, nil })
	return f.fs.String(name, def, usage(name, text))
}

// Bool defines a boolean flag, false by default.
func (f *Flags) Bool(name, text string) *bool {
	return f.fs.Bool(name, fromEnv(f, name, false, strconv.ParseBool), usage(name, text))
}

// Int defines an integer flag.
func (f *Flags) Int(name string, def int, text string) *int {
	return f.fs.Int(name, fromEnv(f, name, def, strconv.Atoi), usage(name, text))
}

// Duration defines a duration flag.
func (f *Flags) Duration(name string, def time.Duration, text string) *time.Duration {
	return f.fs.Duration(name, fromEnv(f, name, def, time.ParseDuration), usage(name, text))
}

// List defines a flag that is repeatable and comma-separated, its values
// distinct. Its first use on the command line replaces the default (or the
// environment's list); later ones add to it.
func (f *Flags) List(name string, def []string, text string) *[]string {
	l := &list{values: fromEnv(f, name, slices.Clone(def), func(s string) ([]string, error) { return split(nil, s), nil })}
	f.fs.Var(l, name, usage(name, text+"; repeatable, or comma-separated"))
	return &l.values
}

type list struct {
	values []string
	set    bool
}

func (l *list) String() string { return strings.Join(l.values, ",") }

func (l *list) Set(v string) error {
	if !l.set {
		l.values, l.set = nil, true
	}
	l.values = split(l.values, v)
	return nil
}

// split adds s's comma-separated values to those not already there.
func split(to []string, s string) []string {
	for p := range strings.SplitSeq(s, ",") {
		if p = strings.TrimSpace(p); p != "" && !slices.Contains(to, p) {
			to = append(to, p)
		}
	}
	return to
}
