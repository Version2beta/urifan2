// Package cli implements the urifan command line. It only configures the
// urifan library; forwarding policy lives in the library.
package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Version2beta/urifan"
)

// Exit codes.
const (
	ExitOK              = 0
	ExitFailure         = 1 // unexpected destination loss, fatal source error, listener failure
	ExitUsage           = 2 // invalid arguments or configuration
	ExitStartup         = 3 // an endpoint could not be opened or bound
	ExitShutdownTimeout = 4 // graceful drain exceeded --shutdown-timeout
	ExitCanceled        = 130
)

// Version is the CLI version string.
var Version = "0.1.0"

const usage = `usage: urifan [options] SOURCE DESTINATION...

Distribute one source to multiple URI-addressed destinations. Destinations
receive future data only. Diagnostics go to stderr, never into payloads.

URIs: file:///abs/path  fifo:///abs/path  tcp://host:port  unix:///abs/path  udp://host:port

Source (exactly one):
  --source URI               open directly: read file/FIFO, connect tcp/unix, bind udp
  --connect-source URI       same as --source
  --listen-source URI        listen on tcp/unix; one active source connection at a time;
                             each new connection continues the same logical stream
Destinations (at least one):
  --destination URI          open directly: create file, open FIFO, connect tcp/unix, send udp
  --connect-destination URI  same as --destination
  --listen-destination URI   listen on tcp/unix; each accepted client is a destination
Endpoint modifiers (apply to the endpoint immediately before them):
  --append                   file destination: append to an existing file
  --truncate                 file destination: truncate an existing file
  --create-fifo              fifo endpoint: create the FIFO if missing (never removed)
  --max-datagram N           udp destination: payload ceiling (default 65507)
Options:
  --packet-size N            stream packet size in bytes (default 1200)
  --flush-interval D         partial packet flush interval (default 10ms)
  --queue-packets N          per-destination backlog packets (default 256)
  --queue-bytes SIZE         per-destination backlog bytes (default 4MiB)
  --max-destinations N       active destination limit (default 256)
  --max-retained SIZE        global retained packet storage (default 64MiB)
  --max-listeners N          listener limit (default 64)
  --max-pending N            concurrent FIFO destination preparations (default 64)
  --connect-timeout D        outgoing tcp/unix connect deadline (default 10s)
  --shutdown-timeout D       graceful drain deadline (default 5s)
  --event-buffer N           event queue capacity (default 1024)
  --quiet                    log only warnings and unexpected failures
  --help, --version
SIZE accepts a byte count or a K, M, G suffix (binary, e.g. 4M, 4MiB).
D uses Go duration syntax (e.g. 250ms, 5s).

Exit status: 0 success; 1 runtime failure (any unexpected destination loss,
fatal source or listener error); 2 usage; 3 startup failure; 4 shutdown
timeout; 130 aborted by a second interrupt.
`

// Options are CLI-only settings.
type Options struct {
	Quiet   bool
	Help    bool
	Version bool
}

type usageError struct{ msg string }

func (e usageError) Error() string { return e.msg }

// Parse converts arguments (without the program name) into a library Config.
func Parse(args []string) (urifan.Config, Options, error) {
	var cfg urifan.Config
	var opts Options
	var last *urifan.Endpoint
	sourceSet := false
	bad := func(format string, a ...any) error { return usageError{fmt.Sprintf(format, a...)} }
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if !strings.HasPrefix(arg, "--") {
			return cfg, opts, bad("unexpected argument %q", arg)
		}
		name, value, hasValue := strings.Cut(arg[2:], "=")
		need := func() (string, error) {
			if hasValue {
				return value, nil
			}
			if i+1 >= len(args) {
				return "", bad("--%s requires a value", name)
			}
			i++
			return args[i], nil
		}
		flagOnly := func() error {
			if hasValue {
				return bad("--%s takes no value", name)
			}
			return nil
		}
		intVal := func() (int, error) {
			v, err := need()
			if err != nil {
				return 0, err
			}
			n, err := strconv.Atoi(v)
			if err != nil || n <= 0 {
				return 0, bad("--%s: %q is not a positive integer", name, v)
			}
			return n, nil
		}
		sizeVal := func() (int64, error) {
			v, err := need()
			if err != nil {
				return 0, err
			}
			n, err := parseSize(v)
			if err != nil {
				return 0, bad("--%s: %v", name, err)
			}
			return n, nil
		}
		durVal := func() (time.Duration, error) {
			v, err := need()
			if err != nil {
				return 0, err
			}
			d, err := time.ParseDuration(v)
			if err != nil || d <= 0 {
				return 0, bad("--%s: %q is not a positive duration", name, v)
			}
			return d, nil
		}
		modifier := func() (*urifan.Endpoint, error) {
			if last == nil {
				return nil, bad("--%s must follow an endpoint", name)
			}
			return last, nil
		}
		var err error
		switch name {
		case "source", "connect-source", "listen-source":
			var v string
			if v, err = need(); err != nil {
				return cfg, opts, err
			}
			if sourceSet {
				return cfg, opts, bad("only one source may be given")
			}
			sourceSet = true
			cfg.Source = urifan.Endpoint{URI: v}
			if name == "listen-source" {
				cfg.Source.Mode = urifan.Listen
			}
			last = &cfg.Source
		case "destination", "connect-destination", "listen-destination":
			var v string
			if v, err = need(); err != nil {
				return cfg, opts, err
			}
			ep := urifan.Endpoint{URI: v}
			if name == "listen-destination" {
				ep.Mode = urifan.Listen
			}
			cfg.Destinations = append(cfg.Destinations, ep)
			last = &cfg.Destinations[len(cfg.Destinations)-1]
		case "append", "truncate", "create-fifo":
			if err = flagOnly(); err != nil {
				return cfg, opts, err
			}
			ep, err := modifier()
			if err != nil {
				return cfg, opts, err
			}
			switch name {
			case "append":
				ep.FileMode = urifan.Append
			case "truncate":
				ep.FileMode = urifan.Truncate
			default:
				ep.CreateFIFO = true
			}
		case "max-datagram":
			ep, err := modifier()
			if err != nil {
				return cfg, opts, err
			}
			if ep.MaxDatagram, err = intVal(); err != nil {
				return cfg, opts, err
			}
		case "packet-size":
			cfg.PacketSize, err = intVal()
		case "queue-packets":
			cfg.QueuePackets, err = intVal()
		case "max-destinations":
			cfg.MaxDestinations, err = intVal()
		case "max-listeners":
			cfg.MaxListeners, err = intVal()
		case "max-pending":
			cfg.MaxPending, err = intVal()
		case "event-buffer":
			cfg.EventBuffer, err = intVal()
		case "queue-bytes":
			var n int64
			n, err = sizeVal()
			cfg.QueueBytes = int(n)
		case "max-retained":
			cfg.MaxRetainedBytes, err = sizeVal()
		case "flush-interval":
			cfg.FlushInterval, err = durVal()
		case "connect-timeout":
			cfg.ConnectTimeout, err = durVal()
		case "shutdown-timeout":
			cfg.ShutdownTimeout, err = durVal()
		case "quiet":
			err = flagOnly()
			opts.Quiet = true
		case "help":
			opts.Help = true
		case "version":
			opts.Version = true
		default:
			return cfg, opts, bad("unknown option --%s", name)
		}
		if err != nil {
			return cfg, opts, err
		}
	}
	if opts.Help || opts.Version {
		return cfg, opts, nil
	}
	if !sourceSet {
		return cfg, opts, bad("a source is required (--source, --connect-source or --listen-source)")
	}
	if len(cfg.Destinations) == 0 {
		return cfg, opts, bad("at least one destination is required")
	}
	return cfg, opts, cfg.Validate()
}

func parseSize(v string) (int64, error) {
	s := strings.ToUpper(strings.TrimSpace(v))
	mult := int64(1)
	for _, suf := range []struct {
		s string
		m int64
	}{{"GIB", 1 << 30}, {"MIB", 1 << 20}, {"KIB", 1 << 10}, {"G", 1 << 30}, {"M", 1 << 20}, {"K", 1 << 10}, {"B", 1}} {
		if strings.HasSuffix(s, suf.s) {
			s, mult = strings.TrimSuffix(s, suf.s), suf.m
			break
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n <= 0 || n > (1<<62)/mult {
		return 0, fmt.Errorf("%q is not a positive size", v)
	}
	return n * mult, nil
}

func prefixed(err error) string {
	if s := err.Error(); strings.HasPrefix(s, "urifan: ") {
		return s
	}
	return "urifan: " + err.Error()
}

// Main runs the CLI. Each value received on interrupts escalates: the first
// requests a graceful stop, the second aborts.
func Main(args []string, stderr io.Writer, interrupts <-chan os.Signal) int {
	cfg, opts, err := Parse(args)
	if opts.Help {
		fmt.Fprint(stderr, usage)
		return ExitOK
	}
	if opts.Version {
		fmt.Fprintln(stderr, "urifan", Version)
		return ExitOK
	}
	if err != nil {
		fmt.Fprintln(stderr, prefixed(err))
		var u usageError
		if errors.As(err, &u) {
			fmt.Fprintln(stderr, "run 'urifan --help' for usage")
		}
		return ExitUsage
	}
	r, err := urifan.New(cfg)
	if err != nil {
		fmt.Fprintln(stderr, prefixed(err))
		return ExitUsage
	}
	logDone := make(chan struct{})
	go func() {
		defer close(logDone)
		var reported uint64
		warnLost := func() {
			if n := r.LostEvents(); n > reported {
				fmt.Fprintf(stderr, "urifan: warning: %d events lost (diagnostic overload)\n", n-reported)
				reported = n
			}
		}
		for ev := range r.Events() {
			warnLost()
			if ev.Kind == urifan.ListenerReady {
				fmt.Fprintf(stderr, "urifan: listening %s on %s\n", ev.Endpoint.URI, ev.Addr)
				continue
			}
			if opts.Quiet && !ev.Unexpected && ev.Kind != urifan.SourceRejected && ev.Kind != urifan.DestinationRejected {
				continue
			}
			level := "info"
			if ev.Unexpected {
				level = "error"
			} else if ev.Kind == urifan.SourceRejected || ev.Kind == urifan.DestinationRejected {
				level = "warning"
			}
			fmt.Fprintf(stderr, "urifan: %s: %s\n", level, ev)
		}
		warnLost()
	}()
	if err := r.Start(context.Background()); err != nil {
		<-logDone
		fmt.Fprintln(stderr, err)
		return ExitStartup
	}
	go func() {
		count := 0
		for {
			select {
			case <-interrupts:
				count++
				if count == 1 {
					fmt.Fprintln(stderr, "urifan: stopping gracefully (interrupt again to abort)")
					r.Stop()
				} else {
					fmt.Fprintln(stderr, "urifan: aborting")
					r.Cancel()
				}
			case <-r.Done():
				return
			}
		}
	}()
	err = r.Wait(context.Background())
	<-logDone
	if err == nil {
		return ExitOK
	}
	fmt.Fprintf(stderr, "urifan: run failed: %s\n", strings.ReplaceAll(err.Error(), "\n", "; "))
	switch {
	case errors.Is(err, urifan.ErrShutdownTimeout):
		return ExitShutdownTimeout
	case errors.Is(err, context.Canceled):
		return ExitCanceled
	default:
		return ExitFailure
	}
}
