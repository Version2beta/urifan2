// Package urifan distributes one source's data to multiple URI-addressed
// destinations with bounded buffering and independent connection lifetimes.
//
// A Relay reads one logical source (opened directly or supplied by a
// listener), assembles packets and forwards every packet to the destinations
// that were active when the packet began. Slow or failed destinations are
// removed without stalling the source or other destinations. Destinations
// receive future data only; nothing is replayed.
package urifan

import (
	"errors"
	"fmt"
	"net/url"
	"time"
)

// Mode says how an endpoint address is used. The URI alone never decides
// whether a TCP or Unix address is dialed or listened on.
type Mode int

const (
	// Open opens the endpoint directly: read/write a file or FIFO, connect to
	// a TCP/Unix address, bind a UDP source or send to a UDP destination.
	Open Mode = iota
	// Listen binds a TCP/Unix listener. A source listener accepts one active
	// source connection at a time; a destination listener turns every accepted
	// connection into an independent destination.
	Listen
)

func (m Mode) String() string {
	if m == Listen {
		return "listen"
	}
	return "open"
}

// FileMode is explicit authority to change an existing output file.
type FileMode int

const (
	// Exclusive creates a new file and fails if the path exists (default).
	Exclusive FileMode = iota
	// Append appends to an existing file, or creates it.
	Append
	// Truncate truncates an existing file, or creates it.
	Truncate
)

// Endpoint is one URI plus its role-specific options.
type Endpoint struct {
	// URI is a urihandler URI: file:///abs, fifo:///abs, tcp://host:port,
	// unix:///abs or udp://host:port.
	URI string
	// Mode selects direct opening or listening (TCP/Unix only).
	Mode Mode
	// FileMode applies to file destinations only.
	FileMode FileMode
	// CreateFIFO permits creating a missing FIFO (FIFO endpoints only). Created
	// FIFOs are never removed by urifan.
	CreateFIFO bool
	// MaxDatagram is a UDP destination's payload ceiling. Zero means 65507.
	// A packet larger than the ceiling removes that destination with
	// ErrPacketTooLarge; it is never split or truncated.
	MaxDatagram int
}

func (e Endpoint) String() string { return e.Mode.String() + " " + e.URI }

// Config configures a Relay. Zero numeric fields select the documented
// defaults; negative values are invalid.
type Config struct {
	Source       Endpoint
	Destinations []Endpoint

	// PacketSize is the stream packet assembly size in payload bytes
	// (default 1200, max 1 MiB). It never splits or merges UDP datagrams.
	PacketSize int
	// FlushInterval bounds how long a partial stream packet waits, measured
	// from its first byte (default 10ms).
	FlushInterval time.Duration

	// QueuePackets and QueueBytes bound each active destination's backlog,
	// including packets handed to urihandler and the write in progress
	// (defaults 256 packets, 4 MiB). Exceeding either removes the destination.
	QueuePackets int
	QueueBytes   int
	// MaxDestinations bounds simultaneously active destinations, including
	// direct ones (default 256). Extra accepted clients are rejected.
	MaxDestinations int
	// MaxRetainedBytes bounds packet storage retained for all destinations,
	// counted by allocation capacity (default 64 MiB). Under pressure the
	// destination holding the oldest outstanding packet is evicted.
	MaxRetainedBytes int64
	// MaxListeners bounds configured listeners (default 64).
	MaxListeners int
	// MaxPending bounds destinations being prepared concurrently, i.e. FIFO
	// destinations awaiting a reader (default 64).
	MaxPending int

	// ConnectTimeout bounds outgoing TCP/Unix connection establishment
	// (default 10s). Waiting for clients or FIFO readers is not a timeout.
	ConnectTimeout time.Duration
	// ShutdownTimeout bounds graceful draining after Stop or final EOF
	// (default 5s). At expiry remaining work is cancelled.
	ShutdownTimeout time.Duration
	// EventBuffer is the capacity of the Events channel (default 1024).
	EventBuffer int
}

// Defaults.
const (
	DefaultPacketSize       = 1200
	DefaultFlushInterval    = 10 * time.Millisecond
	DefaultQueuePackets     = 256
	DefaultQueueBytes       = 4 << 20
	DefaultMaxDestinations  = 256
	DefaultMaxRetainedBytes = 64 << 20
	DefaultMaxListeners     = 64
	DefaultMaxPending       = 64
	DefaultConnectTimeout   = 10 * time.Second
	DefaultShutdownTimeout  = 5 * time.Second
	DefaultEventBuffer      = 1024
	MaxPacketSize           = 1 << 20
	MaxUDPPayload           = 65507
)

// Errors. Use errors.Is; returned errors wrap these with endpoint detail.
var (
	ErrConfig           = errors.New("urifan: invalid configuration")
	ErrStartup          = errors.New("urifan: startup failed")
	ErrSourceFailed     = errors.New("urifan: source failed")
	ErrDestinationLost  = errors.New("urifan: destination lost unexpectedly")
	ErrBacklogExceeded  = errors.New("urifan: destination backlog exceeded")
	ErrStoragePressure  = errors.New("urifan: evicted under retained-storage pressure")
	ErrPacketTooLarge   = errors.New("urifan: packet exceeds destination datagram ceiling")
	ErrPacketsDropped   = errors.New("urifan: packets dropped under retained-storage pressure")
	ErrShutdownTimeout  = errors.New("urifan: graceful shutdown timed out")
	ErrPeerClosed       = errors.New("urifan: destination closed by peer")
	ErrDestinationLimit = errors.New("urifan: active destination limit reached")
	ErrSourceBusy       = errors.New("urifan: a source connection is already active")
	ErrListenerFailed   = errors.New("urifan: listener failed")
	ErrAlreadyStarted   = errors.New("urifan: relay already started")
	ErrNotStarted       = errors.New("urifan: relay not started")
	ErrFIFOPreparation  = errors.New("urifan: FIFO destination preparation failed")
)

func (c Config) withDefaults() Config {
	def := func(v *int, d int) {
		if *v == 0 {
			*v = d
		}
	}
	def(&c.PacketSize, DefaultPacketSize)
	def(&c.QueuePackets, DefaultQueuePackets)
	def(&c.QueueBytes, DefaultQueueBytes)
	def(&c.MaxDestinations, DefaultMaxDestinations)
	def(&c.MaxListeners, DefaultMaxListeners)
	def(&c.MaxPending, DefaultMaxPending)
	def(&c.EventBuffer, DefaultEventBuffer)
	if c.FlushInterval == 0 {
		c.FlushInterval = DefaultFlushInterval
	}
	if c.MaxRetainedBytes == 0 {
		c.MaxRetainedBytes = DefaultMaxRetainedBytes
	}
	if c.ConnectTimeout == 0 {
		c.ConnectTimeout = DefaultConnectTimeout
	}
	if c.ShutdownTimeout == 0 {
		c.ShutdownTimeout = DefaultShutdownTimeout
	}
	c.Destinations = append([]Endpoint(nil), c.Destinations...)
	for i := range c.Destinations {
		if c.Destinations[i].MaxDatagram == 0 && scheme(c.Destinations[i].URI) == "udp" {
			c.Destinations[i].MaxDatagram = MaxUDPPayload
		}
	}
	return c
}

func scheme(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return u.Scheme
}

func configErr(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrConfig, fmt.Sprintf(format, args...))
}

// Validate checks c (after defaults) without opening any resource.
func (c Config) Validate() error {
	_, err := c.normalize()
	return err
}

func (c Config) normalize() (Config, error) {
	c = c.withDefaults()
	if c.PacketSize < 1 || c.PacketSize > MaxPacketSize {
		return c, configErr("packet size %d outside 1..%d", c.PacketSize, MaxPacketSize)
	}
	if c.FlushInterval < 0 || c.ConnectTimeout < 0 || c.ShutdownTimeout < 0 {
		return c, configErr("durations must not be negative")
	}
	if c.QueuePackets < 1 || c.QueueBytes < 1 || c.MaxDestinations < 1 || c.MaxRetainedBytes < 1 || c.MaxListeners < 1 || c.MaxPending < 1 || c.EventBuffer < 1 {
		return c, configErr("limits must be positive")
	}
	minRetained := int64(c.PacketSize)
	if scheme(c.Source.URI) == "udp" {
		minRetained = 65536
	}
	if c.MaxRetainedBytes < minRetained {
		return c, configErr("max retained bytes %d below the largest packet (%d)", c.MaxRetainedBytes, minRetained)
	}
	if c.Source.URI == "" {
		return c, configErr("a source is required")
	}
	if err := validateEndpoint(c.Source, false); err != nil {
		return c, err
	}
	if len(c.Destinations) == 0 {
		return c, configErr("at least one destination or destination listener is required")
	}
	listeners, direct, fifos := 0, 0, 0
	if c.Source.Mode == Listen {
		listeners++
	}
	srcScheme := scheme(c.Source.URI)
	for _, d := range c.Destinations {
		if err := validateEndpoint(d, true); err != nil {
			return c, err
		}
		if d.Mode == Listen {
			listeners++
			continue
		}
		direct++
		if scheme(d.URI) == "fifo" {
			fifos++
		}
		if scheme(d.URI) == "udp" && srcScheme != "udp" && c.PacketSize > d.MaxDatagram {
			return c, configErr("packet size %d exceeds datagram ceiling %d of %s", c.PacketSize, d.MaxDatagram, d.URI)
		}
	}
	if listeners > c.MaxListeners {
		return c, configErr("%d listeners exceed limit %d", listeners, c.MaxListeners)
	}
	if direct > c.MaxDestinations {
		return c, configErr("%d direct destinations exceed limit %d", direct, c.MaxDestinations)
	}
	if fifos > c.MaxPending {
		return c, configErr("%d FIFO destinations exceed pending-preparation limit %d", fifos, c.MaxPending)
	}
	return c, nil
}

func validateEndpoint(e Endpoint, destination bool) error {
	role := "source"
	if destination {
		role = "destination"
	}
	u, err := url.Parse(e.URI)
	if err != nil || u.Scheme == "" {
		return configErr("%s %q is not a URI", role, e.URI)
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.User != nil {
		return configErr("%s %q: query, fragment and credentials are not supported", role, e.URI)
	}
	s := u.Scheme
	switch s {
	case "file", "fifo", "tcp", "unix", "udp":
	default:
		return configErr("%s %q: unsupported scheme %q", role, e.URI, s)
	}
	if e.Mode != Open && e.Mode != Listen {
		return configErr("%s %q: invalid mode", role, e.URI)
	}
	if e.Mode == Listen && s != "tcp" && s != "unix" {
		return configErr("%s %q: only tcp and unix endpoints can listen", role, e.URI)
	}
	if e.FileMode != Exclusive && (!destination || s != "file") {
		return configErr("%s %q: append/truncate apply only to file destinations", role, e.URI)
	}
	if e.FileMode < Exclusive || e.FileMode > Truncate {
		return configErr("%s %q: invalid file mode", role, e.URI)
	}
	if e.CreateFIFO && s != "fifo" {
		return configErr("%s %q: create-fifo applies only to fifo endpoints", role, e.URI)
	}
	if e.MaxDatagram != 0 && (!destination || s != "udp") {
		return configErr("%s %q: max-datagram applies only to udp destinations", role, e.URI)
	}
	if e.MaxDatagram < 0 || e.MaxDatagram > MaxUDPPayload {
		return configErr("%s %q: max-datagram outside 1..%d", role, e.URI, MaxUDPPayload)
	}
	return nil
}
