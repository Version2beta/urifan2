package urifan

import (
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// EventKind classifies an Event.
type EventKind int

const (
	// ListenerReady: a listener is bound. Addr is its local address.
	ListenerReady EventKind = iota
	// SourceOpened: a directly opened source (or FIFO writer session endpoint)
	// is open.
	SourceOpened
	// SourceConnected: a source listener accepted the active source connection.
	SourceConnected
	// SourceDisconnected: a source connection or FIFO session ended. Err is
	// nil for normal peer EOF; non-nil (Unexpected) for a read error.
	SourceDisconnected
	// SourceRejected: an extra source connection was refused (ErrSourceBusy).
	SourceRejected
	// SourceEOF: final EOF from a directly opened finite source.
	SourceEOF
	// SourceFailed: fatal source error; the run terminates with an error.
	SourceFailed
	// DestinationAdded: a destination became active.
	DestinationAdded
	// DestinationRemoved: a destination was closed and removed. Unexpected
	// reports whether this was a failure (peer loss, write error, backlog,
	// pressure, oversize) rather than requested shutdown.
	DestinationRemoved
	// DestinationRejected: an accepted client was refused (ErrDestinationLimit).
	DestinationRejected
	// DestinationFailed: a destination could not be prepared (FIFO error).
	DestinationFailed
	// ListenerFailed: a listener stopped unexpectedly.
	ListenerFailed
	// PacketDropped: a packet could not be admitted under storage pressure.
	PacketDropped
	// ShutdownTimedOut: graceful draining exceeded ShutdownTimeout.
	ShutdownTimedOut
)

var kindNames = [...]string{"listener-ready", "source-opened", "source-connected", "source-disconnected", "source-rejected", "source-eof", "source-failed", "destination-added", "destination-removed", "destination-rejected", "destination-failed", "listener-failed", "packet-dropped", "shutdown-timeout"}

func (k EventKind) String() string {
	if int(k) >= 0 && int(k) < len(kindNames) {
		return kindNames[k]
	}
	return fmt.Sprintf("event(%d)", int(k))
}

// Event is a structured observation. Endpoint identifies the configured URI
// and mode; Conn is a relay-unique connection ID (0 when not applicable).
type Event struct {
	Time       time.Time
	Kind       EventKind
	Endpoint   Endpoint
	Conn       uint64
	Addr       net.Addr // local address for ListenerReady
	Remote     string   // peer address for accepted connections, if known
	Err        error
	Unexpected bool
}

func (e Event) String() string {
	s := e.Kind.String() + " " + e.Endpoint.String()
	if e.Conn != 0 {
		s += fmt.Sprintf(" conn=%d", e.Conn)
	}
	if e.Remote != "" {
		s += " remote=" + e.Remote
	}
	if e.Addr != nil {
		s += " addr=" + e.Addr.String()
	}
	if e.Err != nil {
		s += " err=" + e.Err.Error()
	}
	return s
}

// events delivers through a bounded channel and never blocks forwarding.
// Dropped events are counted separately from the channel.
type events struct {
	mu     sync.Mutex
	ch     chan Event
	closed bool
	lost   atomic.Uint64
}

func newEvents(n int) *events { return &events{ch: make(chan Event, n)} }

func (e *events) emit(ev Event) {
	ev.Time = time.Now()
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		e.lost.Add(1)
		return
	}
	select {
	case e.ch <- ev:
	default:
		e.lost.Add(1)
	}
}

func (e *events) close() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.closed {
		e.closed = true
		close(e.ch)
	}
}
