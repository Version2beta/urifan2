package urifan

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"sync/atomic"

	"github.com/EnvelopeInc/urihandler"
)

// Relay is one fan-out run. Create it with New, then Start it. A Relay is
// single-use.
type Relay struct {
	cfg Config
	ev  *events

	retained           atomic.Int64
	peakRetained       atomic.Int64
	sourceBytes        atomic.Int64
	packets            atomic.Int64
	destinationsLost   atomic.Int64
	activeDestinations atomic.Int64
	pressureEvictions  atomic.Int64
	ids                atomic.Uint64
	reclaimed          chan struct{} // signalled when retained storage is released

	started atomic.Bool
	wg      sync.WaitGroup // destination writers

	failMu    sync.Mutex
	failures  []error
	failCount int

	stopOnce   sync.Once
	stopCh     chan struct{}
	abortOnce  sync.Once
	abortCh    chan struct{}
	done       chan struct{}
	srcCh      chan srcMsg
	srcDone    chan struct{}
	srcCtx     context.Context
	srcCancel  context.CancelFunc
	addCh      chan candidate
	admission  chan struct{} // closed when admission of new destinations ends
	acceptWG   sync.WaitGroup
	prepCancel context.CancelFunc
	prepCtx    context.Context

	addrMu    sync.Mutex
	srcAddr   net.Addr
	destAddrs []net.Addr

	// startup-acquired resources
	srcInput    *urihandler.Input
	srcListener *urihandler.Listener
	destLns     []destListener
	directOuts  []candidate
	fifoDests   []Endpoint
}

type destListener struct {
	ep Endpoint
	ln *urihandler.Listener
}

type candidate struct {
	ep     Endpoint
	out    *urihandler.Output
	remote string
}

type srcMsg struct {
	buf *urihandler.Buffer
	end bool
	err error
}

// Stats is a snapshot of relay counters.
type Stats struct {
	SourceBytes        int64 // payload bytes received from the source
	Packets            int64 // packets distributed to at least one destination
	ActiveDestinations int64
	DestinationsLost   int64 // unexpected destination removals
	PressureEvictions  int64
	RetainedBytes      int64 // packet storage currently retained
	PeakRetainedBytes  int64
	LostEvents         uint64
}

// New validates cfg and returns an unstarted Relay. It opens nothing.
func New(cfg Config) (*Relay, error) {
	c, err := cfg.normalize()
	if err != nil {
		return nil, err
	}
	r := &Relay{cfg: c, ev: newEvents(c.EventBuffer), stopCh: make(chan struct{}), abortCh: make(chan struct{}), done: make(chan struct{}),
		srcCh: make(chan srcMsg), reclaimed: make(chan struct{}, 1), srcDone: make(chan struct{}), addCh: make(chan candidate), admission: make(chan struct{}), destAddrs: make([]net.Addr, len(c.Destinations))}
	r.srcCtx, r.srcCancel = context.WithCancel(context.Background())
	r.prepCtx, r.prepCancel = context.WithCancel(context.Background())
	return r, nil
}

// Run starts a relay and waits for it. Cancelling ctx requests a graceful
// stop (bounded by ShutdownTimeout), not an abort.
func Run(ctx context.Context, cfg Config) error {
	r, err := New(cfg)
	if err != nil {
		return err
	}
	if err := r.Start(context.Background()); err != nil {
		return err
	}
	go func() {
		select {
		case <-ctx.Done():
			r.Stop()
		case <-r.Done():
		}
	}()
	return r.Wait(context.Background())
}

// Events returns the bounded event channel. It is closed after Done. Events
// are dropped (and counted by LostEvents) rather than blocking forwarding.
func (r *Relay) Events() <-chan Event { return r.ev.ch }

// LostEvents is the cumulative number of events that could not be delivered.
func (r *Relay) LostEvents() uint64 { return r.ev.lost.Load() }

// SourceAddr is the source's local network address (listener or UDP bind),
// or nil.
func (r *Relay) SourceAddr() net.Addr {
	r.addrMu.Lock()
	defer r.addrMu.Unlock()
	return r.srcAddr
}

// DestinationAddrs returns, per configured destination, the local address of
// a destination listener or UDP socket; other entries are nil.
func (r *Relay) DestinationAddrs() []net.Addr {
	r.addrMu.Lock()
	defer r.addrMu.Unlock()
	return append([]net.Addr(nil), r.destAddrs...)
}

// Stats returns current counters.
func (r *Relay) Stats() Stats {
	return Stats{SourceBytes: r.sourceBytes.Load(), Packets: r.packets.Load(), ActiveDestinations: r.activeDestinations.Load(),
		DestinationsLost: r.destinationsLost.Load(), PressureEvictions: r.pressureEvictions.Load(), RetainedBytes: r.retained.Load(),
		PeakRetainedBytes: r.peakRetained.Load(), LostEvents: r.ev.lost.Load()}
}

// Stop requests graceful completion: end admission, stop the source, flush a
// partial packet to its recipients and drain destinations within
// ShutdownTimeout. It does not wait; use Wait or Done.
func (r *Relay) Stop() { r.stopOnce.Do(func() { close(r.stopCh) }) }

// Cancel aborts: queued work is abandoned and owned I/O is interrupted.
// Storage still in use by I/O is never reclaimed early. It does not wait.
func (r *Relay) Cancel() { r.abortOnce.Do(func() { close(r.abortCh) }) }

// Done is closed when the relay has finished and released its resources.
func (r *Relay) Done() <-chan struct{} { return r.done }

// Wait waits for completion and returns the run's outcome: nil, or an error
// joining every failure (use errors.Is with ErrSourceFailed,
// ErrDestinationLost, ErrShutdownTimeout, context.Canceled, ...). The
// outcome is accurate even when individual events were dropped.
func (r *Relay) Wait(ctx context.Context) error {
	if !r.started.Load() {
		return ErrNotStarted
	}
	select {
	case <-r.done:
		return r.result()
	default:
	}
	select {
	case <-r.done:
		return r.result()
	case <-ctx.Done():
		return ctx.Err()
	}
}

const maxRecordedFailures = 32

func (r *Relay) noteFailure(err error) {
	r.failMu.Lock()
	defer r.failMu.Unlock()
	r.failCount++
	if len(r.failures) < maxRecordedFailures {
		r.failures = append(r.failures, err)
	}
}

func (r *Relay) result() error {
	r.failMu.Lock()
	defer r.failMu.Unlock()
	if len(r.failures) == 0 {
		return nil
	}
	errs := append([]error(nil), r.failures...)
	if r.failCount > len(r.failures) {
		errs = append(errs, fmt.Errorf("urifan: %d further failures not recorded", r.failCount-len(r.failures)))
	}
	return errors.Join(errs...)
}

func (r *Relay) bufferSize() int { return max(r.cfg.PacketSize, 65536) }

// streamSlots is the urihandler queue depth for stream destinations.
const streamSlots = 4

func (r *Relay) outputOptions(ep Endpoint) urihandler.Options {
	// urihandler's queue pipelines writes; its slots are part of the
	// destination's QueuePackets/QueueBytes allowance, never extra.
	// Stream destinations coalesce packets into batches of up to 64 KiB, so
	// a few slots suffice and bound the extra copy buffers per destination.
	slots := min(r.cfg.QueuePackets, 1024, (64<<20)/r.bufferSize())
	if scheme(ep.URI) != "udp" {
		slots = min(slots, streamSlots)
	}
	o := urihandler.Options{QueueCapacity: slots, MaxBufferSize: r.bufferSize(), CreateFIFO: ep.CreateFIFO, DialTimeout: r.cfg.ConnectTimeout}
	switch ep.FileMode {
	case Append:
		o.FileMode = urihandler.Append
	case Truncate:
		o.FileMode = urihandler.Truncate
	}
	return o
}

func (r *Relay) sourceOptions() urihandler.Options {
	return urihandler.Options{MaxBufferSize: 65536, CreateFIFO: r.cfg.Source.CreateFIFO, DialTimeout: r.cfg.ConnectTimeout}
}

// openAbortable runs an urihandler open whose context also governs the
// endpoint's lifetime. The context is cancelled only if abort fires before
// the open completes, so a successful endpoint is not tied to abort.
func openAbortable[T any](abort <-chan struct{}, open func(context.Context) (T, error)) (T, error) {
	ctx, cancel := context.WithCancel(context.Background())
	opened := make(chan struct{})
	go func() {
		select {
		case <-abort:
			cancel()
		case <-opened:
		}
	}()
	v, err := open(ctx)
	close(opened)
	if err != nil {
		cancel()
	}
	return v, err
}

func checkFIFO(ep Endpoint) error {
	path := uriPath(ep.URI)
	st, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) && ep.CreateFIFO {
		return nil
	}
	if err != nil {
		return err
	}
	if st.Mode()&os.ModeNamedPipe == 0 {
		return fmt.Errorf("%s is not a FIFO", path)
	}
	return nil
}

// Start opens destinations and listeners, then the source, and begins
// forwarding. On failure every acquired resource is closed and an error
// wrapping ErrStartup is returned; created files/FIFOs/sockets are left in
// place. Cancelling ctx at any time aborts the relay (like Cancel).
func (r *Relay) Start(ctx context.Context) error {
	if !r.started.CompareAndSwap(false, true) {
		return ErrAlreadyStarted
	}
	if err := r.startup(ctx); err != nil {
		r.cleanupStartup()
		r.srcCancel()
		r.prepCancel()
		r.ev.close()
		close(r.done)
		r.noteFailure(err)
		return err
	}
	go func() {
		select {
		case <-ctx.Done():
			r.Cancel()
		case <-r.done:
		}
	}()
	go r.forward()
	return nil
}

func (r *Relay) startup(ctx context.Context) error {
	fail := func(ep Endpoint, err error) error {
		return fmt.Errorf("%w: %s: %w", ErrStartup, ep, err)
	}
	abort := ctx.Done()
	for i, ep := range r.cfg.Destinations {
		if err := ctx.Err(); err != nil {
			return fail(ep, err)
		}
		if ep.Mode == Listen {
			ln, err := urihandler.Listen(context.Background(), ep.URI, r.outputOptions(Endpoint{}))
			if err != nil {
				return fail(ep, err)
			}
			r.destLns = append(r.destLns, destListener{ep: ep, ln: ln})
			r.addrMu.Lock()
			r.destAddrs[i] = ln.Addr()
			r.addrMu.Unlock()
			r.ev.emit(Event{Kind: ListenerReady, Endpoint: ep, Addr: ln.Addr()})
			continue
		}
		if scheme(ep.URI) == "fifo" {
			if err := checkFIFO(ep); err != nil {
				return fail(ep, err)
			}
			r.fifoDests = append(r.fifoDests, ep)
			continue
		}
		out, err := openAbortable(abort, func(c context.Context) (*urihandler.Output, error) {
			return urihandler.OpenOutput(c, ep.URI, r.outputOptions(ep))
		})
		if err != nil {
			return fail(ep, err)
		}
		r.directOuts = append(r.directOuts, candidate{ep: ep, out: out})
		if a := out.Addr(); a != nil {
			r.addrMu.Lock()
			r.destAddrs[i] = a
			r.addrMu.Unlock()
		}
	}
	src := r.cfg.Source
	if src.Mode == Listen {
		ln, err := urihandler.Listen(context.Background(), src.URI, r.sourceOptions())
		if err != nil {
			return fail(src, err)
		}
		r.srcListener = ln
		r.addrMu.Lock()
		r.srcAddr = ln.Addr()
		r.addrMu.Unlock()
		r.ev.emit(Event{Kind: ListenerReady, Endpoint: src, Addr: ln.Addr()})
		return nil
	}
	if scheme(src.URI) == "fifo" {
		if err := checkFIFO(src); err != nil {
			return fail(src, err)
		}
	}
	in, err := openAbortable(abort, func(c context.Context) (*urihandler.Input, error) {
		return urihandler.OpenInput(c, src.URI, r.sourceOptions())
	})
	if err != nil {
		return fail(src, err)
	}
	r.srcInput = in
	r.addrMu.Lock()
	r.srcAddr = in.Addr()
	r.addrMu.Unlock()
	return ctx.Err()
}

func (r *Relay) cleanupStartup() {
	if r.srcInput != nil {
		r.srcInput.Cancel()
		<-r.srcInput.Done()
	}
	if r.srcListener != nil {
		r.srcListener.Close()
		<-r.srcListener.Done()
	}
	for _, c := range r.directOuts {
		c.out.Cancel()
		<-c.out.Done()
	}
	for _, l := range r.destLns {
		l.ln.Close()
		<-l.ln.Done()
	}
}
