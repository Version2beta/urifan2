package urifan

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/EnvelopeInc/urihandler"
)

// packet is immutable shared storage. Each destination holds one reference;
// the forwarder holds one while distributing. Storage is returned to the
// retained-bytes budget only when every reference is released, which happens
// only after urihandler stops using the bytes (or the lease was never sent).
type packet struct {
	seq  uint64
	data []byte
	refs atomic.Int32
	r    *Relay
}

func (p *packet) cost() int64 { return int64(cap(p.data)) }

func (p *packet) unref() {
	if p.refs.Add(-1) == 0 {
		p.r.retained.Add(-p.cost())
		select {
		case p.r.reclaimed <- struct{}{}:
		default:
		}
	}
}

// dest is one active destination connection with its own lifetime and backlog.
type dest struct {
	r        *Relay
	id       uint64
	ep       Endpoint
	remote   string
	datagram bool
	out      *urihandler.Output
	ctx      context.Context
	cancel   context.CancelFunc

	mu       sync.Mutex
	pending  []*packet // accepted by urifan, not yet handed to urihandler
	inflight []*packet // handed to urihandler, awaiting release
	bytes    int64
	failed   bool
	draining bool
	wake     chan struct{}
	failCh   chan struct{}
	done     chan struct{} // writer goroutine and output cleanup finished
	failErr  error
}

func (r *Relay) newDest(ep Endpoint, out *urihandler.Output, id uint64, remote string) *dest {
	ctx, cancel := context.WithCancel(context.Background())
	return &dest{r: r, id: id, ep: ep, remote: remote, datagram: scheme(ep.URI) == "udp", out: out, ctx: ctx, cancel: cancel,
		wake: make(chan struct{}, 1), failCh: make(chan struct{}), done: make(chan struct{})}
}

// enqueue is called only by the forwarder. It never blocks. It returns an
// error (and does not take a reference) if the destination must be removed.
func (d *dest) enqueue(p *packet) error {
	if d.datagram && len(p.data) > d.ep.MaxDatagram {
		return fmt.Errorf("%w: %d > %d bytes", ErrPacketTooLarge, len(p.data), d.ep.MaxDatagram)
	}
	if !d.datagram && len(p.data) == 0 {
		return nil // an empty packet writes no stream bytes
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.failed || d.draining {
		return nil
	}
	n := len(d.pending) + len(d.inflight)
	if n+1 > d.r.cfg.QueuePackets || d.bytes+p.cost() > int64(d.r.cfg.QueueBytes) {
		return fmt.Errorf("%w: %d packets/%d bytes outstanding", ErrBacklogExceeded, n, d.bytes)
	}
	p.refs.Add(1)
	d.pending = append(d.pending, p)
	d.bytes += p.cost()
	select {
	case d.wake <- struct{}{}:
	default:
	}
	return nil
}

// oldest returns the sequence number of the oldest outstanding packet.
func (d *dest) oldest() (uint64, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.failed {
		return 0, false
	}
	if len(d.inflight) > 0 {
		return d.inflight[0].seq, true
	}
	if len(d.pending) > 0 {
		return d.pending[0].seq, true
	}
	return 0, false
}

func (d *dest) outstanding() int64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.failed {
		return 0
	}
	return d.bytes
}

func (d *dest) isFailed() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.failed
}

// fail removes the destination: it abandons urifan-held packets, cancels the
// output (urihandler releases in-flight storage only after I/O stops) and
// reports the loss. It is idempotent and returns true on the first call.
func (d *dest) fail(err error) bool {
	d.mu.Lock()
	if d.failed {
		d.mu.Unlock()
		return false
	}
	d.failed = true
	d.failErr = err
	abandoned := d.pending
	d.pending = nil
	for _, p := range abandoned {
		d.bytes -= p.cost()
	}
	close(d.failCh)
	d.mu.Unlock()
	for _, p := range abandoned {
		p.unref()
	}
	d.cancel()
	d.out.Cancel()
	d.r.destinationsLost.Add(1)
	d.r.activeDestinations.Add(-1)
	d.r.ev.emit(Event{Kind: DestinationRemoved, Endpoint: d.ep, Conn: d.id, Remote: d.remote, Err: err, Unexpected: true})
	d.r.noteFailure(fmt.Errorf("%w: %s conn=%d: %w", ErrDestinationLost, d.ep.URI, d.id, err))
	return true
}

// drain requests graceful completion after queued packets are written.
func (d *dest) drain() {
	d.mu.Lock()
	d.draining = true
	d.mu.Unlock()
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

func (d *dest) released(p *packet) {
	d.mu.Lock()
	for i, q := range d.inflight {
		if q == p {
			d.inflight = append(d.inflight[:i], d.inflight[i+1:]...)
			break
		}
	}
	d.bytes -= p.cost()
	d.mu.Unlock()
	p.unref()
}

// batchMax bounds one coalesced stream write.
const batchMax = 64 << 10

var batchPool = sync.Pool{New: func() any { b := make([]byte, batchMax); return &b }}

// next returns the next packets to hand to urihandler, or false when the
// destination failed or finished draining. Stream destinations take several
// queued packets (up to batchMax bytes) so they can be written with one
// write; packet boundaries are not encoded in streams.
func (d *dest) next() ([]*packet, bool) {
	for {
		d.mu.Lock()
		if d.failed {
			d.mu.Unlock()
			return nil, false
		}
		if len(d.pending) > 0 {
			n, size := 1, len(d.pending[0].data)
			if !d.datagram {
				for n < len(d.pending) && size+len(d.pending[n].data) <= batchMax {
					size += len(d.pending[n].data)
					n++
				}
			}
			batch := append([]*packet(nil), d.pending[:n]...)
			for i := 0; i < n; i++ {
				d.pending[i] = nil
			}
			d.pending = d.pending[n:]
			d.inflight = append(d.inflight, batch...)
			d.mu.Unlock()
			return batch, true
		}
		if d.draining {
			d.mu.Unlock()
			return nil, false
		}
		d.mu.Unlock()
		select {
		case <-d.wake:
		case <-d.failCh:
		case <-d.out.Done():
			// The output ended without our request: a write error or peer loss.
			err := d.out.Wait(context.Background())
			if err == nil {
				err = ErrPeerClosed
			}
			d.fail(err)
			return nil, false
		}
	}
}

// lease wraps a batch for urihandler. Packet references are held until the
// lease is released, so accounting covers coalesced data too; the copy
// buffer itself is a bounded transport allocation (see README).
func (d *dest) lease(batch []*packet) *urihandler.Buffer {
	if len(batch) == 1 {
		p := batch[0]
		return urihandler.NewBuffer(p.data, func() { d.released(p) })
	}
	bp := batchPool.Get().(*[]byte)
	buf := (*bp)[:0]
	for _, p := range batch {
		buf = append(buf, p.data...)
	}
	return urihandler.NewBuffer(buf, func() {
		for _, p := range batch {
			d.released(p)
		}
		batchPool.Put(bp)
	})
}

// run is the destination's writer goroutine.
func (d *dest) run() {
	defer close(d.done)
	defer d.r.wg.Done()
	for {
		batch, ok := d.next()
		if !ok {
			break
		}
		buf := d.lease(batch)
		if err := d.out.Send(d.ctx, buf); err != nil {
			buf.Release() // a rejected Send leaves custody with us
			if !d.isFailed() {
				select {
				case <-d.out.Done():
					if cause := d.out.Wait(context.Background()); cause != nil {
						err = cause
					}
				default:
				}
				d.fail(err)
			}
			break
		}
	}
	if !d.isFailed() {
		// Graceful drain: urihandler writes accepted work, then closes.
		d.out.Close()
		select {
		case <-d.out.Done():
		case <-d.failCh:
			<-d.out.Done()
		}
		if err := d.out.Wait(context.Background()); err != nil {
			d.fail(err)
		} else if d.finish() {
			d.r.activeDestinations.Add(-1)
			d.r.ev.emit(Event{Kind: DestinationRemoved, Endpoint: d.ep, Conn: d.id, Remote: d.remote})
		}
	}
	<-d.out.Done()
}

// finish marks a gracefully drained destination terminal.
func (d *dest) finish() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.failed {
		return false
	}
	d.failed = true
	return true
}

// abort cancels a draining destination after the shutdown deadline. Requested
// cancellation is reported by the caller as a shutdown timeout.
func (d *dest) abort() {
	d.mu.Lock()
	if d.failed {
		d.mu.Unlock()
		return
	}
	d.failed = true
	abandoned := d.pending
	d.pending = nil
	for _, p := range abandoned {
		d.bytes -= p.cost()
	}
	close(d.failCh)
	d.mu.Unlock()
	for _, p := range abandoned {
		p.unref()
	}
	d.cancel()
	d.out.Cancel()
	d.r.activeDestinations.Add(-1)
	d.r.ev.emit(Event{Kind: DestinationRemoved, Endpoint: d.ep, Conn: d.id, Remote: d.remote, Err: ErrShutdownTimeout})
}
