package urifan

import (
	"context"
	"fmt"
	"net/url"
	"time"

	"github.com/EnvelopeInc/urihandler"
)

func uriPath(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return u.Path
}

// reclaimWait bounds how long admission waits for storage held by already
// removed destinations to be released before evicting a live destination.
const reclaimWait = time.Second

// forwarder state is owned by the forward goroutine only.
type forwarder struct {
	r       *Relay
	active  []*dest
	all     []*dest
	seq     uint64
	udp     bool
	cur     *packet // stream packet being assembled (nil when phantom/idle)
	curLen  int
	started bool // a stream packet (real or phantom) is in assembly
	members []*dest
	timer   *time.Timer
}

func (r *Relay) forward() {
	f := &forwarder{r: r, udp: scheme(r.cfg.Source.URI) == "udp", timer: time.NewTimer(time.Hour)}
	f.timer.Stop()
	for _, c := range r.directOuts {
		f.activate(c)
	}
	r.startAdmission()
	go r.runSource()

	srcCh, stopCh := r.srcCh, r.stopCh
	for srcCh != nil {
		select {
		case m, ok := <-srcCh:
			if !ok {
				srcCh = nil
				break
			}
			if m.buf != nil {
				r.sourceBytes.Add(int64(len(m.buf.Data)))
				if f.udp {
					f.datagram(m.buf.Data)
				} else {
					f.stream(m.buf.Data)
				}
				m.buf.Release()
			}
			if m.end {
				if m.err != nil {
					r.ev.emit(Event{Kind: SourceFailed, Endpoint: r.cfg.Source, Err: m.err, Unexpected: true})
					r.noteFailure(fmt.Errorf("%w: %s: %w", ErrSourceFailed, r.cfg.Source.URI, m.err))
				} else {
					r.ev.emit(Event{Kind: SourceEOF, Endpoint: r.cfg.Source})
				}
			}
		case c := <-r.addCh:
			f.activate(c)
		case <-f.timer.C:
			if f.started {
				f.emitCurrent()
			}
		case <-stopCh:
			stopCh = nil
			r.srcCancel()
		case <-r.abortCh:
			f.finish(false)
			return
		}
	}
	f.finish(true)
}

func (f *forwarder) live() []*dest {
	n := f.active[:0]
	for _, d := range f.active {
		if !d.isFailed() {
			n = append(n, d)
		}
	}
	for i := len(n); i < len(f.active); i++ {
		f.active[i] = nil
	}
	f.active = n
	return n
}

func (f *forwarder) activate(c candidate) {
	r := f.r
	if len(f.live()) >= r.cfg.MaxDestinations {
		c.out.Cancel()
		r.ev.emit(Event{Kind: DestinationRejected, Endpoint: c.ep, Remote: c.remote, Err: ErrDestinationLimit})
		return
	}
	d := r.newDest(c.ep, c.out, r.ids.Add(1), c.remote)
	f.active = append(f.active, d)
	f.all = append(f.all, d)
	r.activeDestinations.Add(1)
	r.wg.Add(1)
	go d.run()
	r.ev.emit(Event{Kind: DestinationAdded, Endpoint: c.ep, Conn: d.id, Remote: c.remote})
}

// reserve admits need bytes of retained storage, evicting the destination
// holding the oldest outstanding packet until it fits. If eviction cannot
// make room (remaining storage is pinned by in-flight I/O), every live
// destination is evicted: a destination never silently misses a packet.
func (f *forwarder) reserve(need int64) bool {
	r := f.r
	limit := r.cfg.MaxRetainedBytes
	var reclaimDeadline <-chan time.Time
	timedOut := false
	for r.retained.Load()+need > limit {
		// Storage pinned by destinations that were already removed is being
		// reclaimed as their interrupted I/O stops. If live destinations
		// alone fit, wait briefly for that reclamation instead of evicting a
		// healthy destination.
		var live int64
		for _, d := range f.live() {
			live += d.outstanding()
		}
		if live+need <= limit && !timedOut {
			if reclaimDeadline == nil {
				reclaimDeadline = time.After(reclaimWait)
			}
			select {
			case <-r.reclaimed:
				continue
			case <-reclaimDeadline:
				timedOut = true
			}
		}
		var victim *dest
		var oldest uint64
		for _, d := range f.live() {
			if s, ok := d.oldest(); ok && (victim == nil || s < oldest || (s == oldest && d.id < victim.id)) {
				victim, oldest = d, s
			}
		}
		if victim == nil {
			for _, d := range f.live() {
				r.pressureEvictions.Add(1)
				d.fail(ErrStoragePressure)
			}
			r.ev.emit(Event{Kind: PacketDropped, Endpoint: r.cfg.Source, Err: ErrStoragePressure, Unexpected: true})
			return false
		}
		r.pressureEvictions.Add(1)
		victim.fail(ErrStoragePressure)
	}
	v := r.retained.Add(need)
	for {
		p := r.peakRetained.Load()
		if v <= p || r.peakRetained.CompareAndSwap(p, v) {
			break
		}
	}
	return true
}

func (f *forwarder) newPacket(capacity int) (*packet, []*dest) {
	if len(f.live()) == 0 {
		return nil, nil
	}
	if !f.reserve(int64(capacity)) {
		return nil, nil
	}
	members := append([]*dest(nil), f.live()...)
	if len(members) == 0 {
		f.r.retained.Add(-int64(capacity))
		return nil, nil
	}
	f.seq++
	p := &packet{seq: f.seq, data: make([]byte, 0, capacity), r: f.r}
	p.refs.Store(1)
	return p, members
}

// distribute hands p to members still alive, then drops the forwarder's ref.
func (f *forwarder) distribute(p *packet, members []*dest) {
	f.r.packets.Add(1)
	for _, d := range members {
		if d.isFailed() {
			continue
		}
		if err := d.enqueue(p); err != nil {
			d.fail(err)
		}
	}
	p.unref()
}

// datagram admits one UDP datagram as one packet, preserving its length.
func (f *forwarder) datagram(b []byte) {
	p, members := f.newPacket(len(b))
	if p == nil {
		return
	}
	p.data = append(p.data, b...)
	f.distribute(p, members)
}

// stream assembles packets from successive bytes, independent of reads.
func (f *forwarder) stream(b []byte) {
	size := f.r.cfg.PacketSize
	for len(b) > 0 {
		if !f.started {
			f.started = true
			f.curLen = 0
			f.cur, f.members = f.newPacket(size)
			f.timer.Reset(f.r.cfg.FlushInterval)
		}
		n := min(size-f.curLen, len(b))
		if f.cur != nil {
			f.cur.data = append(f.cur.data, b[:n]...)
		}
		f.curLen += n
		b = b[n:]
		if f.curLen == size {
			f.emitCurrent()
		}
	}
}

func (f *forwarder) emitCurrent() {
	f.timer.Stop()
	if f.cur != nil {
		f.distribute(f.cur, f.members)
	}
	f.cur, f.members, f.started, f.curLen = nil, nil, false, 0
}

func (f *forwarder) discardCurrent() {
	f.timer.Stop()
	if f.cur != nil {
		f.cur.unref()
	}
	f.cur, f.members, f.started, f.curLen = nil, nil, false, 0
}

// finish ends admission, flushes or abandons the partial packet, drains or
// aborts destinations and waits for every owned resource.
func (f *forwarder) finish(graceful bool) {
	r := f.r
	r.srcCancel()
	r.endAdmission(func(c candidate) { c.out.Cancel() })
	// Keep consuming source messages until the source manager exits.
	for range r.srcCh {
		// Only reachable on abort: data arriving now is abandoned.
	}
	if graceful {
		f.emitCurrent()
	} else {
		f.discardCurrent()
	}
	if graceful {
		for _, d := range f.all {
			d.drain()
		}
		allDone := make(chan struct{})
		go func() { r.wg.Wait(); close(allDone) }()
		deadline := time.NewTimer(r.cfg.ShutdownTimeout)
		select {
		case <-allDone:
		case <-deadline.C:
			r.ev.emit(Event{Kind: ShutdownTimedOut, Endpoint: r.cfg.Source, Err: ErrShutdownTimeout, Unexpected: true})
			r.noteFailure(ErrShutdownTimeout)
			for _, d := range f.all {
				d.abort()
			}
		case <-r.abortCh:
			r.noteFailure(context.Canceled)
			for _, d := range f.all {
				d.abort()
			}
		}
		deadline.Stop()
	} else {
		r.noteFailure(context.Canceled)
		for _, d := range f.all {
			d.abort()
		}
	}
	r.wg.Wait()
	<-r.srcDone
	r.ev.close()
	close(r.done)
}

// startAdmission starts destination listener acceptors and FIFO preparation.
func (r *Relay) startAdmission() {
	for _, l := range r.destLns {
		r.acceptWG.Add(1)
		go r.acceptDestinations(l)
	}
	for _, ep := range r.fifoDests {
		r.acceptWG.Add(1)
		go r.prepareFIFO(ep)
	}
}

func (r *Relay) offer(c candidate) {
	select {
	case r.addCh <- c:
	case <-r.admission:
		c.out.Cancel()
	}
}

// endAdmission stops listeners and FIFO preparation and waits for them,
// handling candidates that race with the end of admission.
func (r *Relay) endAdmission(reject func(candidate)) {
	select {
	case <-r.admission:
		return
	default:
	}
	close(r.admission)
	r.prepCancel()
	for _, l := range r.destLns {
		l.ln.Close()
	}
	done := make(chan struct{})
	go func() { r.acceptWG.Wait(); close(done) }()
	for {
		select {
		case c := <-r.addCh:
			reject(c)
		case <-done:
			return
		}
	}
}

func (r *Relay) acceptDestinations(l destListener) {
	defer r.acceptWG.Done()
	defer func() { l.ln.Close(); <-l.ln.Done() }()
	for {
		out, err := l.ln.AcceptOutput(r.prepCtx)
		if err != nil {
			if r.prepCtx.Err() != nil {
				return
			}
			cause := l.ln.Wait(context.Background())
			if cause == nil {
				cause = err
			}
			r.ev.emit(Event{Kind: ListenerFailed, Endpoint: l.ep, Err: cause, Unexpected: true})
			r.noteFailure(fmt.Errorf("%w: %s: %w", ErrListenerFailed, l.ep, cause))
			return
		}
		r.offer(candidate{ep: l.ep, out: out})
	}
}

func (r *Relay) prepareFIFO(ep Endpoint) {
	defer r.acceptWG.Done()
	out, err := openAbortable(r.prepCtx.Done(), func(c context.Context) (*urihandler.Output, error) {
		return urihandler.OpenOutput(c, ep.URI, r.outputOptions(ep))
	})
	if err != nil {
		if r.prepCtx.Err() != nil {
			return
		}
		err = fmt.Errorf("%w: %s: %w", ErrFIFOPreparation, ep.URI, err)
		r.ev.emit(Event{Kind: DestinationFailed, Endpoint: ep, Err: err, Unexpected: true})
		r.noteFailure(err)
		return
	}
	r.offer(candidate{ep: ep, out: out})
}

// send forwards a source buffer to the forwarder; false means abort.
func (r *Relay) send(m srcMsg) bool {
	select {
	case r.srcCh <- m:
		return true
	case <-r.abortCh:
		if m.buf != nil {
			m.buf.Release()
		}
		return false
	}
}

// pump forwards an input's buffers until its Data channel closes.
func (r *Relay) pump(in *urihandler.Input) bool {
	ok := true
	for b := range in.Data() {
		if ok {
			ok = r.send(srcMsg{buf: b})
		} else {
			b.Release()
		}
	}
	return ok
}

func (r *Relay) stopping() bool { return r.srcCtx.Err() != nil }

// watch closes in normally when the source is stopped.
func (r *Relay) watch(in *urihandler.Input) func() {
	stop := make(chan struct{})
	go func() {
		select {
		case <-r.srcCtx.Done():
			select {
			case <-r.abortCh:
				in.Cancel()
			default:
				in.Close()
			}
		case <-stop:
		}
	}()
	return func() { close(stop) }
}

func (r *Relay) runSource() {
	defer close(r.srcDone)
	defer close(r.srcCh)
	src := r.cfg.Source
	switch {
	case src.Mode == Listen:
		r.runSourceListener()
	case scheme(src.URI) == "fifo":
		r.runFIFOSource()
	default:
		in := r.srcInput
		unwatch := r.watch(in)
		r.ev.emit(Event{Kind: SourceOpened, Endpoint: src})
		ok := r.pump(in)
		err := in.Wait(context.Background())
		unwatch()
		if !ok || r.stopping() {
			return
		}
		r.send(srcMsg{end: true, err: err})
	}
}

// runFIFOSource treats writer EOF as a session boundary and reopens.
func (r *Relay) runFIFOSource() {
	src := r.cfg.Source
	in := r.srcInput
	for {
		unwatch := r.watch(in)
		id := r.ids.Add(1)
		r.ev.emit(Event{Kind: SourceOpened, Endpoint: src, Conn: id})
		ok := r.pump(in)
		err := in.Wait(context.Background())
		unwatch()
		if !ok || r.stopping() {
			return
		}
		if err != nil {
			r.send(srcMsg{end: true, err: err})
			return
		}
		r.ev.emit(Event{Kind: SourceDisconnected, Endpoint: src, Conn: id})
		in, err = urihandler.OpenInput(r.srcCtx, src.URI, r.sourceOptions())
		if err != nil {
			if r.stopping() {
				return
			}
			r.send(srcMsg{end: true, err: err})
			return
		}
	}
}

// runSourceListener accepts one active source connection at a time; the next
// connection continues the same logical stream.
func (r *Relay) runSourceListener() {
	src := r.cfg.Source
	ln := r.srcListener
	defer func() { ln.Close(); <-ln.Done() }()
	go func() { <-r.srcCtx.Done(); ln.Close() }()
	sessions := make(chan *urihandler.Input)
	acceptDone := make(chan error, 1)
	go func() {
		for {
			in, err := ln.AcceptInput(r.srcCtx)
			if err != nil {
				if r.stopping() {
					acceptDone <- nil
				} else if cause := ln.Wait(context.Background()); cause != nil {
					acceptDone <- cause
				} else {
					acceptDone <- err
				}
				close(sessions)
				return
			}
			select {
			case sessions <- in:
			default:
				in.Cancel()
				r.ev.emit(Event{Kind: SourceRejected, Endpoint: src, Err: ErrSourceBusy})
			}
		}
	}()
	// sessions is unbuffered: a send succeeds only while this loop is idle,
	// so a connection arriving during an active session is rejected.
	for in := range sessions {
		id := r.ids.Add(1)
		r.ev.emit(Event{Kind: SourceConnected, Endpoint: src, Conn: id})
		unwatch := r.watch(in)
		ok := r.pump(in)
		err := in.Wait(context.Background())
		unwatch()
		if !ok {
			<-acceptDone
			return
		}
		if r.stopping() {
			err = nil
		}
		r.ev.emit(Event{Kind: SourceDisconnected, Endpoint: src, Conn: id, Err: err, Unexpected: err != nil})
	}
	if err := <-acceptDone; err != nil {
		r.send(srcMsg{end: true, err: fmt.Errorf("%w: %w", ErrListenerFailed, err)})
	}
}
