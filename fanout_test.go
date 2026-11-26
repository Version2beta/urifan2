package urifan_test

import (
	"bytes"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Version2beta/urifan"
)

// Acceptance: identical ordered payloads at multiple active destinations,
// across file, TCP and Unix destinations, with stream read fragmentation.
func TestIdenticalOrderedPayloadsAtAllDestinations(t *testing.T) {
	dir := tempDir(t)
	out := filepath.Join(dir, "capture.bin")
	r, rec := start(t, urifan.Config{
		Source: urifan.Endpoint{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen},
		Destinations: []urifan.Endpoint{
			{URI: fileURI(out)},
			{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen},
			{URI: unixURI(filepath.Join(dir, "d.sock")), Mode: urifan.Listen},
		},
		PacketSize: 1316,
	})
	a := connectDest(t, r, rec, 1, "tcp")
	b := connectDest(t, r, rec, 1, "tcp")
	c := connectDest(t, r, rec, 2, "unix")
	payload := randomBytes(1 << 20)
	src := dial(t, "tcp", r.SourceAddr())
	// Fragmented writes of varying size; pace per 64 KiB so the test checks
	// ordering and identity rather than burst capacity (tested separately).
	next := 64 << 10
	for off, step := 0, 1; off < len(payload); step = step*7%4093 + 1 {
		end := min(off+step, len(payload))
		write(t, src, payload[off:end])
		off = end
		if off >= next || off == len(payload) {
			waitSourceBytes(t, r, int64(off))
			for _, s := range []*sink{a, b, c} {
				s.waitLen(t, off-1316)
			}
			eventually(t, "file catches up", func() bool { return fileSize(out) >= off-1316 })
			next += 64 << 10
		}
	}
	waitSourceBytes(t, r, int64(len(payload)))
	r.Stop()
	if err := waitDone(t, r); err != nil {
		t.Fatalf("Wait: %v", err)
	}
	for name, s := range map[string]*sink{"tcp-a": a, "tcp-b": b, "unix": c} {
		if got := s.waitEOF(t); !bytes.Equal(got, payload) {
			t.Errorf("%s: got %d bytes, want identical %d", name, len(got), len(payload))
		}
	}
	got, err := os.ReadFile(out)
	if err != nil || !bytes.Equal(got, payload) {
		t.Errorf("file: got %d bytes (%v), want identical %d", len(got), err, len(payload))
	}
	if s := r.Stats(); s.RetainedBytes != 0 {
		t.Errorf("retained bytes after completion = %d", s.RetainedBytes)
	}
}

// Acceptance: destination listeners hold no history; a client connecting
// during partial assembly starts with the next packet.
func TestNewClientJoinsAtNextPacketBoundary(t *testing.T) {
	r, rec := start(t, urifan.Config{
		Source:        urifan.Endpoint{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen},
		Destinations:  []urifan.Endpoint{{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen}},
		PacketSize:    100,
		FlushInterval: time.Hour,
	})
	src := dial(t, "tcp", r.SourceAddr())
	payload := randomBytes(500)

	// No destinations: 150 bytes are discarded, not retained for later clients.
	write(t, src, payload[:150])
	waitSourceBytes(t, r, 150)
	a := connectDest(t, r, rec, 0, "tcp")

	// Bytes 150..199 complete the packet that began before A connected.
	// A receives from byte 200 (the next packet boundary).
	write(t, src, payload[150:250])
	waitSourceBytes(t, r, 250)
	// B connects while packet [200,300) is partially assembled.
	b := connectDest(t, r, rec, 0, "tcp")
	write(t, src, payload[250:400])
	waitSourceBytes(t, r, 400)
	r.Stop()
	if err := waitDone(t, r); err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if got := a.waitEOF(t); !bytes.Equal(got, payload[200:400]) {
		t.Errorf("A got %d bytes, want payload[200:400]", len(got))
	}
	if got := b.waitEOF(t); !bytes.Equal(got, payload[300:400]) {
		t.Errorf("B got %d bytes, want payload[300:400]", len(got))
	}
}

// Acceptance: slow destinations are isolated and bounded; healthy
// destinations receive everything; storage is not recycled prematurely
// (healthy payload intact) and every lease is eventually released.
func TestSlowDestinationRemovedWithoutBlockingOthers(t *testing.T) {
	dir := tempDir(t)
	fifo := filepath.Join(dir, "slow.fifo")
	mkfifo(t, fifo)
	// A reader that never reads: the FIFO destination becomes slow.
	reader, err := os.OpenFile(fifo, os.O_RDONLY|syscallNonblock, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	r, rec := start(t, urifan.Config{
		Source:       urifan.Endpoint{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen},
		Destinations: []urifan.Endpoint{{URI: fifoURI(fifo)}, {URI: "tcp://127.0.0.1:0", Mode: urifan.Listen}},
		PacketSize:   1024,
		QueuePackets: 8,
	})
	rec.wait(t, "fifo destination active", kindURI(urifan.DestinationAdded, fifoURI(fifo)))
	healthy := connectDest(t, r, rec, 1, "tcp")
	payload := randomBytes(1 << 20)
	src := dial(t, "tcp", r.SourceAddr())
	pacedWrite(t, src, payload, 4096, func(n int) { healthy.waitLen(t, n) })
	ev := rec.wait(t, "slow removal", kindURI(urifan.DestinationRemoved, fifoURI(fifo)))
	if !ev.Unexpected || !errors.Is(ev.Err, urifan.ErrBacklogExceeded) {
		t.Errorf("slow removal event = %v, want unexpected backlog exceeded", ev)
	}
	waitSourceBytes(t, r, int64(len(payload)))
	healthy.waitLen(t, len(payload))
	r.Stop()
	err = waitDone(t, r)
	if !errors.Is(err, urifan.ErrDestinationLost) || !errors.Is(err, urifan.ErrBacklogExceeded) {
		t.Errorf("Wait = %v, want destination lost (backlog)", err)
	}
	if got := healthy.waitEOF(t); !bytes.Equal(got, payload) {
		t.Errorf("healthy destination got %d bytes, want identical %d", len(got), len(payload))
	}
	if s := r.Stats(); s.RetainedBytes != 0 || s.DestinationsLost != 1 {
		t.Errorf("stats after completion = %+v", s)
	}
	if _, err := os.Stat(fifo); err != nil {
		t.Errorf("caller-owned FIFO path was not preserved: %v", err)
	}
}

// Acceptance: a failed destination (peer gone) is removed and reported; the
// listener keeps accepting new distinct clients; others are unaffected.
func TestFailedDestinationIsolatedListenerContinues(t *testing.T) {
	r, rec := start(t, urifan.Config{
		Source:       urifan.Endpoint{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen},
		Destinations: []urifan.Endpoint{{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen}},
		PacketSize:   512,
	})
	gone := dial(t, "tcp", r.DestinationAddrs()[0])
	rec.wait(t, "first client", kind(urifan.DestinationAdded))
	keep := connectDest(t, r, rec, 0, "tcp")
	gone.(*net.TCPConn).SetLinger(0)
	gone.Close()
	src := dial(t, "tcp", r.SourceAddr())
	chunk := randomBytes(4096)
	var sent []byte
	for rec.count(func(e urifan.Event) bool { return e.Kind == urifan.DestinationRemoved && e.Unexpected }) == 0 {
		write(t, src, chunk)
		sent = append(sent, chunk...)
		waitSourceBytes(t, r, int64(len(sent)))
		if len(sent) > 64<<20 {
			t.Fatal("peer loss never detected")
		}
	}
	late := connectDest(t, r, rec, 0, "tcp")
	tail := randomBytes(3000)
	write(t, src, tail)
	sent = append(sent, tail...)
	waitSourceBytes(t, r, int64(len(sent)))
	r.Stop()
	err := waitDone(t, r)
	if !errors.Is(err, urifan.ErrDestinationLost) {
		t.Errorf("Wait = %v, want ErrDestinationLost", err)
	}
	if got := keep.waitEOF(t); !bytes.Equal(got, sent) {
		t.Errorf("surviving destination got %d bytes, want %d", len(got), len(sent))
	}
	if got := late.waitEOF(t); !bytes.Equal(got, tail) {
		t.Errorf("late client got %d bytes, want tail %d", len(got), len(tail))
	}
}

// Acceptance: global storage pressure evicts the destination retaining the
// oldest outstanding data instead of stalling the source.
func TestStoragePressureEvictsOldestDestination(t *testing.T) {
	dir := tempDir(t)
	fifo := filepath.Join(dir, "slow.fifo")
	mkfifo(t, fifo)
	reader, err := os.OpenFile(fifo, os.O_RDONLY|syscallNonblock, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	r, rec := start(t, urifan.Config{
		Source:           urifan.Endpoint{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen},
		Destinations:     []urifan.Endpoint{{URI: fifoURI(fifo)}, {URI: "tcp://127.0.0.1:0", Mode: urifan.Listen}},
		PacketSize:       1024,
		QueuePackets:     100000,
		QueueBytes:       1 << 30,
		MaxRetainedBytes: 64 << 10,
	})
	rec.wait(t, "fifo destination active", kindURI(urifan.DestinationAdded, fifoURI(fifo)))
	healthy := connectDest(t, r, rec, 1, "tcp")
	payload := randomBytes(1 << 20)
	src := dial(t, "tcp", r.SourceAddr())
	pacedWrite(t, src, payload, 4096, func(n int) { healthy.waitLen(t, n) })
	ev := rec.wait(t, "pressure eviction", kindURI(urifan.DestinationRemoved, fifoURI(fifo)))
	if !errors.Is(ev.Err, urifan.ErrStoragePressure) {
		t.Errorf("eviction event = %v, want storage pressure", ev)
	}
	waitSourceBytes(t, r, int64(len(payload)))
	healthy.waitLen(t, len(payload))
	r.Stop()
	if err := waitDone(t, r); !errors.Is(err, urifan.ErrStoragePressure) {
		t.Errorf("Wait = %v, want storage pressure loss", err)
	}
	if got := healthy.waitEOF(t); !bytes.Equal(got, payload) {
		t.Errorf("healthy got %d bytes, want %d", len(got), len(payload))
	}
	s := r.Stats()
	if s.PeakRetainedBytes > 64<<10 || s.RetainedBytes != 0 || s.PressureEvictions < 1 {
		t.Errorf("stats = %+v, want peak <= 64KiB, final 0, evictions >= 1", s)
	}
}

// Acceptance: the active destination limit rejects extra clients without
// disturbing existing ones.
func TestDestinationLimitRejectsExtraClients(t *testing.T) {
	r, rec := start(t, urifan.Config{
		Source:          urifan.Endpoint{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen},
		Destinations:    []urifan.Endpoint{{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen}},
		MaxDestinations: 2,
	})
	a := connectDest(t, r, rec, 0, "tcp")
	b := connectDest(t, r, rec, 0, "tcp")
	extra := newSink(dial(t, "tcp", r.DestinationAddrs()[0]))
	ev := rec.wait(t, "rejection", kind(urifan.DestinationRejected))
	if !errors.Is(ev.Err, urifan.ErrDestinationLimit) {
		t.Errorf("rejection = %v", ev)
	}
	if got := extra.waitEOF(t); len(got) != 0 {
		t.Errorf("rejected client received %d bytes", len(got))
	}
	src := dial(t, "tcp", r.SourceAddr())
	payload := randomBytes(10000)
	write(t, src, payload)
	waitSourceBytes(t, r, int64(len(payload)))
	r.Stop()
	if err := waitDone(t, r); err != nil {
		t.Errorf("rejection must not fail the run: %v", err)
	}
	for _, s := range []*sink{a, b} {
		if got := s.waitEOF(t); !bytes.Equal(got, payload) {
			t.Errorf("existing client got %d bytes", len(got))
		}
	}
}

// Acceptance: TCP/Unix connect destinations, and a FIFO destination that is
// inactive until a reader appears (receiving only later data) while other
// destinations forward normally.
func TestConnectDestinationsAndInactiveFIFO(t *testing.T) {
	dir := tempDir(t)
	tl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer tl.Close()
	ul, err := net.Listen("unix", filepath.Join(dir, "u.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer ul.Close()
	fifo := filepath.Join(dir, "late.fifo") // created by urifan on request
	accepted := make(chan *sink, 2)
	for _, l := range []net.Listener{tl, ul} {
		go func(l net.Listener) {
			c, err := l.Accept()
			if err == nil {
				accepted <- newSink(c)
			}
		}(l)
	}
	r, rec := start(t, urifan.Config{
		Source: urifan.Endpoint{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen},
		Destinations: []urifan.Endpoint{
			{URI: tcpURI(tl.Addr())},
			{URI: unixURI(filepath.Join(dir, "u.sock"))},
			{URI: fifoURI(fifo), CreateFIFO: true},
		},
		PacketSize: 100,
	})
	s1, s2 := <-accepted, <-accepted
	src := dial(t, "tcp", r.SourceAddr())
	early := randomBytes(1000)
	write(t, src, early)
	waitSourceBytes(t, r, 1000)
	s1.waitLen(t, 1000)
	s2.waitLen(t, 1000)
	if rec.count(kindURI(urifan.DestinationAdded, fifoURI(fifo))) != 0 {
		t.Fatal("FIFO without a reader must not be active")
	}
	eventually(t, "fifo created", func() bool { _, err := os.Stat(fifo); return err == nil })
	reader, err := os.OpenFile(fifo, os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	fs := newFileSink(reader)
	rec.wait(t, "fifo active", kindURI(urifan.DestinationAdded, fifoURI(fifo)))
	late := randomBytes(1000)
	write(t, src, late)
	waitSourceBytes(t, r, 2000)
	r.Stop()
	if err := waitDone(t, r); err != nil {
		t.Fatalf("Wait: %v", err)
	}
	all := append(append([]byte{}, early...), late...)
	for _, s := range []*sink{s1, s2} {
		if got := s.waitEOF(t); !bytes.Equal(got, all) {
			t.Errorf("connect destination got %d bytes, want %d", len(got), len(all))
		}
	}
	if got := fs.wait(t); !bytes.Equal(got, late) {
		t.Errorf("FIFO got %d bytes, want only the %d later bytes", len(got), len(late))
	}
	if _, err := os.Stat(fifo); err != nil {
		t.Errorf("created FIFO must remain: %v", err)
	}
}
