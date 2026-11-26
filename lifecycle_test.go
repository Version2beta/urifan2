package urifan_test

import (
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Version2beta/urifan"
)

// Acceptance: safe output creation. Exclusive creation never replaces an
// existing file; append and truncate require explicit options.
func TestFileDestinationCreationModes(t *testing.T) {
	dir := tempDir(t)
	in := filepath.Join(dir, "in")
	os.WriteFile(in, []byte("new"), 0600)
	existing := filepath.Join(dir, "existing")
	run := func(mode urifan.FileMode) error {
		r, err := urifan.New(urifan.Config{Source: urifan.Endpoint{URI: fileURI(in)}, Destinations: []urifan.Endpoint{{URI: fileURI(existing), FileMode: mode}}})
		if err != nil {
			return err
		}
		if err := r.Start(context.Background()); err != nil {
			return err
		}
		return waitDone(t, r)
	}
	os.WriteFile(existing, []byte("old"), 0600)
	if err := run(urifan.Exclusive); !errors.Is(err, urifan.ErrStartup) || !errors.Is(err, os.ErrExist) {
		t.Errorf("exclusive over existing = %v, want startup ErrExist", err)
	}
	if b, _ := os.ReadFile(existing); string(b) != "old" {
		t.Errorf("existing file changed: %q", b)
	}
	if err := run(urifan.Append); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(existing); string(b) != "oldnew" {
		t.Errorf("append = %q", b)
	}
	if err := run(urifan.Truncate); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(existing); string(b) != "new" {
		t.Errorf("truncate = %q", b)
	}
}

// Acceptance: startup failure closes resources already acquired (listeners
// are unbound), does not delete paths, and reports ErrStartup.
func TestStartupFailureCleansUp(t *testing.T) {
	dir := tempDir(t)
	created := filepath.Join(dir, "created")
	existing := filepath.Join(dir, "existing")
	os.WriteFile(existing, []byte("keep"), 0600)
	sock := filepath.Join(dir, "d.sock")
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().String()
	l.Close()
	r, err := urifan.New(urifan.Config{
		Source: urifan.Endpoint{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen},
		Destinations: []urifan.Endpoint{
			{URI: fileURI(created)},
			{URI: "tcp://" + port, Mode: urifan.Listen},
			{URI: unixURI(sock), Mode: urifan.Listen},
			{URI: fileURI(existing)}, // fails: exists
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	err = r.Start(context.Background())
	if !errors.Is(err, urifan.ErrStartup) {
		t.Fatalf("Start = %v, want ErrStartup", err)
	}
	select {
	case <-r.Done():
	default:
		t.Error("Done must be closed after failed Start")
	}
	if err := r.Wait(context.Background()); !errors.Is(err, urifan.ErrStartup) {
		t.Errorf("Wait = %v", err)
	}
	// The TCP listener was released: the port can be bound again.
	l2, err := net.Listen("tcp", port)
	if err != nil {
		t.Errorf("listener not released: %v", err)
	} else {
		l2.Close()
	}
	// Explicit creation effects are not rolled back; nothing is deleted.
	for _, p := range []string{created, existing, sock} {
		if _, err := os.Lstat(p); err != nil {
			t.Errorf("%s should remain: %v", p, err)
		}
	}
	if b, _ := os.ReadFile(existing); string(b) != "keep" {
		t.Errorf("existing file changed")
	}
}

// Acceptance: configured direct destinations that cannot open fail startup;
// outgoing connects are bounded by ConnectTimeout; a missing FIFO without
// create permission fails startup.
func TestStartupFailsForUnopenableDestinations(t *testing.T) {
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	refused := l.Addr().String()
	l.Close()
	dir := tempDir(t)
	cases := map[string]urifan.Endpoint{
		"refused tcp":  {URI: "tcp://" + refused},
		"missing unix": {URI: unixURI(filepath.Join(dir, "none.sock"))},
		"missing fifo": {URI: fifoURI(filepath.Join(dir, "none.fifo"))},
		"not a fifo":   {URI: fifoURI(dir)},
		"missing dir":  {URI: fileURI(filepath.Join(dir, "no", "file"))},
	}
	for name, ep := range cases {
		r, err := urifan.New(urifan.Config{Source: urifan.Endpoint{URI: "udp://127.0.0.1:0"}, Destinations: []urifan.Endpoint{ep}})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if err := r.Start(context.Background()); !errors.Is(err, urifan.ErrStartup) {
			t.Errorf("%s: Start = %v, want ErrStartup", name, err)
		}
	}
	// Connect deadline: a blackholed address must fail within the deadline.
	r, _ := urifan.New(urifan.Config{Source: urifan.Endpoint{URI: "udp://127.0.0.1:0"},
		Destinations: []urifan.Endpoint{{URI: "tcp://10.255.255.1:9"}}, ConnectTimeout: 100 * time.Millisecond})
	began := time.Now()
	if err := r.Start(context.Background()); !errors.Is(err, urifan.ErrStartup) {
		t.Errorf("blackhole Start = %v", err)
	}
	if d := time.Since(began); d > 5*time.Second {
		t.Errorf("connect deadline not honored: %v", d)
	}
}

func slowFIFO(t *testing.T) (path string, cleanup func()) {
	dir := tempDir(t)
	path = filepath.Join(dir, "slow.fifo")
	mkfifo(t, path)
	reader, err := os.OpenFile(path, os.O_RDONLY|syscallNonblock, 0)
	if err != nil {
		t.Fatal(err)
	}
	return path, func() { reader.Close() }
}

// Acceptance: graceful-shutdown expiry. A destination that cannot drain is
// cancelled at the deadline, the run reports ErrShutdownTimeout, blocked I/O
// is interrupted and all storage is released.
func TestGracefulShutdownExpiry(t *testing.T) {
	fifo, closeReader := slowFIFO(t)
	defer closeReader()
	r, rec := start(t, urifan.Config{
		Source:          urifan.Endpoint{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen},
		Destinations:    []urifan.Endpoint{{URI: fifoURI(fifo)}},
		PacketSize:      4096,
		QueuePackets:    4096,
		QueueBytes:      64 << 20,
		ShutdownTimeout: 200 * time.Millisecond,
	})
	rec.wait(t, "fifo active", kind(urifan.DestinationAdded))
	src := dial(t, "tcp", r.SourceAddr())
	write(t, src, randomBytes(2<<20))
	waitSourceBytes(t, r, 2<<20)
	began := time.Now()
	r.Stop()
	err := waitDone(t, r)
	if !errors.Is(err, urifan.ErrShutdownTimeout) {
		t.Fatalf("Wait = %v, want ErrShutdownTimeout", err)
	}
	if d := time.Since(began); d < 200*time.Millisecond || d > 5*time.Second {
		t.Errorf("shutdown took %v", d)
	}
	rec.wait(t, "timeout event", kind(urifan.ShutdownTimedOut))
	if s := r.Stats(); s.RetainedBytes != 0 {
		t.Errorf("retained after shutdown = %d", s.RetainedBytes)
	}
}

// Acceptance: Cancel interrupts blocked destination I/O promptly and never
// reclaims storage early (retained reaches zero only after I/O stops).
func TestCancelInterruptsBlockedIO(t *testing.T) {
	fifo, closeReader := slowFIFO(t)
	defer closeReader()
	r, rec := start(t, urifan.Config{
		Source:          urifan.Endpoint{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen},
		Destinations:    []urifan.Endpoint{{URI: fifoURI(fifo)}},
		PacketSize:      4096,
		QueuePackets:    4096,
		QueueBytes:      64 << 20,
		ShutdownTimeout: time.Hour,
	})
	rec.wait(t, "fifo active", kind(urifan.DestinationAdded))
	src := dial(t, "tcp", r.SourceAddr())
	write(t, src, randomBytes(1<<20))
	waitSourceBytes(t, r, 1<<20)
	if r.Stats().RetainedBytes == 0 {
		t.Fatal("expected retained backlog for the blocked destination")
	}
	r.Cancel()
	if err := waitDone(t, r); !errors.Is(err, context.Canceled) {
		t.Errorf("Wait = %v, want context.Canceled", err)
	}
	if s := r.Stats(); s.RetainedBytes != 0 {
		t.Errorf("retained after cancel = %d", s.RetainedBytes)
	}
}

// Acceptance: cancelling during a graceful drain aborts it.
func TestCancelDuringGracefulDrain(t *testing.T) {
	fifo, closeReader := slowFIFO(t)
	defer closeReader()
	r, rec := start(t, urifan.Config{
		Source:          urifan.Endpoint{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen},
		Destinations:    []urifan.Endpoint{{URI: fifoURI(fifo)}},
		PacketSize:      4096,
		QueuePackets:    4096,
		QueueBytes:      64 << 20,
		ShutdownTimeout: time.Hour,
	})
	rec.wait(t, "fifo active", kind(urifan.DestinationAdded))
	src := dial(t, "tcp", r.SourceAddr())
	write(t, src, randomBytes(1<<20))
	waitSourceBytes(t, r, 1<<20)
	r.Stop()
	rec.wait(t, "source closed", kind(urifan.SourceDisconnected))
	r.Cancel()
	if err := waitDone(t, r); !errors.Is(err, context.Canceled) {
		t.Errorf("Wait = %v, want context.Canceled", err)
	}
}

// Acceptance: event delivery is bounded and never blocks forwarding; lost
// events are counted, and the failure status stays accurate.
func TestEventOverflowKeepsFailureStatus(t *testing.T) {
	r, err := urifan.New(urifan.Config{
		Source:       urifan.Endpoint{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen},
		Destinations: []urifan.Endpoint{{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen}},
		EventBuffer:  1,
		PacketSize:   512,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Start(context.Background()); err != nil { // nobody reads Events
		t.Fatal(err)
	}
	defer r.Cancel()
	addr := r.DestinationAddrs()[0]
	var clients []net.Conn
	for i := 0; i < 20; i++ {
		c, err := net.Dial("tcp", addr.String())
		if err != nil {
			t.Fatal(err)
		}
		clients = append(clients, c)
	}
	eventually(t, "clients active", func() bool { return r.Stats().ActiveDestinations == 20 })
	for _, c := range clients[1:] {
		go func(c net.Conn) {
			b := make([]byte, 65536)
			for {
				if _, err := c.Read(b); err != nil {
					return
				}
			}
		}(c)
	}
	clients[0].(*net.TCPConn).SetLinger(0)
	clients[0].Close()
	src := dial(t, "tcp", r.SourceAddr())
	chunk := randomBytes(4096)
	sent := 0
	for r.Stats().DestinationsLost == 0 {
		write(t, src, chunk)
		sent += len(chunk)
		waitSourceBytes(t, r, int64(sent))
	}
	r.Stop()
	err = waitDone(t, r)
	if r.LostEvents() == 0 {
		t.Error("expected lost events with a full one-slot queue")
	}
	if !errors.Is(err, urifan.ErrDestinationLost) {
		t.Errorf("Wait = %v, want ErrDestinationLost despite lost events", err)
	}
	for _, c := range clients[1:] {
		c.Close()
	}
}

// Run convenience: ctx cancellation requests a graceful stop.
func TestRunStopsGracefullyOnContext(t *testing.T) {
	dir := tempDir(t)
	out := filepath.Join(dir, "out")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error)
	go func() {
		done <- urifan.Run(ctx, urifan.Config{Source: urifan.Endpoint{URI: "udp://127.0.0.1:0"}, Destinations: []urifan.Endpoint{{URI: fileURI(out)}}})
	}()
	eventually(t, "file created", func() bool { _, err := os.Stat(out); return err == nil })
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Run = %v", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("Run did not stop")
	}
}

// Library API misuse is reported.
func TestStartTwiceAndWaitBeforeStart(t *testing.T) {
	r, _ := urifan.New(urifan.Config{Source: urifan.Endpoint{URI: "udp://127.0.0.1:0"}, Destinations: []urifan.Endpoint{{URI: "udp://127.0.0.1:9"}}})
	if err := r.Wait(context.Background()); !errors.Is(err, urifan.ErrNotStarted) {
		t.Errorf("Wait before Start = %v", err)
	}
	if err := r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := r.Start(context.Background()); !errors.Is(err, urifan.ErrAlreadyStarted) {
		t.Errorf("second Start = %v", err)
	}
	r.Stop()
	if err := waitDone(t, r); err != nil {
		t.Errorf("Wait = %v", err)
	}
	_ = bytes.Equal
}
