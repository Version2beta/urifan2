package urifan_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/Version2beta/urifan"
)

const testTimeout = 10 * time.Second

// recorder collects relay events so tests can synchronize on them.
type recorder struct {
	mu     sync.Mutex
	cond   *sync.Cond
	events []urifan.Event
	closed bool
}

func record(r *urifan.Relay) *recorder {
	rec := &recorder{}
	rec.cond = sync.NewCond(&rec.mu)
	go func() {
		for ev := range r.Events() {
			rec.mu.Lock()
			rec.events = append(rec.events, ev)
			rec.cond.Broadcast()
			rec.mu.Unlock()
		}
		rec.mu.Lock()
		rec.closed = true
		rec.cond.Broadcast()
		rec.mu.Unlock()
	}()
	return rec
}

// waitN waits until n events satisfy match and returns them.
func (rec *recorder) waitN(t testing.TB, n int, what string, match func(urifan.Event) bool) []urifan.Event {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	timer := time.AfterFunc(testTimeout, func() { rec.mu.Lock(); rec.cond.Broadcast(); rec.mu.Unlock() })
	defer timer.Stop()
	rec.mu.Lock()
	defer rec.mu.Unlock()
	for {
		var found []urifan.Event
		for _, ev := range rec.events {
			if match(ev) {
				found = append(found, ev)
			}
		}
		if len(found) >= n {
			return found
		}
		if rec.closed || time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d %s events; have %v", n, what, rec.events)
		}
		rec.cond.Wait()
	}
}

func (rec *recorder) wait(t testing.TB, what string, match func(urifan.Event) bool) urifan.Event {
	t.Helper()
	return rec.waitN(t, 1, what, match)[0]
}

func (rec *recorder) count(match func(urifan.Event) bool) int {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	n := 0
	for _, ev := range rec.events {
		if match(ev) {
			n++
		}
	}
	return n
}

func kind(k urifan.EventKind) func(urifan.Event) bool {
	return func(e urifan.Event) bool { return e.Kind == k }
}

func kindURI(k urifan.EventKind, uri string) func(urifan.Event) bool {
	return func(e urifan.Event) bool { return e.Kind == k && e.Endpoint.URI == uri }
}

// start creates and starts a relay with a generous event buffer.
func start(t testing.TB, cfg urifan.Config) (*urifan.Relay, *recorder) {
	t.Helper()
	if cfg.EventBuffer == 0 {
		cfg.EventBuffer = 1 << 16
	}
	r, err := urifan.New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	rec := record(r)
	if err := r.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		r.Cancel()
		select {
		case <-r.Done():
		case <-time.After(testTimeout):
			t.Errorf("relay did not finish")
		}
	})
	return r, rec
}

func waitDone(t testing.TB, r *urifan.Relay) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	err := r.Wait(ctx)
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("relay did not finish in time")
	}
	return err
}

// eventually polls cond (a state observation, not a sleep-based ordering).
func eventually(t testing.TB, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func waitSourceBytes(t testing.TB, r *urifan.Relay, n int64) {
	t.Helper()
	eventually(t, fmt.Sprintf("source bytes == %d", n), func() bool { return r.Stats().SourceBytes >= n })
}

func randomBytes(n int) []byte {
	b := make([]byte, n)
	rand.Read(b)
	return b
}

func tempDir(t testing.TB) string {
	t.Helper()
	// Unix socket paths are length-limited; keep them short.
	d, err := os.MkdirTemp("/tmp", "urifan")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(d) })
	return d
}

func fileURI(path string) string { return "file://" + path }
func fifoURI(path string) string { return "fifo://" + path }
func unixURI(path string) string { return "unix://" + path }
func tcpURI(a net.Addr) string   { return "tcp://" + a.String() }
func udpURI(a net.Addr) string   { return "udp://" + a.String() }

func mkfifo(t testing.TB, path string) {
	t.Helper()
	if err := syscall.Mkfifo(path, 0600); err != nil {
		t.Fatal(err)
	}
}

// sink reads a connection to EOF in the background.
type sink struct {
	mu   sync.Mutex
	buf  bytes.Buffer
	err  error
	done chan struct{}
	conn net.Conn
}

func newSink(c net.Conn) *sink {
	s := &sink{done: make(chan struct{}), conn: c}
	go func() {
		defer close(s.done)
		b := make([]byte, 64<<10)
		for {
			n, err := c.Read(b)
			s.mu.Lock()
			s.buf.Write(b[:n])
			if err != nil {
				if err != io.EOF {
					s.err = err
				}
				s.mu.Unlock()
				return
			}
			s.mu.Unlock()
		}
	}()
	return s
}

func (s *sink) bytes() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]byte(nil), s.buf.Bytes()...)
}

func (s *sink) len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Len()
}

func (s *sink) waitEOF(t testing.TB) []byte {
	t.Helper()
	select {
	case <-s.done:
	case <-time.After(testTimeout):
		t.Fatalf("sink did not reach EOF; have %d bytes", s.len())
	}
	return s.bytes()
}

func (s *sink) waitLen(t testing.TB, n int) {
	t.Helper()
	eventually(t, fmt.Sprintf("sink length %d", n), func() bool { return s.len() >= n })
}

func dial(t testing.TB, network string, a net.Addr) net.Conn {
	t.Helper()
	c, err := net.DialTimeout(network, a.String(), testTimeout)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

// connectDest dials a destination listener and waits until the relay has
// activated that connection.
func connectDest(t testing.TB, r *urifan.Relay, rec *recorder, index int, network string) *sink {
	t.Helper()
	ep := r.DestinationAddrs()[index]
	before := rec.count(kind(urifan.DestinationAdded))
	c := dial(t, network, ep)
	rec.waitN(t, before+1, "destination-added", kind(urifan.DestinationAdded))
	return newSink(c)
}

func write(t testing.TB, w io.Writer, b []byte) {
	t.Helper()
	if _, err := w.Write(b); err != nil {
		t.Fatal(err)
	}
}

// udpReceiver collects datagrams.
type udpReceiver struct {
	conn *net.UDPConn
	mu   sync.Mutex
	got  [][]byte
}

func newUDPReceiver(t testing.TB) *udpReceiver {
	t.Helper()
	c, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	c.SetReadBuffer(4 << 20)
	u := &udpReceiver{conn: c}
	t.Cleanup(func() { c.Close() })
	go func() {
		b := make([]byte, 65536)
		for {
			n, err := c.Read(b)
			if err != nil {
				return
			}
			u.mu.Lock()
			u.got = append(u.got, append([]byte{}, b[:n]...))
			u.mu.Unlock()
		}
	}()
	return u
}

func (u *udpReceiver) datagrams() [][]byte {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([][]byte(nil), u.got...)
}

func (u *udpReceiver) waitCount(t testing.TB, n int) [][]byte {
	t.Helper()
	eventually(t, fmt.Sprintf("%d datagrams", n), func() bool { return len(u.datagrams()) >= n })
	return u.datagrams()
}

func sizes(ds [][]byte) []int {
	s := make([]int, len(ds))
	for i, d := range ds {
		s[i] = len(d)
	}
	return s
}

func shortPath(t testing.TB, name string) string { return filepath.Join(tempDir(t), name) }

const syscallNonblock = syscall.O_NONBLOCK

// fileSink reads an *os.File (e.g. a FIFO) to EOF in the background.
type fileSink struct {
	done chan struct{}
	data []byte
}

func newFileSink(f *os.File) *fileSink {
	s := &fileSink{done: make(chan struct{})}
	go func() {
		defer close(s.done)
		defer f.Close()
		s.data, _ = io.ReadAll(f)
	}()
	return s
}

func (s *fileSink) wait(t testing.TB) []byte {
	t.Helper()
	select {
	case <-s.done:
		return s.data
	case <-time.After(testTimeout):
		t.Fatal("file sink did not reach EOF")
		return nil
	}
}

// pacedWrite writes payload in chunks, calling caughtUp(n) after each chunk so
// the test can wait for healthy consumers to observe n bytes. This keeps
// healthy backlogs small without timing assumptions.
func pacedWrite(t testing.TB, w io.Writer, payload []byte, chunk int, caughtUp func(n int)) {
	t.Helper()
	for off := 0; off < len(payload); off += chunk {
		end := min(off+chunk, len(payload))
		write(t, w, payload[off:end])
		caughtUp(end)
	}
}

func fileSize(path string) int {
	st, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return int(st.Size())
}

var contextCanceled = context.Canceled
