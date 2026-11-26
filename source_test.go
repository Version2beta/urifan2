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

// Acceptance: a source gap and replacement continue the logical stream while
// destinations stay open, including a partial packet spanning connections;
// an extra concurrent source connection is rejected.
func TestSourceReplacementContinuesStream(t *testing.T) {
	for _, network := range []string{"tcp", "unix"} {
		t.Run(network, func(t *testing.T) {
			uri := "tcp://127.0.0.1:0"
			if network == "unix" {
				uri = unixURI(filepath.Join(tempDir(t), "s.sock"))
			}
			r, rec := start(t, urifan.Config{
				Source:        urifan.Endpoint{URI: uri, Mode: urifan.Listen},
				Destinations:  []urifan.Endpoint{{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen}},
				PacketSize:    10,
				FlushInterval: time.Hour,
			})
			d := connectDest(t, r, rec, 0, "tcp")
			c1 := dial(t, network, r.SourceAddr())
			rec.wait(t, "source connected", kind(urifan.SourceConnected))
			write(t, c1, []byte("abcde"))
			waitSourceBytes(t, r, 5)
			c1.Close()
			ev := rec.wait(t, "source disconnected", kind(urifan.SourceDisconnected))
			if ev.Unexpected || ev.Err != nil {
				t.Errorf("peer EOF must be normal: %v", ev)
			}
			c2 := dial(t, network, r.SourceAddr())
			rec.waitN(t, 2, "second source connected", kind(urifan.SourceConnected))
			// A third concurrent connection is rejected and closed.
			c3 := newSink(dial(t, network, r.SourceAddr()))
			rej := rec.wait(t, "source rejected", kind(urifan.SourceRejected))
			if !errors.Is(rej.Err, urifan.ErrSourceBusy) {
				t.Errorf("rejection = %v", rej)
			}
			c3.waitEOF(t)
			write(t, c2, []byte("fghijKLM"))
			// The packet spanning both connections is complete at 10 bytes.
			d.waitLen(t, 10)
			if got := string(d.bytes()); got != "abcdefghij" {
				t.Errorf("destination got %q, want abcdefghij", got)
			}
			waitSourceBytes(t, r, 13)
			r.Stop()
			if err := waitDone(t, r); err != nil {
				t.Fatalf("Wait: %v", err)
			}
			if got := string(d.waitEOF(t)); got != "abcdefghijKLM" {
				t.Errorf("after stop destination got %q", got)
			}
		})
	}
}

// Acceptance: the partial flush timer keeps running during a source gap.
func TestFlushTimerContinuesDuringSourceGap(t *testing.T) {
	r, rec := start(t, urifan.Config{
		Source:        urifan.Endpoint{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen},
		Destinations:  []urifan.Endpoint{{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen}},
		PacketSize:    1000,
		FlushInterval: 20 * time.Millisecond,
	})
	d := connectDest(t, r, rec, 0, "tcp")
	c := dial(t, "tcp", r.SourceAddr())
	write(t, c, []byte("partial"))
	c.Close()
	rec.wait(t, "source gap", kind(urifan.SourceDisconnected))
	d.waitLen(t, 7) // delivered by the timer with no source connected
	if got := string(d.bytes()); got != "partial" {
		t.Errorf("got %q", got)
	}
}

// Acceptance: FIFO source sessions. Writer EOF is a session boundary, partial
// assembly survives it, and the caller-owned FIFO path is preserved.
func TestFIFOSourceSessionsContinue(t *testing.T) {
	dir := tempDir(t)
	fifo := filepath.Join(dir, "src.fifo")
	mkfifo(t, fifo)
	out := filepath.Join(dir, "out.bin")
	r, rec := start(t, urifan.Config{
		Source:        urifan.Endpoint{URI: fifoURI(fifo)},
		Destinations:  []urifan.Endpoint{{URI: fileURI(out)}},
		PacketSize:    1000,
		FlushInterval: time.Hour,
	})
	for i, chunk := range []string{"hello ", "fifo ", "world"} {
		w, err := os.OpenFile(fifo, os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		write(t, w, []byte(chunk))
		w.Close()
		rec.waitN(t, i+1, "session end", kind(urifan.SourceDisconnected))
	}
	waitSourceBytes(t, r, 16)
	if fileSize(out) != 0 {
		t.Errorf("partial packet must still be assembling")
	}
	r.Stop()
	if err := waitDone(t, r); err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if got, _ := os.ReadFile(out); string(got) != "hello fifo world" {
		t.Errorf("file = %q", got)
	}
	if st, err := os.Lstat(fifo); err != nil || st.Mode()&os.ModeNamedPipe == 0 {
		t.Errorf("FIFO path not preserved: %v", err)
	}
}

// Acceptance: final EOF from a direct finite source flushes the partial
// packet, drains destinations and completes the run successfully.
func TestDirectFileSourceCompletesAtEOF(t *testing.T) {
	dir := tempDir(t)
	in := filepath.Join(dir, "in.bin")
	payload := randomBytes(2500)
	if err := os.WriteFile(in, payload, 0600); err != nil {
		t.Fatal(err)
	}
	recv := newUDPReceiver(t)
	out := filepath.Join(dir, "out.bin")
	r, rec := start(t, urifan.Config{
		Source:        urifan.Endpoint{URI: fileURI(in)},
		Destinations:  []urifan.Endpoint{{URI: fileURI(out)}, {URI: udpURI(recv.conn.LocalAddr())}},
		PacketSize:    1000,
		FlushInterval: time.Hour,
	})
	if err := waitDone(t, r); err != nil {
		t.Fatalf("Wait: %v", err)
	}
	rec.wait(t, "eof", kind(urifan.SourceEOF))
	if got, _ := os.ReadFile(out); !bytes.Equal(got, payload) {
		t.Errorf("file got %d bytes", len(got))
	}
	ds := recv.waitCount(t, 3)
	if s := sizes(ds); len(s) != 3 || s[0] != 1000 || s[1] != 1000 || s[2] != 500 {
		t.Errorf("datagram sizes = %v, want [1000 1000 500]", s)
	}
	if !bytes.Equal(bytes.Join(ds, nil), payload) {
		t.Error("datagram payloads differ")
	}
}

// Acceptance: a connected TCP source ending normally completes the run; an
// unexpected read error (reset) terminates it with ErrSourceFailed.
func TestDirectTCPSourceEOFAndFatalError(t *testing.T) {
	for _, reset := range []bool{false, true} {
		name := "eof"
		if reset {
			name = "reset"
		}
		t.Run(name, func(t *testing.T) {
			l, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			payload := randomBytes(5000)
			served := make(chan struct{})
			resetNow := make(chan struct{})
			go func() {
				defer close(served)
				c, err := l.Accept()
				if err != nil {
					return
				}
				c.Write(payload)
				if reset {
					// Reset only after the relay has received the payload.
					<-resetNow
					c.(*net.TCPConn).SetLinger(0)
				}
				c.Close()
			}()
			dir := tempDir(t)
			out := filepath.Join(dir, "out.bin")
			r, rec := start(t, urifan.Config{
				Source:       urifan.Endpoint{URI: tcpURI(l.Addr())},
				Destinations: []urifan.Endpoint{{URI: fileURI(out)}},
			})
			waitSourceBytes(t, r, int64(len(payload)))
			close(resetNow)
			<-served
			err = waitDone(t, r)
			if reset {
				if !errors.Is(err, urifan.ErrSourceFailed) {
					t.Fatalf("Wait = %v, want ErrSourceFailed", err)
				}
				rec.wait(t, "source failed", kind(urifan.SourceFailed))
				return
			}
			if err != nil {
				t.Fatalf("Wait: %v", err)
			}
			if got, _ := os.ReadFile(out); !bytes.Equal(got, payload) {
				t.Errorf("file got %d bytes", len(got))
			}
		})
	}
}

// Acceptance: stream assembly is independent of read fragmentation; packets
// are exactly PacketSize, and a partial packet is flushed by the timer.
func TestStreamAssemblyIgnoresReadBoundaries(t *testing.T) {
	recv := newUDPReceiver(t)
	r, rec := start(t, urifan.Config{
		Source:        urifan.Endpoint{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen},
		Destinations:  []urifan.Endpoint{{URI: udpURI(recv.conn.LocalAddr())}},
		PacketSize:    1000,
		FlushInterval: 30 * time.Millisecond,
	})
	_ = rec
	c := dial(t, "tcp", r.SourceAddr())
	payload := randomBytes(3456)
	for off, step := 0, 1; off < len(payload); step = step*3%257 + 1 {
		end := min(off+step, len(payload))
		write(t, c, payload[off:end])
		off = end
	}
	ds := recv.waitCount(t, 4) // three full packets plus the timed 456-byte flush
	if s := sizes(ds); len(s) != 4 || s[0] != 1000 || s[1] != 1000 || s[2] != 1000 || s[3] != 456 {
		t.Fatalf("datagram sizes = %v, want [1000 1000 1000 456]", s)
	}
	if !bytes.Equal(bytes.Join(ds, nil), payload) {
		t.Error("payload differs")
	}
}

// Acceptance: different configured packet sizes produce matching packets.
func TestConfiguredPacketSizes(t *testing.T) {
	for _, size := range []int{1, 188, 1316, 8192} {
		dir := tempDir(t)
		in := filepath.Join(dir, "in")
		payload := randomBytes(3*size + size/2 + 1)
		os.WriteFile(in, payload, 0600)
		recv := newUDPReceiver(t)
		r, _ := start(t, urifan.Config{
			Source:        urifan.Endpoint{URI: fileURI(in)},
			Destinations:  []urifan.Endpoint{{URI: udpURI(recv.conn.LocalAddr())}},
			PacketSize:    size,
			FlushInterval: time.Hour,
		})
		if err := waitDone(t, r); err != nil {
			t.Fatalf("size %d: %v", size, err)
		}
		want := (len(payload) + size - 1) / size
		ds := recv.waitCount(t, want)
		for i, d := range ds[:want-1] {
			if len(d) != size {
				t.Fatalf("size %d: datagram %d has %d bytes", size, i, len(d))
			}
		}
		if !bytes.Equal(bytes.Join(ds, nil), payload) {
			t.Errorf("size %d: payload differs", size)
		}
	}
}

// Acceptance: cancellation abandons the incomplete packet (it is never
// delivered) and reports context.Canceled.
func TestCancelAbandonsPartialPacket(t *testing.T) {
	recv := newUDPReceiver(t)
	r, _ := start(t, urifan.Config{
		Source:        urifan.Endpoint{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen},
		Destinations:  []urifan.Endpoint{{URI: udpURI(recv.conn.LocalAddr())}},
		PacketSize:    1000,
		FlushInterval: time.Hour,
	})
	c := dial(t, "tcp", r.SourceAddr())
	write(t, c, randomBytes(2500))
	waitSourceBytes(t, r, 2500)
	recv.waitCount(t, 2)
	r.Cancel()
	err := waitDone(t, r)
	if !errors.Is(err, contextCanceled) {
		t.Errorf("Wait = %v, want context.Canceled", err)
	}
	// Send a marker through a fresh socket to the receiver: once it arrives,
	// any datagram from the relay would already have arrived (same loopback).
	m, _ := net.Dial("udp", recv.conn.LocalAddr().String())
	m.Write([]byte("marker"))
	m.Close()
	ds := recv.waitCount(t, 3)
	if s := sizes(ds); len(s) != 3 || s[0] != 1000 || s[1] != 1000 || string(ds[2]) != "marker" {
		t.Errorf("datagrams = %v, want two full packets then the marker (partial abandoned)", s)
	}
}
