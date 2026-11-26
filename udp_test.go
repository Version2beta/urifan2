package urifan_test

import (
	"bytes"
	"errors"
	"net"
	"testing"

	"github.com/Version2beta/urifan"
)

// Acceptance: exact UDP boundaries including empty datagrams; datagrams are
// never split, merged or truncated; an oversized packet removes only the
// incompatible destination with an explicit error; stream destinations
// receive concatenated payloads.
func TestUDPBoundariesEmptyAndOversized(t *testing.T) {
	all := newUDPReceiver(t)
	small := newUDPReceiver(t)
	r, rec := start(t, urifan.Config{
		Source: urifan.Endpoint{URI: "udp://127.0.0.1:0"},
		Destinations: []urifan.Endpoint{
			{URI: udpURI(all.conn.LocalAddr())},
			{URI: udpURI(small.conn.LocalAddr()), MaxDatagram: 100},
			{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen},
		},
		PacketSize: 10, // stream setting; must not affect datagrams
	})
	stream := connectDest(t, r, rec, 2, "tcp")
	src, err := net.Dial("udp", r.SourceAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	want := [][]byte{{}, randomBytes(1), randomBytes(100), randomBytes(1500), {}, randomBytes(9000), randomBytes(7)}
	var total int64
	for i, d := range want {
		write(t, src, d)
		total += int64(len(d))
		// Wait for each datagram to arrive at the unconstrained receiver so
		// loopback buffering cannot reorder or drop the test's traffic.
		all.waitCount(t, i+1)
	}
	waitSourceBytes(t, r, total)
	got := all.datagrams()
	if len(got) != len(want) {
		t.Fatalf("got %d datagrams, want %d", len(got), len(want))
	}
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Errorf("datagram %d: got %d bytes, want %d", i, len(got[i]), len(want[i]))
		}
	}
	ev := rec.wait(t, "oversize removal", kindURI(urifan.DestinationRemoved, udpURI(small.conn.LocalAddr())))
	if !errors.Is(ev.Err, urifan.ErrPacketTooLarge) || !ev.Unexpected {
		t.Errorf("removal = %v, want unexpected ErrPacketTooLarge", ev)
	}
	r.Stop()
	err = waitDone(t, r)
	if !errors.Is(err, urifan.ErrPacketTooLarge) {
		t.Errorf("Wait = %v, want ErrPacketTooLarge reported", err)
	}
	if s := sizes(small.datagrams()); len(s) != 3 || s[0] != 0 || s[1] != 1 || s[2] != 100 {
		t.Errorf("small receiver sizes = %v, want [0 1 100] (nothing after removal)", s)
	}
	if got := stream.waitEOF(t); !bytes.Equal(got, bytes.Join(want, nil)) {
		t.Errorf("stream destination got %d bytes, want concatenation", len(got))
	}
}

// Acceptance: the largest datagram the platform delivers on loopback arrives
// intact (no truncation). The receive buffer (65536 bytes) exceeds the IPv4
// UDP payload maximum (65507), so urifan cannot truncate a valid datagram;
// urihandler reports ErrDatagramTruncated as a terminal error if it could.
func TestUDPLargeDatagramIntact(t *testing.T) {
	all := newUDPReceiver(t)
	r, _ := start(t, urifan.Config{
		Source:       urifan.Endpoint{URI: "udp://127.0.0.1:0"},
		Destinations: []urifan.Endpoint{{URI: udpURI(all.conn.LocalAddr())}},
	})
	// Probe the largest datagram this platform actually delivers on loopback
	// (macOS defaults net.inet.udp.maxdgram to 9216).
	size := largestLoopbackDatagram(t)
	t.Logf("largest loopback datagram: %d bytes", size)
	src, err := net.DialUDP("udp", nil, r.SourceAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	big := randomBytes(size)
	write(t, src, big)
	got := all.waitCount(t, 1)
	if !bytes.Equal(got[0], big) {
		t.Errorf("got %d bytes, want intact %d", len(got[0]), len(big))
	}
	r.Stop()
	if err := waitDone(t, r); err != nil {
		t.Errorf("Wait: %v", err)
	}
}

// Acceptance: incompatible settings fail validation before opening anything.
func TestValidationRejectsIncompatibleSettings(t *testing.T) {
	udp := urifan.Endpoint{URI: "udp://127.0.0.1:9"}
	base := func() urifan.Config {
		return urifan.Config{Source: urifan.Endpoint{URI: "file:///tmp/x"}, Destinations: []urifan.Endpoint{udp}}
	}
	cases := map[string]func(*urifan.Config){
		"stream packet larger than datagram ceiling": func(c *urifan.Config) { c.PacketSize = 2000; c.Destinations[0].MaxDatagram = 1000 },
		"no source":                    func(c *urifan.Config) { c.Source = urifan.Endpoint{} },
		"no destinations":              func(c *urifan.Config) { c.Destinations = nil },
		"udp listen":                   func(c *urifan.Config) { c.Destinations[0].Mode = urifan.Listen },
		"file listen":                  func(c *urifan.Config) { c.Source.Mode = urifan.Listen },
		"append on source":             func(c *urifan.Config) { c.Source.FileMode = urifan.Append },
		"create-fifo on file":          func(c *urifan.Config) { c.Source.CreateFIFO = true },
		"max-datagram on non-udp":      func(c *urifan.Config) { c.Destinations = []urifan.Endpoint{{URI: "file:///tmp/y", MaxDatagram: 10}} },
		"query string":                 func(c *urifan.Config) { c.Destinations[0].URI = "udp://127.0.0.1:9?x=1" },
		"unknown scheme":               func(c *urifan.Config) { c.Destinations[0].URI = "http://x" },
		"packet size too large":        func(c *urifan.Config) { c.PacketSize = urifan.MaxPacketSize + 1 },
		"negative queue":               func(c *urifan.Config) { c.QueuePackets = -1 },
		"too many direct destinations": func(c *urifan.Config) { c.MaxDestinations = 1; c.Destinations = append(c.Destinations, udp) },
		"too many listeners": func(c *urifan.Config) {
			c.MaxListeners = 1
			c.Destinations = []urifan.Endpoint{{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen}, {URI: "tcp://127.0.0.1:0", Mode: urifan.Listen}}
		},
		"too many fifo preparations": func(c *urifan.Config) {
			c.MaxPending = 1
			c.Destinations = []urifan.Endpoint{{URI: "fifo:///tmp/a"}, {URI: "fifo:///tmp/b"}}
		},
		"retained below packet": func(c *urifan.Config) { c.MaxRetainedBytes = 100 },
	}
	for name, mutate := range cases {
		c := base()
		mutate(&c)
		if _, err := urifan.New(c); !errors.Is(err, urifan.ErrConfig) {
			t.Errorf("%s: New = %v, want ErrConfig", name, err)
		}
	}
	if err := base().Validate(); err != nil {
		t.Errorf("base config invalid: %v", err)
	}
}

func largestLoopbackDatagram(t *testing.T) int {
	for _, n := range []int{65507, 32768, 16384, 9216, 8192} {
		recv := newUDPReceiver(t)
		c, err := net.Dial("udp", recv.conn.LocalAddr().String())
		if err != nil {
			t.Fatal(err)
		}
		_, werr := c.Write(make([]byte, n))
		c.Write([]byte("end")) // a small marker always arrives after it
		c.Close()
		if werr != nil {
			continue
		}
		ds := recv.waitCount(t, 1)
		if len(ds[0]) == n {
			return n
		}
	}
	t.Fatal("no large datagram size works on loopback")
	return 0
}
