package urifan_test

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Version2beta/urifan"
)

type counter struct {
	n atomic.Int64
}

// atLeast spins until the client has received want bytes, failing if a
// healthy destination was lost or progress stalls.
func (c *counter) atLeast(b *testing.B, r *urifan.Relay, want int64, slow bool) {
	allowed := int64(0)
	if slow {
		allowed = 1
	}
	deadline := time.Now().Add(testTimeout)
	for i := 0; c.n.Load() < want; i++ {
		if i%1024 == 0 {
			if r.Stats().DestinationsLost > allowed {
				b.Fatalf("healthy destination lost: %+v", r.Stats())
			}
			if time.Now().After(deadline) {
				b.Fatalf("client stalled at %d of %d bytes", c.n.Load(), want)
			}
			runtime.Gosched()
		}
	}
}

func countingClient(b *testing.B, addr net.Addr) *counter {
	c := &counter{}
	conn := dial(b, "tcp", addr)
	go func() {
		buf := make([]byte, 256<<10)
		for {
			n, err := conn.Read(buf)
			c.n.Add(int64(n))
			if err != nil {
				return
			}
		}
	}()
	return c
}

func benchRelay(b *testing.B, packet, dests int, slow bool) (*urifan.Relay, []*counter) {
	cfg := urifan.Config{
		Source:       urifan.Endpoint{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen},
		Destinations: []urifan.Endpoint{{URI: "tcp://127.0.0.1:0", Mode: urifan.Listen}},
		PacketSize:   packet,
		// 188-byte packets: 4 MiB / 188 B is ~22k packets, so the default
		// 256-packet allowance (not bytes) would dominate. Raise the packet
		// count so the byte allowance (default 4 MiB) is the operative limit.
		QueuePackets: 1 << 15,
	}
	if slow {
		dir := tempDir(b)
		fifo := filepath.Join(dir, "slow.fifo")
		mkfifo(b, fifo)
		reader, err := os.OpenFile(fifo, os.O_RDONLY|syscallNonblock, 0)
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { reader.Close() })
		cfg.Destinations = append(cfg.Destinations, urifan.Endpoint{URI: fifoURI(fifo)})
	}
	r, rec := start(b, cfg)
	if slow {
		rec.wait(b, "slow fifo active", kind(urifan.DestinationAdded))
	}
	var cs []*counter
	for i := 0; i < dests; i++ {
		before := rec.count(kind(urifan.DestinationAdded))
		cs = append(cs, countingClient(b, r.DestinationAddrs()[0]))
		rec.waitN(b, before+1, "client", kind(urifan.DestinationAdded))
	}
	return r, cs
}

// BenchmarkThroughput measures forwarding throughput (bytes/s per source
// byte) for packet sizes x destination counts, optionally with one slow
// destination (a FIFO whose reader never reads; it is evicted by its
// backlog limit). Each op is one 64 KiB source write; the benchmark waits
// until every healthy destination has received everything. Informational
// only: no performance target is defined.
func BenchmarkThroughput(b *testing.B) {
	const chunk = 64 << 10
	for _, packet := range []int{188, 1316, 8192} {
		for _, dests := range []int{1, 4, 16} {
			for _, slow := range []bool{false, true} {
				name := fmt.Sprintf("packet=%d/dests=%d", packet, dests)
				if slow {
					name += "/slow"
				}
				b.Run(name, func(b *testing.B) {
					r, cs := benchRelay(b, packet, dests, slow)
					src := dial(b, "tcp", r.SourceAddr())
					data := randomBytes(chunk)
					b.SetBytes(chunk)
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						write(b, src, data)
						// Pace to the slowest healthy destination every 4
						// chunks (256 KiB, well inside the 4 MiB allowance) so the benchmark measures sustained fan-out
						// rather than backlog eviction of healthy clients.
						if i%4 == 3 {
							want := int64(i+1) * chunk
							for _, c := range cs {
								c.atLeast(b, r, want-int64(packet), slow)
							}
						}
					}
					total := int64(b.N) * chunk
					waitSourceBytes(b, r, total)
					r.Stop()
					for _, c := range cs {
						eventually(b, "client received all", func() bool { return c.n.Load() >= total })
					}
					b.StopTimer()
					s := r.Stats()
					if s.DestinationsLost > 0 && !slow {
						b.Errorf("healthy destinations lost: %+v", s)
					}
					b.ReportMetric(float64(s.PeakRetainedBytes), "peak-retained-B")
				})
			}
		}
	}
}

// BenchmarkLatency measures the time from writing one full packet at the
// source to its arrival at every destination (one packet in flight).
func BenchmarkLatency(b *testing.B) {
	for _, packet := range []int{188, 1316} {
		for _, dests := range []int{1, 16} {
			b.Run(fmt.Sprintf("packet=%d/dests=%d", packet, dests), func(b *testing.B) {
				r, cs := benchRelay(b, packet, dests, false)
				src := dial(b, "tcp", r.SourceAddr())
				data := randomBytes(packet)
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					write(b, src, data)
					want := int64(i+1) * int64(packet)
					for _, c := range cs {
						c.atLeast(b, r, want, false)
					}
				}
				b.StopTimer()
				r.Stop()
			})
		}
	}
}
