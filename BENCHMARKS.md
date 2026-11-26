# urifan benchmarks

Informational only. The README sets no performance target, and these numbers
are not a comparison with any other tool.

## How to reproduce

```sh
go test -bench . -run '^$' ./...
```

## Environment

- Apple M5 (10 cores), macOS (darwin/arm64), Go 1.27.2, loopback networking
- Recorded 2026-11-26 from commit "Coalesce stream destination writes; benchmarks"

## What is measured

- **BenchmarkThroughput**: a TCP source listener feeds N TCP clients accepted
  by one destination listener. Each op is one 64 KiB source write. Every
  4 ops, the benchmark waits for all healthy clients to catch up, then at the
  end waits until each client has received every byte. MB/s counts **source
  bytes**, so aggregate egress is MB/s × N. `/slow` adds a FIFO destination
  whose reader never reads. It fills its 4 MiB byte allowance and is then
  evicted, or holds that allowance until the run ends. `peak-retained-B` is
  the peak packet storage retained across all destinations (Stats.PeakRetainedBytes).
- **BenchmarkLatency**: one full packet is written at the source and the
  benchmark waits until it arrives at every client (one packet in flight).
  ns/op is the source-to-all-destinations latency over loopback.

The benchmark relays set `QueuePackets` to 32768, so the 4 MiB byte allowance
is the limit that applies. With 188-byte packets, the default 256-packet
allowance would otherwise be hit after about 48 KiB of backlog. Benchmarks
that never wait for clients to catch up would mostly measure backlog
eviction, not forwarding.

## Results

```
goos: darwin
goarch: arm64
pkg: github.com/Version2beta/urifan
cpu: Apple M5
BenchmarkThroughput/packet=188/dests=1-10         	    8308	    148349 ns/op	 441.77 MB/s	    242708 peak-retained-B
BenchmarkThroughput/packet=188/dests=1/slow-10    	    7318	    142751 ns/op	 459.09 MB/s	   4194468 peak-retained-B
BenchmarkThroughput/packet=188/dests=4-10         	    2200	    487961 ns/op	 134.31 MB/s	    166944 peak-retained-B
BenchmarkThroughput/packet=188/dests=4/slow-10    	    2137	    502789 ns/op	 130.35 MB/s	   4194468 peak-retained-B
BenchmarkThroughput/packet=188/dests=16-10        	     867	   1354349 ns/op	  48.39 MB/s	    262260 peak-retained-B
BenchmarkThroughput/packet=188/dests=16/slow-10   	     852	   1330666 ns/op	  49.25 MB/s	   4194468 peak-retained-B
BenchmarkThroughput/packet=1316/dests=1-10        	   30087	     39684 ns/op	1651.44 MB/s	    264516 peak-retained-B
BenchmarkThroughput/packet=1316/dests=1/slow-10   	   30451	     41898 ns/op	1564.17 MB/s	   4195408 peak-retained-B
BenchmarkThroughput/packet=1316/dests=4-10        	   12453	    101182 ns/op	 647.70 MB/s	    264516 peak-retained-B
BenchmarkThroughput/packet=1316/dests=4/slow-10   	   12253	     96680 ns/op	 677.87 MB/s	   4195408 peak-retained-B
BenchmarkThroughput/packet=1316/dests=16-10       	    4779	    254866 ns/op	 257.14 MB/s	    264516 peak-retained-B
BenchmarkThroughput/packet=1316/dests=16/slow-10  	    4370	    260338 ns/op	 251.73 MB/s	   4195408 peak-retained-B
BenchmarkThroughput/packet=8192/dests=1-10        	   40342	     30039 ns/op	2181.70 MB/s	    319488 peak-retained-B
BenchmarkThroughput/packet=8192/dests=1/slow-10   	   41558	     30884 ns/op	2122.00 MB/s	   4202496 peak-retained-B
BenchmarkThroughput/packet=8192/dests=4-10        	   24158	     48953 ns/op	1338.75 MB/s	    303104 peak-retained-B
BenchmarkThroughput/packet=8192/dests=4/slow-10   	   22041	     48858 ns/op	1341.35 MB/s	   4202496 peak-retained-B
BenchmarkThroughput/packet=8192/dests=16-10       	   10000	    122797 ns/op	 533.70 MB/s	    335872 peak-retained-B
BenchmarkThroughput/packet=8192/dests=16/slow-10  	    9874	    119604 ns/op	 547.94 MB/s	   4202496 peak-retained-B
BenchmarkLatency/packet=188/dests=1-10            	   42553	     29659 ns/op
BenchmarkLatency/packet=188/dests=16-10           	   10000	    113913 ns/op
BenchmarkLatency/packet=1316/dests=1-10           	   38804	     29597 ns/op
BenchmarkLatency/packet=1316/dests=16-10          	   10000	    111195 ns/op
PASS
ok  	github.com/Version2beta/urifan	32.598s
PASS
ok  	github.com/Version2beta/urifan/cmd/urifan	0.416s
PASS
ok  	github.com/Version2beta/urifan/internal/cli	0.173s
```

## Observations

- Cost per packet dominates for small packets. Stream destinations combine
  queued packets into writes of up to 64 KiB, but the forwarder still does
  per-packet work for each destination.
- A slow destination does not reduce healthy throughput: each `/slow` row is
  within noise of the matching healthy row. Its retained storage is bounded
  by the per-destination byte allowance (4 MiB by default).
- When no destination is slow, peak retained storage stays within a few
  hundred KiB.
- None of these numbers covers remote delivery, real networks, kernel-stuck
  I/O or Linux.
