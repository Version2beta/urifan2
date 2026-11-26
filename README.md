# urifan

**One source, multiple URI-addressed destinations. Bounded buffering. Independent
connection lifetimes.**

Urifan is a library and CLI that distribute one source's data to multiple
connected destinations. A slow or failed destination must not stall the source
or other destinations. Destinations receive future data, never replayed history.

Files, FIFOs, TCP, Unix stream sockets and UDP use the same forwarding model.
The intended implementation uses **urihandler** for endpoint I/O and buffer
leases; urifan supplies fan-out, packet assembly, membership and failure policy.

## Status and scope

**Implemented.** The library (`github.com/Version2beta/urifan`) and CLI
(`cmd/urifan`) cover the whole README scope: files, FIFOs, TCP, Unix stream
sockets and UDP; source and destination listeners; source continuation; bounded
per-destination and global buffering; structured events; graceful and aborting
shutdown. Every "proposed" policy below was adopted as written unless
[Resolved decisions](#resolved-decisions) says otherwise. The design record in
the sections that follow now describes implemented behavior.

- **Tested:** macOS (darwin/arm64) with Go 1.27.2, using real loopback/filesystem
  transports (`go test -race ./...`). See [PROGRESS.md](PROGRESS.md) for the
  mapping from each acceptance goal to its test, and [BENCHMARKS.md](BENCHMARKS.md).
- **Not verified:** Linux at runtime, and the declared minimum Go 1.24.7. Linux
  is a supported target in code (urihandler has Linux FIFO support), but it is
  not runtime-qualified.
- **License:** MIT, see [LICENSE](LICENSE).

The old TCP/Zig comparison remains in `../tcpfan-experiment` and on GitHub as
`Version2beta/tcpfan-experiment`. It is a separate experiment, not this project's
implementation or normative specification.

## Why another tee?

`tee` duplicates a stream, but a slow write normally holds up the whole operation.
`nc` connects standard I/O to a network endpoint; it does not inherently provide
independent one-to-many forwarding. Urifan combines URI-based endpoints with
bounded buffering and independent failure handling for each destination.

Urifan does not parse media, infer application messages, acknowledge remote
consumption or guarantee durable storage. TCP read boundaries are not messages.
UDP submission success does not prove a receiver exists.

## Library and CLI

The library is the primary forwarding engine. It must support:

- One logical source, opened directly or supplied by a listener.
- Multiple directly opened destinations and destination listeners.
- Destination connections joining and leaving while forwarding continues.
- Packet-size, partial-flush and destination-backlog configuration.
- Explicit shutdown, cancellation and completion observation.
- Structured events identifying connection changes and unexpected failures.

The CLI configures this engine; it must not implement a separate forwarding policy.
The CLI binary is named `urifan`; the module path is
`github.com/Version2beta/urifan`. See [Go API](#go-api) and
[CLI reference](#cli-reference). The README examples work unchanged. The
library never prints and never requires the CLI.

Examples:

```sh
# Accept a TCP source; forward to a file and every accepted destination client.
urifan \
  --listen-source tcp://127.0.0.1:9000 \
  --destination file:///tmp/capture.bin \
  --listen-destination tcp://127.0.0.1:9001 \
  --packet-size 1200

# Connect to the source and a remote destination.
urifan \
  --connect-source tcp://127.0.0.1:8000 \
  --connect-destination tcp://127.0.0.1:8001

# Preserve received UDP datagrams while sending to two destinations.
urifan \
  --source udp://127.0.0.1:5000 \
  --destination udp://127.0.0.1:5001 \
  --destination udp://127.0.0.1:5002
```

File examples assume new output paths. Output files default to exclusive creation;
append or truncate/overwrite requires an explicit option. Forwarding must not
silently replace existing files.

## Endpoint roles

A URI identifies an address; its role says how that address is used. Do not infer
TCP listening versus connecting from the URI alone or encode undocumented query
parameters into urihandler URIs.

| Transport | Source role | Destination role |
| --- | --- | --- |
| File | Open and read | Open and write |
| FIFO | Open for reading; wait for writer data | Open for writing; wait for a reader |
| TCP / Unix stream | Connect, or listen for one active source | Connect, or listen for destination clients |
| UDP | Bind and receive datagrams | Send datagrams to a configured address |

A destination listener is **not an active destination**. Each accepted connection
becomes an independent destination with its own lifetime and backlog.

FIFO opening that waits for a reader must not block unrelated destinations or
the forwarding loop. Endpoint preparation does not create a backlog for an
endpoint that is not ready.

### Startup and filesystem policy

**Adopted startup policy:** validate configuration before opening resources, then
prepare configured direct destinations and bind destination listeners before
starting the source. Fail startup if a configured direct destination cannot open,
and close resources already acquired rather than silently omit that destination.
Cleanup must not delete pre-existing paths or imply rollback of explicit file
creation/truncation effects. A listener is ready once bound; it does not wait for
clients. A FIFO destination awaiting a reader is the deliberate exception: leave
it inactive and prepare it independently without delaying startup or forwarding.
A fatal FIFO preparation error, rather than mere reader absence, is reported as
an unexpected endpoint failure.

**Adopted connection-establishment deadline:** 10 seconds, configurable, for
outgoing TCP/Unix connections. Waiting for listener clients or a FIFO reader is
normal inactivity, not a connection timeout. Configured listener bind failures
fail startup.

Creating missing FIFOs requires an explicit option; Unix listeners may create
their socket node at the requested path. Never replace an existing filesystem
object. Caller-owned paths must never be automatically unlinked. **Adopted:**
retain urihandler's current policy of leaving created FIFO/socket paths in place;
creation does not silently authorize deletion. Automatic removal of owned paths
would require an explicit documented option and ownership-safe cleanup.

UDP has no connection acceptance, peer EOF or reliable disconnect notification.
A listening UDP destination would require a registration/recipient-discovery
protocol; that is not part of this design. UDP source traffic retains datagram
boundaries and does not create TCP-like source sessions.

## Source lifetime and continuation

There is one logical source and, for connection-oriented listeners, one active
source connection at a time.

- A source listener waits when no source is connected.
- While connected, source data is accepted and forwarded normally.
- A disconnected source does not close destinations or finish the relay.
- The next accepted source connection continues the previous source's logical
  data stream. Connection boundaries are not inserted into the data.
- Partial stream packet assembly survives a source connection change; its flush
  timer continues running during the gap.
- Already-queued destination data can drain during a source gap.

There is no historical replay to a replacement source or destination. Continuation
means concatenation, not authentication that successive clients represent the same
producer. Deployments must control access to listener addresses as appropriate.

**Adopted source policies:**

- Reject additional source connections while one is active.
- Final EOF from a directly opened finite source drains destinations and completes
  the run. An unexpected direct-source read error terminates the run with an error,
  rather than silently reopening it; already-accepted work follows shutdown policy.
- A source listener remains available until explicitly stopped. An unexpected
  error on an accepted source connection closes/logs that connection and waits for
  the next one. Preserve bytes already received and partial packet assembly.
  Continuation cannot recover bytes lost before receipt.
- A source FIFO writer disconnecting is a session boundary, not final EOF: wait
  for another writer, preserve partial assembly and keep the flush timer running.
  A fatal FIFO endpoint error, unlike ordinary writer EOF, terminates the run.
- Failure of the source listener itself is fatal, rather than an infinite accept
  retry loop.

FIFO continuation needs explicit urifan session handling: ordinary urihandler
input completion at EOF does not itself provide this behavior.

## Destination membership and failure

Agreed rules:

- Do not send to a destination listener without an accepted connection.
- Do not buffer data for a future connection, including a FIFO reader that has
  not yet appeared or a destination still connecting.
- Start forwarding after a destination connection becomes active.
- Buffer temporary slowness only for an active destination, with finite limits.
- Close and remove destinations that fail, disappear or exceed their backlog
  allowance. Other destinations continue.
- An individual client failure does not close its destination listener.
- Log unexpected destination failure; requested closure is normal operation.

**Adopted packet-boundary rule:** membership is captured when a packet starts
assembly, or when a UDP datagram is admitted. A newly activated destination starts
with the next packet, not an existing partial packet or another connection's
queue. This makes “future data only” precise without pretending to know when bytes
physically reached a kernel buffer.

**Adopted:** when there are no active destinations, consume and discard source
data without retaining it for later clients. No automatic destination reconnection
or retry. A listener can still accept a new, distinct client after one fails.

## Packets and `packet-size`

A packet is a unit of forwarding and buffer ownership, **not necessarily an
application-level message**.

### UDP sources

One received datagram is one packet, preserving its actual length and contents,
including an empty datagram. `packet-size` must not silently truncate, split or
reassemble incoming datagrams. Receiver buffers must accommodate the supported
maximum or report truncation explicitly, never deliver a truncated packet as valid.

### Files, FIFOs and stream sockets

Assemble packets from successive bytes up to the configured `packet-size`.
Individual transport reads do not define packet boundaries. A short read alone
must not cause an arbitrary outgoing UDP packet boundary.

A configurable flush interval bounds the normal waiting time for a partial
packet, measured from its first byte. Flush a partial packet at final EOF or
graceful termination. A source connection gap is not final EOF, but does not
suspend the timer. Cancellation may abandon incomplete data.

**Adopted defaults:** `packet-size = 1200` bytes and partial flush interval
`10 ms`. These defaults are not performance goals.

`packet-size` counts payload bytes, excluding IP/UDP headers. It is not an MTU,
path-MTU discovery mechanism or a universal protection against IP fragmentation.

### Destination behavior

- UDP sends one forwarded packet as one datagram by default.
- Stream/file/FIFO destinations write payload bytes in order. Packet boundaries
  are not encoded into the stream, and an empty packet writes no bytes.
- UDP-to-stream forwarding therefore concatenates datagram payloads; a receiver
  cannot recover their boundaries without an explicitly selected framing format.
- Never silently split, truncate, merge or repacketize an incoming UDP datagram.

**Adopted configuration model:** the source `packet-size` controls stream
assembly; an optional destination-specific `packet-size` sets a UDP payload
ceiling. Without an override, preserve incoming UDP sizes up to urihandler's
supported 65,507-byte send limit. Thus the 1,200-byte stream default does
not automatically reject larger received datagrams. Known incompatible settings
should fail validation before opening endpoints.

A runtime oversized packet cannot silently become several datagrams. **Adopted
policy:** close/remove only the incompatible destination, emit an explicit error
event, and continue forwarding to healthy destinations. Do not report successful
forwarding to the removed destination. IP fragmentation or a lower network limit
can still cause send failure even below the configured ceiling.

## Buffering, ownership and backpressure

Every active destination has bounded backlog. Bound both packet count and payload
bytes; include a documented allowance for in-flight writes and endpoint queues.
The forwarding loop must not wait for a slow destination's queue to become free.
When its allowance is exceeded, close that destination rather than growing memory
or stalling other destinations.

**Adopted queue defaults:** 256 packets and 4 MiB per active destination,
whichever limit is reached first. Packet assembly, urihandler queues and in-flight
I/O must be accounted for separately; these are not a claim of a 4 MiB total
process bound.

**Adopted destination limit:** 256 active destinations; reject additional accepted
clients without disturbing existing destinations. Configured direct destinations
count toward the same limit; reject an impossible static configuration before
opening endpoints. Listeners without clients are not active destinations, but
listener count, pending establishment and other preparation resources also need
finite bounds.

Retained packet storage also needs a configurable global limit. **Adopted pressure
policy:** evict destinations retaining the oldest outstanding data until admission
can proceed, rather than stop reading for a slow destination. How this is
resolved: packet storage is counted by allocation capacity (including the
packet being assembled), with a 64 MiB default (`MaxRetainedBytes`). The victim
is the destination holding the oldest outstanding packet; ties go to the lowest
connection ID. If the remaining excess is storage still pinned by destinations
that were already removed (their interrupted I/O has not returned yet),
admission waits up to 1 second for it to be reclaimed, so a healthy destination
is not evicted for it. If no destination can be evicted to make room, every live
destination is removed with `ErrStoragePressure`, so no destination silently
misses a packet. Cancellation never permits early reuse of storage. These
allocations sit outside the retained-storage limit and are bounded separately:
urihandler's 64 KiB input buffer, the stream copy buffers used for coalesced
writes (at most 4 × 64 KiB per stream destination) and kernel socket buffers.
No whole-process memory bound is claimed.

Packets may share immutable byte storage across destinations. Each destination
holds its own lease. Release storage only after every destination finishes using
it or abandons its lease, and never while an interrupted write may still use it.
A reference to a small slice must not hide a much larger retained allocation from
memory accounting. Consumer/application-owned pools remain usable.

No queue exists for disconnected future clients. No retry cache, durable spool
or replay history is implied. Under failure a destination may have received only
a prefix of a packet; removing it cannot retract already-written bytes.

## Shutdown and observability

**Adopted lifecycle:** graceful stop ends admission, stops accepting connections,
flushes an assembled partial packet to its existing recipients, drains accepted
output and closes owned resources. Cancellation aborts queued work and interrupts
owned I/O where supported. Neither mode may reclaim storage still in use.
Completion observation reports cleanup and errors; requesting stop is not the same
as waiting for completion. **Adopted graceful-shutdown deadline:** 5 seconds,
configurable. At expiry, cancel remaining work and report a shutdown timeout.
The deadline bounds graceful draining, not guaranteed termination of an OS-stuck
operation; callers can observe a timeout without unsafe buffer reclamation.

The library reports structured events rather than printing. The CLI writes
operational diagnostics to stderr, never into forwarded payloads. Unexpected
connection/read/write errors and slow-destination removal identify the affected
endpoint, connection and reason. Explicit shutdown is not an unexpected failure.
A socket close can be detected only through the underlying transport; an idle or
UDP receiver disappearing is not automatically observable.

**Adopted closure classification:** explicit shutdown/removal, normal finite-source
EOF, source-listener peer EOF and FIFO writer-session EOF are normal. A destination
peer going away during forwarding is unexpected, even if it closes cleanly;
source read errors, output errors, oversize removal and backlog eviction are also
unexpected. Idle destination closure may remain undetected until I/O; do not add
an undocumented heartbeat or infer receiver health from successful UDP sends.

**Adopted event policy:** delivery uses bounded storage and cannot block forwarding
on a stalled consumer. Individual events may be dropped under overload, but expose
an explicit cumulative lost-event count independently of the same full event queue.
The CLI reports overflow as a warning when logging can resume. Thus unexpected
failures are logged under normal operation, not guaranteed individually under
sustained diagnostic overload. Retain aggregate failure status separately so lost
events cannot hide an unsuccessful run.

**Adopted CLI outcome:** return nonzero for startup errors, fatal source errors,
shutdown timeout or any unexpected destination loss, even if healthy destinations
continue until normal completion. A source-listener connection error is reported
but does not itself terminate the listener or force a failed final result if the
run otherwise completes normally. Exact numeric exit codes remain part of the
CLI grammar. Normal client absence and requested shutdown are not failures.

Do not claim bytes were remotely consumed merely because a queue accepted them
or a local write succeeded.

## Acceptance goals

Before implementation, turn the agreed behavior into public-interface checks for:

- Identical ordered payloads at multiple active destinations.
- Destination listeners holding no history and new clients joining at the defined
  packet boundary, including connection during partial assembly.
- Source gaps/replacements continuing the logical stream while destinations stay
  open, including a partial packet spanning connections.
- Slow/failed destinations being isolated, bounded and cleaned up without blocking
  healthy destinations or recycling shared storage prematurely.
- Exact UDP boundaries, empty datagrams, oversized-packet errors and no successful
  partial delivery after truncation.
- Stream assembly independent of read fragmentation, configured packet sizes,
  timed partial flush, final EOF and cancellation.
- Actual file/FIFO, TCP, Unix and UDP operation, including FIFO source sessions,
  safe output creation, path preservation and cleanup of interruptible blocked I/O.
- Startup failure cleanup, inactive FIFO preparation, connection limits, global
  storage pressure and graceful-shutdown expiry under the agreed resource policy.
- Library/CLI parity, failure classification, bounded event overflow reporting and
  CLI failure status remaining accurate even when individual events are lost.

Benchmark throughput, latency and retained memory with varying packet sizes and
destination counts, including a slow destination. No numerical performance target
or comparison result is established by this draft. Kernel-stuck I/O, arbitrary
callback termination and remote delivery cannot be inferred from local tests.

## Go API

```go
import "github.com/Version2beta/urifan"

r, err := urifan.New(urifan.Config{
    Source: urifan.Endpoint{URI: "tcp://127.0.0.1:9000", Mode: urifan.Listen},
    Destinations: []urifan.Endpoint{
        {URI: "file:///tmp/capture.bin"},
        {URI: "tcp://127.0.0.1:9001", Mode: urifan.Listen},
        {URI: "udp://127.0.0.1:5001", MaxDatagram: 1400},
    },
    PacketSize: 1200,
})
if err != nil { /* errors.Is(err, urifan.ErrConfig) */ }
if err := r.Start(ctx); err != nil { /* errors.Is(err, urifan.ErrStartup) */ }
go func() { for ev := range r.Events() { log.Println(ev) } }()
// ... later
r.Stop()                         // graceful; r.Cancel() aborts
err = r.Wait(context.Background())
```

- `Endpoint{URI, Mode, FileMode, CreateFIFO, MaxDatagram}`. `Mode` is `Open`
  (the default: read/write a file or FIFO, connect TCP/Unix, bind a UDP source,
  send to a UDP destination) or `Listen` (TCP/Unix only). `FileMode` is
  `Exclusive` (the default), `Append` or `Truncate`, and applies to file
  destinations only. `CreateFIFO` permits creating a missing FIFO.
  `MaxDatagram` is a UDP destination's payload ceiling (default 65507).
- `Config` fields and defaults: `PacketSize` 1200, `FlushInterval` 10ms,
  `QueuePackets` 256, `QueueBytes` 4 MiB, `MaxDestinations` 256,
  `MaxRetainedBytes` 64 MiB, `MaxListeners` 64, `MaxPending` 64 (FIFO
  destinations awaiting a reader), `ConnectTimeout` 10s, `ShutdownTimeout` 5s,
  `EventBuffer` 1024. Zero selects the default; negative values are invalid.
  `Config.Validate()` checks a configuration without opening anything.
- `New(cfg)` validates only. `Start(ctx)` opens direct destinations, binds
  destination listeners, prepares FIFO destinations in the background, then
  opens or binds the source. If startup fails, everything acquired is closed.
  Cancelling `ctx` later aborts the relay.
- `Stop()` requests graceful completion and `Cancel()` aborts; neither waits.
  `Done()` closes after every owned resource is cleaned up. `Wait(ctx)` returns
  the outcome: nil, or a joined error that works with `errors.Is` for
  `ErrSourceFailed`, `ErrDestinationLost`, `ErrBacklogExceeded`,
  `ErrStoragePressure`, `ErrPacketTooLarge`, `ErrListenerFailed`,
  `ErrFIFOPreparation`, `ErrShutdownTimeout`, `ErrStartup` and
  `context.Canceled`. The outcome is recorded separately from events, so it
  stays accurate when events are lost.
- `Run(ctx, cfg)` combines New, Start and Wait; cancelling `ctx` requests a
  graceful stop.
- `Events()` is a bounded channel of `Event{Time, Kind, Endpoint, Conn, Addr,
  Remote, Err, Unexpected}`, closed after `Done`. When it is full, events are
  dropped and counted by `LostEvents()`. Event kinds: `ListenerReady`,
  `SourceOpened`, `SourceConnected`, `SourceDisconnected`, `SourceRejected`,
  `SourceEOF`, `SourceFailed`, `DestinationAdded`, `DestinationRemoved`,
  `DestinationRejected`, `DestinationFailed`, `ListenerFailed`, `PacketDropped`,
  `ShutdownTimedOut`.
- `SourceAddr()` and `DestinationAddrs()` report bound addresses (useful with
  port 0). `Stats()` reports source bytes, packets, active and lost
  destinations, pressure evictions, current and peak retained storage, and lost
  events.

## CLI reference

```text
urifan [options] SOURCE DESTINATION...

Source (exactly one):
  --source URI | --connect-source URI   open directly (file/FIFO read, tcp/unix connect, udp bind)
  --listen-source URI                   tcp/unix listener; one active source connection at a time
Destinations (one or more):
  --destination URI | --connect-destination URI
  --listen-destination URI              each accepted client is an independent destination
Endpoint modifiers (apply to the endpoint immediately before them):
  --append  --truncate  --create-fifo  --max-datagram N
Options:
  --packet-size N  --flush-interval D  --queue-packets N  --queue-bytes SIZE
  --max-destinations N  --max-retained SIZE  --max-listeners N  --max-pending N
  --connect-timeout D  --shutdown-timeout D  --event-buffer N  --quiet  --help  --version
```

Flags accept `--flag value` or `--flag=value`. SIZE is a byte count with an
optional binary K/M/G (or KiB/MiB/GiB) suffix. D uses Go duration syntax.
Diagnostics go to stderr, one line per event. Bound addresses are printed as
`urifan: listening <uri> on <addr>`. After lost events the CLI prints
`warning: N events lost`. The first SIGINT/SIGTERM requests a graceful stop;
a second one aborts.

| Exit | Meaning |
| --- | --- |
| 0 | Success (normal client absence and requested shutdown are not failures) |
| 1 | Runtime failure: any unexpected destination loss, a fatal source error, a destination listener failure or a FIFO preparation failure |
| 2 | Usage or configuration error (nothing was opened) |
| 3 | Startup failure (an endpoint could not be opened or bound) |
| 4 | Graceful shutdown timed out |
| 130 | Aborted by a second interrupt |

## Resolved decisions

The decisions below fill the gaps left by the design. Each one's
alternatives and rationale are in [PROGRESS.md](PROGRESS.md#decisions).

- **API and CLI:** as above. The URI never decides between dial and listen;
  separate flags or `Mode` do. Endpoint options are given as positional
  modifier flags, never as URI query parameters.
- **Backlog accounting:** `QueuePackets` and `QueueBytes` cover every packet
  urifan holds for a destination: queued, handed to urihandler, and being
  written. Bytes are counted by allocation capacity.
- **Coalesced stream writes:** a stream destination writes several queued
  packets with one write of up to 64 KiB. Payload order is unchanged and
  stream outputs have no packet boundaries. UDP destinations still send one
  datagram per packet.
- **Retained-storage pressure:** see
  [Buffering](#buffering-ownership-and-backpressure) (64 MiB default,
  oldest-first eviction, lowest connection ID wins ties, a bounded 1 s wait
  to reclaim storage still pinned by destinations already removed).
- **Limits:** 64 listeners and 64 concurrent FIFO destination preparations by
  default. Outgoing TCP/Unix connections happen synchronously during startup,
  so only one is pending at a time. Accepted clients are activated or rejected
  immediately, with no pending state.
- **Destination listener failure** is reported as unexpected and makes the run
  fail (exit 1), but forwarding continues to the remaining destinations. Only
  failure of the *source* listener is fatal.
- **Cancellation outcome:** `Cancel` (or a second CLI interrupt) makes `Wait`
  return `context.Canceled`, and the CLI exits 130.
- **Extra source connections** are accepted and then closed at once (reported
  as `SourceRejected`). The listener cannot refuse them at the kernel level.
- **Go baseline:** `go 1.24.7` is declared in go.mod but has not been verified
  on that toolchain. **Platforms:** macOS is tested; Linux is untested.
- **License/copyright:** MIT, Copyright (c) 2026 M. Robert Martin.

## Dependency, compatibility and ownership

urihandler comes from the local `../urihandler` checkout at revision
`941401e062cd93280e8de869651aa22078df3f27`, via
`replace github.com/EnvelopeInc/urihandler => ../urihandler` in go.mod. The
shared import path alone could fetch a different, older implementation. No
other dependency is used: only the standard library plus urihandler.
Source-session continuation, fan-out, membership, assembly and failure policy
are implemented in urifan. FIFO source sessions reopen the FIFO after each
writer EOF, and the stream outputs urihandler already provides are used as-is.

- **Owner:** the requesting project owner, not an implementation agent.
- **License:** MIT (see LICENSE).
- **Go:** declares 1.24.7; built and tested with Go 1.27.2 only.
- **Platforms:** macOS tested; Linux untested.
- **CLI binary:** `urifan`; module `github.com/Version2beta/urifan`.

## Development and delivery

Built by a single agent in one invocation: the library, CLI, all transports,
real transport tests and informational benchmarks. Commits are local only;
nothing was pushed or published.

```sh
go build ./... && go vet ./...
go test -race ./...
go test -bench . -run '^$' ./...
```

## Exclusions

Optional stream framing that would preserve UDP boundaries is not in scope.
Neither are media parsing, payload routing, automatic reconnect/replay, UDP
recipient registration, TLS/authentication, durable delivery or remote
publication. Tests cannot establish kernel-stuck I/O behavior, termination of
arbitrary callbacks or remote delivery.
