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

This is a **README-first design draft, not implemented software**. Examples show
proposed CLI syntax, not commands available today. Agreed behavior is described
below; recommendations not yet explicitly approved remain marked **proposed**.
The owner's ownership/license and single-agent choices are recorded below;
Go 1.24.7 remains tentative. Approval of this document would not itself authorize
remote changes, publishing or deployment.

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
The CLI binary is named `urifan`. Exact Go signatures, module path and CLI flag
grammar remain to be finalized. The implementer should propose the public API and
CLI grammar together in this README before implementation, preserving example
compatibility where practical; private architecture does not need approval.
Library use must not require starting the CLI or accepting library-written logs.

Proposed examples:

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

**Proposed startup policy:** validate configuration before opening resources, then
prepare configured direct destinations and bind destination listeners before
starting the source. Fail startup if a configured direct destination cannot open,
and close resources already acquired rather than silently omit that destination.
Cleanup must not delete pre-existing paths or imply rollback of explicit file
creation/truncation effects. A listener is ready once bound; it does not wait for
clients. A FIFO destination awaiting a reader is the deliberate exception: leave
it inactive and prepare it independently without delaying startup or forwarding.
A fatal FIFO preparation error, rather than mere reader absence, is reported as
an unexpected endpoint failure.

**Proposed connection-establishment deadline:** 10 seconds, configurable, for
outgoing TCP/Unix connections. Waiting for listener clients or a FIFO reader is
normal inactivity, not a connection timeout. Configured listener bind failures
fail startup.

Creating missing FIFOs requires an explicit option; Unix listeners may create
their socket node at the requested path. Never replace an existing filesystem
object. Caller-owned paths must never be automatically unlinked. **Proposed:**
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

**Proposed source policies:**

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

**Proposed packet-boundary rule:** membership is captured when a packet starts
assembly, or when a UDP datagram is admitted. A newly activated destination starts
with the next packet, not an existing partial packet or another connection's
queue. This makes “future data only” precise without pretending to know when bytes
physically reached a kernel buffer.

**Proposed:** when there are no active destinations, consume and discard source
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

**Proposed defaults:** `packet-size = 1200` bytes and partial flush interval
`10 ms`. These values are proposals, not previously approved performance goals.

`packet-size` counts payload bytes, excluding IP/UDP headers. It is not an MTU,
path-MTU discovery mechanism or a universal protection against IP fragmentation.

### Destination behavior

- UDP sends one forwarded packet as one datagram by default.
- Stream/file/FIFO destinations write payload bytes in order. Packet boundaries
  are not encoded into the stream, and an empty packet writes no bytes.
- UDP-to-stream forwarding therefore concatenates datagram payloads; a receiver
  cannot recover their boundaries without an explicitly selected framing format.
- Never silently split, truncate, merge or repacketize an incoming UDP datagram.

**Proposed configuration model:** the source `packet-size` controls stream
assembly; an optional destination-specific `packet-size` sets a UDP payload
ceiling. Without an override, preserve incoming UDP sizes up to urihandler's
supported 65,507-byte send limit. Thus the proposed 1,200-byte stream default does
not automatically reject larger received datagrams. Known incompatible settings
should fail validation before opening endpoints.

A runtime oversized packet cannot silently become several datagrams. **Proposed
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

**Proposed queue defaults:** 256 packets and 4 MiB per active destination,
whichever limit is reached first. Packet assembly, urihandler queues and in-flight
I/O must be accounted for separately; these are not a claim of a 4 MiB total
process bound.

**Proposed destination limit:** 256 active destinations; reject additional accepted
clients without disturbing existing destinations. Configured direct destinations
count toward the same limit; reject an impossible static configuration before
opening endpoints. Listeners without clients are not active destinations, but
listener count, pending establishment and other preparation resources also need
finite bounds.

Retained packet storage also needs a configurable global limit. **Proposed pressure
policy:** evict destinations retaining the oldest outstanding data until admission
can proceed, rather than stop reading for a slow destination. Exact accounting,
the default global limit, pending-connection limits, tie-breaking and behavior
when in-flight I/O prevents immediate reclamation remain unresolved. Cancellation
never permits early reuse of storage. No whole-process memory bound is claimed
until these rules cover queues, assembly, leases and transport allocations.

Packets may share immutable byte storage across destinations. Each destination
holds its own lease. Release storage only after every destination finishes using
it or abandons its lease, and never while an interrupted write may still use it.
A reference to a small slice must not hide a much larger retained allocation from
memory accounting. Consumer/application-owned pools remain usable.

No queue exists for disconnected future clients. No retry cache, durable spool
or replay history is implied. Under failure a destination may have received only
a prefix of a packet; removing it cannot retract already-written bytes.

## Shutdown and observability

**Proposed lifecycle:** graceful stop ends admission, stops accepting connections,
flushes an assembled partial packet to its existing recipients, drains accepted
output and closes owned resources. Cancellation aborts queued work and interrupts
owned I/O where supported. Neither mode may reclaim storage still in use.
Completion observation reports cleanup and errors; requesting stop is not the same
as waiting for completion. **Proposed graceful-shutdown deadline:** 5 seconds,
configurable. At expiry, cancel remaining work and report a shutdown timeout.
The deadline bounds graceful draining, not guaranteed termination of an OS-stuck
operation; callers can observe a timeout without unsafe buffer reclamation.

The library reports structured events rather than printing. The CLI writes
operational diagnostics to stderr, never into forwarded payloads. Unexpected
connection/read/write errors and slow-destination removal identify the affected
endpoint, connection and reason. Explicit shutdown is not an unexpected failure.
A socket close can be detected only through the underlying transport; an idle or
UDP receiver disappearing is not automatically observable.

**Proposed closure classification:** explicit shutdown/removal, normal finite-source
EOF, source-listener peer EOF and FIFO writer-session EOF are normal. A destination
peer going away during forwarding is unexpected, even if it closes cleanly;
source read errors, output errors, oversize removal and backlog eviction are also
unexpected. Idle destination closure may remain undetected until I/O; do not add
an undocumented heartbeat or infer receiver health from successful UDP sends.

**Proposed event policy:** delivery uses bounded storage and cannot block forwarding
on a stalled consumer. Individual events may be dropped under overload, but expose
an explicit cumulative lost-event count independently of the same full event queue.
The CLI reports overflow as a warning when logging can resume. Thus unexpected
failures are logged under normal operation, not guaranteed individually under
sustained diagnostic overload. Retain aggregate failure status separately so lost
events cannot hide an unsuccessful run.

**Proposed CLI outcome:** return nonzero for startup errors, fatal source errors,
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

## Dependency, compatibility and ownership

The authoritative integration candidate is the local `../urihandler` checkout,
revision `941401e062cd93280e8de869651aa22078df3f27`. The revision exists locally;
its suitability for every urifan promise still needs source/API inspection and
integration checks. In particular, source-session continuation and fan-out policy
belong in urifan, not assumed urihandler behavior.

Pin dependency provenance explicitly, using a local module replacement for this
unpublished source during development. The shared urihandler import path alone
may fetch a different, older implementation. Do not obtain that implementation or
install/upgrade dependencies silently; new dependency acquisition requires owner
authorization. No transport capability is validated merely by this README.

- **Owner:** the requesting project owner, not an implementation agent.
- **License:** MIT, as selected by the owner. Include the license text when creating
  the implementation; the module path/copyright attribution still need specification.
- **Go baseline:** 1.24.7 proposed by the owner, pending confirmation and actual
  build/test evidence on that toolchain. A newer local Go does not prove the minimum.
- **Platforms:** not yet selected. Linux/macOS are candidates consistent with the
  local urihandler project; do not claim either is runtime-qualified without tests.
- **CLI binary:** `urifan`; module path remains to be selected.

## Development and delivery

The owner requests **single-agent work**. Do not launch implementation or review
agents, or a paid unattended controller. This is an execution constraint, not a
limitation on the runtime library's concurrency. No delegated review is implied
by the acceptance goals. Dependency installation, commits, remote changes and
publishing require applicable separate authorization.

**Proposed delivery boundary:** implement and evaluate the entire agreed README
scope in one invocation, including the library, CLI, all agreed transports, real
transport tests and informational benchmarks. Internal milestones are not partial
delivery gates. Benchmarks have no required performance threshold in this draft.
This documentation request does not itself authorize starting implementation.

## Remaining decisions and exclusions

The core purpose and owner-selected ownership/license/work mode are recorded here.
The operational recommendations now appear in their relevant sections instead of
an implementation questionnaire. Sections marked **proposed** still need explicit
confirmation; recording a recommendation is not approval on the owner's behalf.

The remaining genuinely unspecified details are:

- Global retained-memory limit/accounting and safe pressure behavior, plus limits
  for listeners, pending connections and endpoint preparation.
- Public Go API, module path, exact CLI grammar and per-endpoint overrides.
- Supported operating systems, confirmation of minimum Go 1.24.7 and copyright
  attribution for the MIT license.

Optional stream framing to preserve UDP boundaries is not yet agreed scope.
Media parsing, routing by payload, automatic reconnect/replay, UDP recipient
registration, TLS/authentication, durable delivery and remote publication are not
part of the current proposal.
