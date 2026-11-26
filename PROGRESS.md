# urifan implementation progress

Single-agent, unattended build of the README design. Each iteration reads
this file and the test results, then continues.

## Milestones

- [x] M1 Module, LICENSE, config/validation, events
- [x] M2 Engine: forwarder, packet assembly, destinations, sources, listeners
- [x] M3 CLI (`cmd/urifan`, `internal/cli`)
- [x] M4 Acceptance tests (library, real transports)
- [x] M5 CLI tests (built binary) and parser unit tests
- [x] M6 Benchmarks + BENCHMARKS.md
- [x] M7 README update (status, API, CLI grammar, exit codes, decisions)
- [x] M8 Completion criteria verified (see Final summary)

## Acceptance goals → tests

| README acceptance goal | Tests |
| --- | --- |
| Identical ordered payloads at multiple active destinations | `TestIdenticalOrderedPayloadsAtAllDestinations` (file + TCP + Unix, fragmented writes), `TestCLIAndLibraryParityFileFanout` |
| Destination listeners hold no history; new clients join at the defined packet boundary, including during partial assembly | `TestNewClientJoinsAtNextPacketBoundary` |
| Source gaps/replacements continue the logical stream with destinations open, including a partial packet spanning connections | `TestSourceReplacementContinuesStream/{tcp,unix}`, `TestFlushTimerContinuesDuringSourceGap`, `TestFIFOSourceSessionsContinue` |
| Slow/failed destinations isolated, bounded, cleaned up, without blocking healthy ones or recycling shared storage early | `TestSlowDestinationRemovedWithoutBlockingOthers`, `TestFailedDestinationIsolatedListenerContinues`, `TestStoragePressureEvictsOldestDestination`, `TestCancelInterruptsBlockedIO` (healthy payloads byte-identical; RetainedBytes returns to 0) |
| Exact UDP boundaries, empty datagrams, oversized-packet errors, no successful partial delivery after truncation | `TestUDPBoundariesEmptyAndOversized`, `TestUDPLargeDatagramIntact`, `TestValidationRejectsIncompatibleSettings` (see note 1) |
| Stream assembly independent of read fragmentation, configured packet sizes, timed partial flush, final EOF and cancellation | `TestStreamAssemblyIgnoresReadBoundaries`, `TestConfiguredPacketSizes`, `TestDirectFileSourceCompletesAtEOF`, `TestCancelAbandonsPartialPacket`, `TestFlushTimerContinuesDuringSourceGap` |
| Actual file/FIFO, TCP, Unix and UDP operation, including FIFO source sessions, safe output creation, path preservation and cleanup of interruptible blocked I/O | `TestFIFOSourceSessionsContinue`, `TestFileDestinationCreationModes`, `TestConnectDestinationsAndInactiveFIFO`, `TestDirectTCPSourceEOFAndFatalError/{eof,reset}`, `TestCancelInterruptsBlockedIO`, `TestGracefulShutdownExpiry`, `TestStartupFailureCleansUp` (paths preserved) |
| Startup failure cleanup, inactive FIFO preparation, connection limits, global storage pressure and graceful-shutdown expiry | `TestStartupFailureCleansUp`, `TestStartupFailsForUnopenableDestinations`, `TestConnectDestinationsAndInactiveFIFO`, `TestDestinationLimitRejectsExtraClients`, `TestValidationRejectsIncompatibleSettings` (listener/pending/destination limits), `TestStoragePressureEvictsOldestDestination`, `TestGracefulShutdownExpiry`, `TestCancelDuringGracefulDrain` |
| Library/CLI parity, failure classification, bounded event overflow reporting, CLI failure status accurate when events are lost | `TestCLIAndLibraryParityFileFanout`, `TestCLIListenersAndGracefulInterrupt`, `TestCLIUsageAndStartupExitCodes`, `TestCLIExitStatusAfterDestinationLoss`, `TestCLIShutdownTimeoutExitCode`, `TestCLISecondInterruptAborts`, `TestCLIQuietLogsOnlyProblems`, `TestEventOverflowKeepsFailureStatus`, `internal/cli` `TestParse*` |
| Benchmarks: throughput, latency, retained memory vs packet size and destination count, incl. a slow destination | `BenchmarkThroughput`, `BenchmarkLatency` → BENCHMARKS.md |

Notes:

1. UDP truncation cannot be produced through urifan. The source receive
   buffer is 65536 bytes, more than the maximum IPv4 UDP payload (65507), and
   urihandler treats `MSG_TRUNC` as a terminal `ErrDatagramTruncated` rather
   than delivering a partial packet. The test instead checks that the largest
   datagram the platform delivers on loopback arrives intact. macOS caps
   loopback UDP at `net.inet.udp.maxdgram` = 9216 bytes, and the test probes
   for that limit.
2. Failure of the *source listener* itself (fatal by policy) is implemented,
   but no test induces it: a bound loopback listener cannot be made to fail
   through public interfaces.
3. All tests ran on macOS only. Linux behavior, notably FIFO readiness with
   no writer, has not been exercised.

## Decisions

Each entry gives the choice, the alternatives and the reason. Every README
"proposed" policy was adopted as written. Only decisions that fill gaps or
refine the design are listed.

1. **Module path `github.com/Version2beta/urifan`.** Alternatives: an
   EnvelopeInc path like urihandler's, or a vanity domain. Why: the README
   names the owner's GitHub account (`Version2beta/tcpfan-experiment`).
2. **API shape: `New` (validate only) → `Start(ctx)` → `Stop`/`Cancel` →
   `Done`/`Wait`, plus `Run`.** Alternatives: one blocking `Run` only, or
   functional options. Why: the README requires separate stop, cancel and
   completion observation, and validation before any resource opens. Plain
   config structs are easy to share between the library and the CLI.
3. **`Endpoint.Mode` (`Open`/`Listen`) plus per-endpoint options in the
   struct.** Alternatives: URI query parameters, or scheme variants like
   `tcp+listen`. Why: the README forbids inferring roles from the URI and
   forbids undocumented query parameters.
4. **CLI grammar: role flags plus positional modifier flags
   (`--append --truncate --create-fifo --max-datagram N`) that apply to the
   preceding endpoint.** Alternatives: per-index flags
   (`--destination-2-append`), or a config file. Why: keeps the README examples
   working unchanged and reads naturally. A small custom parser was needed
   because stdlib `flag` loses ordering.
5. **Exit codes 0/1/2/3/4/130** (success, runtime failure, usage, startup,
   shutdown timeout, abort). Alternatives: a single nonzero code, or sysexits.
   Why: lets scripts tell configuration, startup, runtime and timeout failures
   apart, and 130 is the shell convention for interrupt.
6. **First interrupt stops gracefully and prints a notice; the second
   aborts.** Alternative: always abort. Why: the README's graceful-stop
   semantics. The notice also lets users and tests know the first signal was
   received, since Unix does not queue identical signals.
7. **Per-destination backlog counts everything held for that destination:
   urifan's queue, urihandler's queue and the write in progress.**
   Alternative: count only urifan's queue and treat urihandler slots as extra.
   Why: the README asks for a documented allowance that includes in-flight
   writes and endpoint queues. Folding them into one limit is the simplest
   honest bound.
8. **Storage counted by allocation capacity, including the packet being
   assembled.** Alternative: count payload length. Why: the README says a
   small slice must not hide a larger allocation.
9. **Global retained limit 64 MiB; evict the oldest outstanding packet's
   holder; ties go to the lowest connection ID.** Alternatives: evict the
   largest backlog, or stop reading. Why: oldest data indicates the slowest
   destination, and stopping reads is forbidden by the design.
10. **Pinned storage after eviction: wait up to 1 s for storage still held by
    already-removed destinations before evicting a live one.** Alternatives:
    evict live destinations immediately, or exceed the limit. Why: tests showed
    healthy destinations were evicted during the few milliseconds before an
    interrupted FIFO write returns. A bounded short wait keeps the limit
    strict without punishing healthy destinations. The only stall is on
    reclamation already in progress, never on a slow destination's progress.
11. **If eviction cannot make room, remove every live destination
    (`ErrStoragePressure`) and discard the packet.** Alternatives: drop the
    packet silently, or block. Why: stream destinations must never get a
    silent gap, and blocking is forbidden.
12. **Limits: 64 listeners, 64 pending FIFO preparations, validated before
    opening.** Alternatives: no limits, or limits enforced at runtime. Why:
    the README requires finite preparation bounds. Outgoing connects are
    synchronous during startup, and accepted clients are activated or rejected
    at once, so nothing else is ever pending.
13. **FIFO destinations are checked during startup (they must exist and be a
    FIFO unless `CreateFIFO`), then wait for a reader in the background.**
    Alternative: all checks in the background. Why: a misconfigured path then
    fails startup like any other direct destination. A missing reader is
    normal inactivity.
14. **Destination listener failure: unexpected, the run fails, forwarding
    continues.** Alternative: treat it as fatal like the source listener. Why:
    other destinations are unaffected, which matches the per-destination
    isolation goal.
15. **Extra source connections are accepted, then cancelled at once
    (`SourceRejected`).** Alternative: stop accepting while a source is active.
    Why: a non-accepting listener leaves clients hanging in the kernel
    backlog, while closing them gives a clear signal.
16. **Stream destinations coalesce queued packets into writes of up to 64 KiB
    (urihandler queue depth 4 for streams).** Alternative: one write per
    packet. Why: benchmarks showed a syscall per small packet made healthy
    clients lag and get evicted at the 256-packet default. Streams have no
    packet boundaries, so this is behavior-preserving. Packet references are
    held until the coalesced write is released, so accounting stays exact. The
    copy buffers are a separate bound of 4 × 64 KiB per stream destination.
17. **UDP source receive buffer 65536 bytes.** Alternative: make it
    configurable. Why: it is larger than every valid IPv4 UDP payload, so
    truncation cannot occur. urihandler reports truncation explicitly anyway.
18. **Stats and addresses exposed (`Stats`, `SourceAddr`,
    `DestinationAddrs`).** Alternative: events only. Why: events can be lost by
    design, and port-0 listeners need a reliable way to report their address.
19. **The outcome is held separately from events, keeping the first 32
    failures plus a count of the rest.** Alternative: derive it from events.
    Why: the README requires an accurate status even when events are lost.
20. **`Cancel` returns `context.Canceled` from `Wait`.** Alternative: nil.
    Why: queued data was abandoned, and callers should be able to tell.
21. **Go directive `1.24.7`; macOS-only claims.** Why: the owner proposed
    1.24.7, but only Go 1.27.2 on macOS has been exercised, and the README
    forbids unverified claims.
22. **Benchmarks raise `QueuePackets` and pace every 256 KiB.** Why: with
    188-byte packets the 256-packet default is reached after about 48 KiB of
    backlog, so an unpaced benchmark measures eviction, not forwarding.
    Documented in BENCHMARKS.md.

## Final summary

The completion criteria were checked on 2026-11-26 (Go 1.27.2, macOS arm64):

1. `go build ./...`, `go vet ./...`, `gofmt -l .`: clean (empty gofmt output).
2. `go test -race -count=3 ./...` passed three runs in a row. Earlier stress
   runs also passed: `-count=10`, and `-cpu 1,2,8 -count=5`.
3. `go test -bench . -run ^$ ./...` ran, and its results are in BENCHMARKS.md.
4. The README reflects implemented status, API, CLI grammar, exit codes and
   resolved decisions. LICENSE is present. All acceptance goals map to tests
   above.

Known limits: Linux is untested, the Go 1.24.7 minimum is unverified, and no
test induces a source-listener failure (note 2).
