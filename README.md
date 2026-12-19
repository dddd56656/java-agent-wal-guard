# java-agent-wal-guard

Zero-runtime-dependency Java 17 utility providing:

1. **Write-amplification circuit breaker (`WriteAmplificationMonitor`)** — tracks cumulative `bytesWritten / max(1, logicalSizeBytes)`, rolling throughput (`bytes/sec`), and full-rewrite bursts over a sliding window, transitioning through `CLOSED` / `OPEN` / `HALF_OPEN` with cooldown recovery.
2. **Append-only CRC32-framed WAL checkpoint store (`WalStore`)** — binary-framed (`"WAL1"` magic + length + CRC32 + UTF-8 JSON line) durability with `FileChannel.force(true)`, idempotent `runIdempotent(stepKey, action)` replay, torn-tail truncation/inspection recovery, and atomic `snapshot.json` compaction.
3. **CLI (`Cli`)** — `analyze` (JSONL write-event stream with `--dry-run`), `wal-status` (`INSPECT` / `--repair` / `--strict`), and `demo` (bounded live on-disk comparison of naive full-state rewrites vs append-only WAL).

## Wire Format (`wal.log`)

Each frame is laid out big-endian:

```text
[MAGIC: 4B = 0x57414C31 ("WAL1")] [LENGTH: 4B] [CRC32: 4B] [UTF-8 JSON payload: LENGTH B]
```

Compaction atomically writes `snapshot.json` via sibling temp file + `fsync` + `Files.move(..., ATOMIC_MOVE, REPLACE_EXISTING)` (falling back to `REPLACE_EXISTING` only when `AtomicMoveNotSupportedException` is thrown), then replaces `wal.log` with a single `SNAPSHOT` marker frame.

## Build, Test & Run

Requires JDK 17+ and Maven 3.9+.

```bash
mvn -B test package
```

### Run CLI

```bash
# Live on-disk naive rewrite vs append-only WAL comparison (uses a temp dir)
java -jar target/java-agent-wal-guard-0.1.0.jar demo --steps 24 --payload-bytes 1024

# Analyze a JSONL stream of write events (exit 2 if tripped, exit 0 with --dry-run)
java -jar target/java-agent-wal-guard-0.1.0.jar analyze --input events.jsonl --max-wa 20.0 --dry-run

# Inspect a WAL directory without modifying files (use --repair to truncate torn tail, or --strict to fail fast)
java -jar target/java-agent-wal-guard-0.1.0.jar wal-status --dir /path/to/wal
```

Each line of `events.jsonl` for `analyze` must be a JSON object:

```json
{"timestampMs":1000,"bytesWritten":4096,"logicalSizeBytes":4096,"fullRewrite":false,"source":"task.log"}
```

## Honest Limitations

- Single-writer process model: `WalStore` synchronizes threads within one JVM instance, without cross-process OS file locking (`FileLock`).
- Mid-file corruption repair uses conservative tail truncation from the first invalid or CRC-mismatched frame onward (discarding subsequent frames).
- `observeFileSnapshot` infers write amplification from polled file-size deltas and `lastModifiedTime`; rapid in-place overwrites between polls or coarse filesystem timestamp granularity can undercount actual OS I/O.
- `JsonMini` intentionally supports flat JSON objects, nested string maps, and primitive scalars (not arrays or arbitrary nested schemas).
