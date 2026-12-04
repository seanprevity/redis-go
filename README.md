# redis-go

A Redis-compatible in-memory key-value server written in Go. It uses Redis wire protocol (RESP), so `redis-cli` and `redis-benchmark` work against it unchanged.

## Features

- **RESP protocol**: a streaming parser that handles split and pipelined commands, binary-safe values, and malformed input without crashing
- **Commands**: `PING` `ECHO` `SET` `GET` `DEL` `EXISTS` `INCR` `DECR` `TTL` `PTTL` `LPUSH` `RPUSH` `LPOP` `RPOP` `LLEN` `LRANGE`
- **Key expiry**: `SET` with `EX` / `PX` / `EXAT` / `PXAT`; lazy expiry on access, and sampled background expiry
- **Strings and lists**: lists are a ring buffer with O(1) push/pop at both ends
- **Persistence**: append-only file (AOF) loaded on startup, with 3 fsync policies (`always` / `everysec` / `no`) and group commit, so concurrent writes share a single write and fsync
- **Crash recovery**: a half-written final command is detected and truncated, while corruption mid-file stops startup
- **Concurrent clients**: one goroutine per connection; reads run in parallel, writes are ordered so the AOF always matches memory

## Quick start

Requires Go 1.25+ and `redis-cli` (`brew install redis`).

```bash
go run .
```

In another terminal:

```bash
redis-cli set name example
redis-cli get name                 # "example"
redis-cli set session abc EX 60
redis-cli ttl session              # (integer) 60
redis-cli rpush queue a b c
redis-cli lrange queue 0 -1        # 1) "a" 2) "b" 3) "c"
```

Stop the server and start it again and the data will be restored from `appendonly.aof`.

### Flags

| Flag           | Default          | Description                                   |
| -------------- | ---------------- | --------------------------------------------- |
| `-appendfsync` | `everysec`       | AOF durability: `always`, `everysec`, or `no` |
| `-aof`         | `appendonly.aof` | Path to the append-only file                  |
| `-pprof`       | `false`          | Serve profiling data on `localhost:6060`      |

## Architecture

```mermaid
flowchart LR
    C[Client] -->|RESP over TCP| H[handleConnection<br/>one goroutine per client]
    H --> P[resp.ReadValue<br/>parser]
    P --> D[handleCommand<br/>dispatch table]
    D --> S[(store<br/>data + expires maps)]
    D -->|successful writes| A[aof<br/>append-only file]
    A -->|replay on startup| D
    X[expiry goroutine] -.samples & deletes.-> S
```

| Package | Responsibility                                                    |
| ------- | ----------------------------------------------------------------- |
| `resp`  | Parsing and writing the Redis wire protocol.                      |
| `store` | Where data like strings and lists, expiry, and all locking lives. |
| `aof`   | Appending, syncing, loading, and recovering the log file.         |
| `main`  | Networking, command handlers, and wiring the packages together.   |

Each package depends only on the ones below it, so the parser and store are tested in isolation with no network.

## Design decisions

**Ordering writes with a lock rather than a single-threaded executor.**
Real Redis runs every command on one thread. Here, each client has its own goroutine, so reads run in parallel across cores. The catch: two concurrent writes could hit the store in one order and the AOF in the other, and a restart would rebuild the wrong data. A write lock held across _both_ applying a command and logging it fixes that, while leaving reads unlocked. A single executor goroutine was the alternative; it would simplify transactions and replication but give up parallel reads.

**Atomic read-modify-write inside the store.**
`INCR` done as `Get` then `Set` loses updates when two clients increment at once: both read 5 and both write 6. Every operation that reads, decides, and writes (`IncrBy`, `Push`, `Pop`, `TTL`) runs under a single lock inside the store. A test runs 100 concurrent increments and checks for exactly 100.

**Lazy reads that upgrade their lock.**
`GET` reads under a shared lock. Only if the key has expired does it take the exclusive lock to delete it, and it checks again after switching locks, because another client may have rewritten the key in between.

**Sampled background expiry.**
Scanning every key holding the write lock would stall all clients on a large dataset. Like Redis, the expiry goroutine samples 20 keys that have a TTL, deletes the expired ones, and repeats only while more than 25% were expired. Keys with a TTL live in a separate map so samples are never wasted on keys that can't expire.

**Logging expiry as an absolute time.**
Logging `SET k v EX 10` as written would give the key a fresh 10 seconds on every restart. Every expiry option is converted to an absolute `PXAT <unix-ms>` before it is logged, so a key keeps its original deadline no matter when the server restarts.

**Handlers return what to log.**
Each command handler returns the exact entry to append, or nothing. That one value covers "did it succeed?", "did it change anything?" (`DEL` of a missing key logs nothing), and "rewrite it before logging" (the `PXAT` conversion).

**Recovering from a crash mid-write.**
A crash while appending leaves half a command at the end of the file. The parser distinguishes a clean end of input (`io.EOF`) from one in the middle of a value (`io.ErrUnexpectedEOF`). On startup, a truncated final command is dropped and the file is cut back to the last complete command, so new appends start cleanly. Damage anywhere else is an error and the file is left untouched.

**A ring buffer for lists (found by benchmarking).**
Lists started as a Go slice. Benchmarking showed `LPUSH` falling from ~3.9k to ~2.1k ops/s as the list grew, because each push to the front copied the whole list. Replacing it with a growable ring buffer made pushes and pops at both ends constant time: **LPUSH went from 2.6k to 140k ops/s (~53×)**. A model-based test checks the ring buffer against a plain slice over 10,000 random operations to catch wraparound bugs.

- _Reply batching_: replies are buffered per connection and sent only once the client has no more pipelined commands waiting, so a batch of 16 commands gets one write instead of 16.
- _Group commit_: `Append` now only copies the entry into memory, which is cheap enough to do under the write lock, and returns its byte position. Before replying, a connection calls `WaitDurable(pos)`. Only one goroutine writes to the file at a time, and it writes everything that has accumulated, from every client, in one system call (plus one fsync under `always`). Anyone whose entry was covered by that write returns immediately. The slower the disk, the bigger the batches get. A connection waits once per pipeline batch, and always before its replies are sent, so a client never sees `OK` before its write is in the file.

## Benchmarks

Setup: Macbook Air Apple M4, Go 1.27.1, Redis 8.12.0. Both servers on the same machine with AOF on and `appendfsync everysec`; real Redis run with `--save ""` to disable snapshots. Numbers are requests per second from `redis-benchmark -n 100000` with 50 clients.

### Compared with real Redis (`everysec`)

| Command    | redis-go | Redis | redis-go / Redis | redis-go (`-P 16`) | Redis (`-P 16`) | redis-go / Redis |
| ---------- | -------- | ----- | ---------------- | ------------------ | --------------- | ---------------- |
| GET        | 215k     | 217k  | 99%              | 3,030k             | 2,564k          | **118%**         |
| LRANGE_100 | 140k     | 134k  | 104%             | 296k               | 311k            | 95%              |
| SET        | 182k     | 201k  | 91%              | 917k               | 1,471k          | 62%              |
| INCR       | 184k     | 252k  | 73%              | 1,098k             | 1,205k          | 91%              |
| LPUSH      | 183k     | 254k  | 72%              | 1,030k             | 1,449k          | 71%              |
| RPUSH      | 184k     | 260k  | 71%              | 1,041k             | 1,613k          | 65%              |
| LPOP       | 190k     | 252k  | 75%              | 1,136k             | 1,587k          | 72%              |
| RPOP       | 187k     | 256k  | 73%              | 1,136k             | 1,613k          | 70%              |

### AOF fsync policy (SET)

| Policy     | redis-go | redis-go (`-P 16`) | Redis  | Redis (`-P 16`) |
| ---------- | -------- | ------------------ | ------ | --------------- |
| `always`   | 7.2k     | 88k                | 194k\* | 740k\*          |
| `everysec` | 182k     | 917k               | 201k   | 1,471k          |

\* Not a like-for-like comparison; see below.

### Group commit: before and after (`-P 16`)

|                   | Before | Reply batching only | + Group commit |
| ----------------- | ------ | ------------------- | -------------- |
| SET, `always`     | 279    | 293                 | **80.8k**      |
| LPUSH, `always`   | 262    | 291                 | **102k**       |
| SET, `everysec`   | 187k   | 281k                | **847k**       |
| LPUSH, `everysec` | 193k   | 292k                | **1.0M**       |
| GET               | 704k   | 2.94M               | **3.12M**      |

Without pipelining, the write limit rose from about 140k to about 183k ops/s, because the AOF system call no longer happens while holding the write lock.

- **The `always` gap with Redis comes from how strongly each server syncs.** On macOS, Go's `File.Sync` uses `F_FULLFSYNC`, which waits for the drive to confirm the data is physically stored and takes about 3 ms here. That caps this server at roughly 330 fsyncs per second; group commit shares each one among ~20 waiting clients, giving ~7k writes per second. For Redis to reach 194k, each of its fsyncs would have to take around 0.25 ms, which suggests it is using the cheaper plain `fsync`, which only hands data to the drive's cache. Verifying this, and offering both modes, is listed under future work.

## Testing

```bash
go test -race ./...
```

All tests run under the race detector. Coverage includes:

- **Parser**: every RESP type, binary values containing `\r\n`, pipelined input, malformed and truncated input at every cut point
- **Store**: expiry boundaries with a fake clock, lazy and active expiry, concurrent increments and pushes, map consistency invariants, list index clamping, and a model-based ring buffer test
- **Commands**: replies and error messages for every command, multi-command sequences, `WRONGTYPE` in both directions, and exactly what each command logs
- **AOF**: round trips, reopening, every fsync policy, truncated tails at every cut point, mid-file corruption, and a full "write, restart, replay" cycle including expiry across a restart, and group commit (positions, buffering until `WaitDurable`, concurrent appends, and fsync batching with a slow fake disk)

## Limitations

- Only strings and lists (no hashes, sets, or sorted sets)
- No RDB snapshots, replication, transactions (`MULTI`/`EXEC`), or authentication
- The AOF is never compacted, so it grows with every write

## Future work

- **AOF rewrite**: compact the log down to the current dataset in the background
- **`MULTI` / `EXEC`**: upgrade the write lock to a read-write lock so a transaction runs with no other client's commands in between
