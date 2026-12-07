# redis-go

A Redis-compatible in-memory key-value server written in Go. It uses Redis wire protocol (RESP), so `redis-cli` and `redis-benchmark` work against it unchanged.

## Features

- **RESP protocol**: a streaming parser that handles split and pipelined commands, binary-safe values, and malformed input without crashing
- **Commands**: `PING` `ECHO` `SET` `GET` `DEL` `EXISTS` `INCR` `DECR` `TTL` `PTTL` `LPUSH` `RPUSH` `LPOP` `RPOP` `LLEN` `LRANGE` `MULTI` `EXEC` `DISCARD` `DBSIZE` `INFO` `FLUSHALL` `BGREWRITEAOF` `REPLICAOF`
- **Memory limit**: `-maxmemory` with `noeviction` (writes fail with `OOM` error) or `allkeys-lru` (approximate LRU eviction by sampling). Evictions are logged to the AOF as `DEL`. `INFO memory` shows usage
- **Transactions**: `MULTI` / `EXEC` / `DISCARD`. No other client's command, read or write, runs in the middle of an `EXEC`, and a transaction cut off by a crash is dropped on load rather than half-applied
- **Key expiry**: `SET` with `EX` / `PX` / `EXAT` / `PXAT`; lazy expiry on access, and sampled background expiry
- **Strings and lists**: lists are a ring buffer with O(1) push/pop at both ends
- **Persistence**: append-only file (AOF) loaded on startup, with 3 fsync policies (`always` / `everysec` / `no`) and group commit, so concurrent writes share a single write and fsync
- **AOF rewrite**: `BGREWRITEAOF` compacts the log to one command per key in the background, keeps writes made during the rewrite, and swaps the new file in atomically
- **Replication**: `REPLICAOF host port` (or `-replicaof host:port`) makes a read-only replica: a full sync, then every write streamed live. Replicas reconnect on their own, can have replicas of their own, and `REPLICAOF NO ONE` promotes one to a primary. `INFO replication` shows the role, link status and offsets
- **Crash recovery**: a half-written final command is detected and truncated, while corruption mid-file stops startup
- **Concurrent clients**: one goroutine per connection; reads run in parallel, writes are ordered so the AOF always matches memory
- **Graceful shutdown**: on Ctrl-C or SIGTERM, commands already received finish and get their replies, idle clients are disconnected at once, and the AOF closes only after every connection is done (5-second limit for stuck clients)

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

### Replication

```bash
go run . -port 6379 -aof primary.aof
go run . -port 6380 -aof replica.aof -replicaof localhost:6379   # another terminal
```

```bash
redis-cli -p 6379 set k v
redis-cli -p 6380 get k            # "v"
redis-cli -p 6380 set k x          # (error) READONLY You can't write against a read only replica.
redis-cli -p 6380 replicaof no one # promote: 6380 keeps its data and accepts writes
```

### Flags

| Flag                | Default          | Description                                                    |
| ------------------- | ---------------- | -------------------------------------------------------------- |
| `-appendfsync`      | `everysec`       | AOF durability: `always`, `everysec`, or `no`                  |
| `-aof`              | `appendonly.aof` | Path to the append-only file                                   |
| `-pprof`            | `false`          | Serve profiling data on `localhost:6060`                       |
| `-maxmemory`        | `0`              | Memory limit in bytes (estimated, see below); `0` is unlimited |
| `-maxmemory-policy` | `noeviction`     | At the limit: `noeviction` or `allkeys-lru`                    |
| `-port`             | `6379`           | TCP port to listen on                                          |
| `-replicaof`        | (none)           | Start as a replica of `host:port`                              |

An invalid flag value prints an error to stderr and exits with status 2.

## Architecture

```mermaid
flowchart LR
    C[Client] -->|RESP over TCP| H[handleConnection<br/>one goroutine per client]
    H --> P[resp.ReadValue<br/>parser]
    P --> D[handleCommand<br/>dispatch table]
    D --> S[(store<br/>data + expires maps)]
    D -->|successful writes| A[aof<br/>append-only file]
    A -->|replay on startup| D
    D -->|same writes| R[replicas<br/>full sync + live stream]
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
Redis runs every command on one thread. Here, each client has its own goroutine, so reads run in parallel across cores. The catch: two concurrent writes could hit the store in one order and the AOF in the other, and a restart would rebuild the wrong data. A write lock held across _both_ applying a command and logging it fixes that. It is a read-write lock: reads share it, so they still run in parallel, and only writes and `EXEC` hold it alone. A single executor goroutine was the alternative; it would simplify transactions and replication but give up parallel reads.

**Transactions on the same lock.**
`MULTI` makes the connection queue commands instead of running them. Unknown commands and wrong argument counts are caught while queuing (each command's `arity` lives in the command table) and make `EXEC` abort; errors that only show up while running, like `WRONGTYPE`, just fill that command's slot in the reply array. `EXEC` holds the write lock exclusively for the whole queue. Because plain reads take the shared side of the same lock, no `GET` can land between two of a transaction's commands. Holding the lock across the queue also keeps the transaction's AOF entries together, and they're wrapped in `MULTI` ... `EXEC` in the file. On load, a transaction is applied only once its `EXEC` has been read; if the file ends first, the whole transaction is dropped and the file is cut back to just before its `MULTI`.

**Replies are written outside the lock.**
With reads taking the lock too, a reply written straight to the socket could stall everyone: a client that stops reading fills its socket buffer, the write blocks while holding the lock, and every writer (and then every new reader) waits behind it. So each command writes its reply into a per-connection buffer while holding the lock, and the buffer is copied to the socket only after the lock is released. A test parks one client that never reads 64 MB of replies and checks another client is still served.

**Atomic read-modify-write inside the store.**
`INCR` done as `Get` then `Set` loses updates when two clients increment at once: both read 5 and both write 6. Every operation that reads, decides, and writes (`IncrBy`, `Push`, `Pop`, `TTL`) runs under a single lock inside the store. A test runs 100 concurrent increments and checks for exactly 100.

**Lazy reads that upgrade their lock.**
`GET` reads under a shared lock. Only if the key has expired does it take the exclusive lock to delete it, and it checks again after switching locks, because another client may have rewritten the key in between.

**Sampled background expiry.**
Scanning every key holding the write lock would stall all clients on a large dataset. The expiry goroutine samples 20 keys that have a TTL, deletes the expired ones, and repeats only while more than 25% were expired. Keys with a TTL live in a separate map so samples are never wasted on keys that can't expire.

**Logging expiry as an absolute time.**
Logging `SET k v EX 10` as written would give the key a fresh 10 seconds on every restart. Every expiry option is converted to an absolute `PXAT <unix-ms>` before it is logged, so a key keeps its original deadline no matter when the server restarts.

**Approximate LRU by sampling.**
An exact LRU keeps keys in a linked list and moves a key to the front on every read. That's a write to shared state, so `GET` would need the exclusive lock and reads could no longer run in parallel. Instead each key stores its last-access time, and eviction looks at 5 keys and removes the oldest. The sample is the first 5 keys of a `range` over the map, which Go starts at a random position. `GET` updates the time while holding only the read lock, so the field is an `atomic.Int64`. The update only stores when the millisecond has changed, so many cores reading one hot key don't all write the same cache line. With no limit set, access times aren't tracked at all. Like `TTL` and `EXISTS` in Redis, those two commands don't count as a use.

**Evictions go into the AOF as `DEL`.**
If evictions weren't logged, replaying the AOF would bring the evicted keys back. Eviction happens in dispatch, under the write lock, just before the command that needs the room. The `DEL` is appended before that command's own entry, and inside `MULTI` ... `EXEC` if the command was in a transaction. Replay never evicts on its own: the LRU order at replay time differs from the live one, so it could pick different keys. It just applies the logged `DEL`s. A test runs 2,000 random commands against a small limit and checks that the replayed store has the same keys, values and memory estimate as the live one.

**Handlers return what to log.**
Each command handler returns the exact entry to append, or nothing. That one value covers "did it succeed?", "did it change anything?" (`DEL` of a missing key logs nothing), and "rewrite it before logging" (the `PXAT` conversion).

**Recovering from a crash mid-write.**
A crash while appending leaves half a command at the end of the file. The parser distinguishes a clean end of input (`io.EOF`) from one in the middle of a value (`io.ErrUnexpectedEOF`). On startup, a truncated final command is dropped and the file is cut back to the last complete command, so new appends start cleanly. Damage anywhere else is an error and the file is left untouched.

**AOF rewrite without `fork()`.**
Redis rewrites the AOF in a forked child process, which gets a frozen copy of memory for free. The new file is that frozen copy plus every write made after the fork, which the parent buffers. Go can't fork, and walking the live data a few keys at a time doesn't work. `BGREWRITEAOF` copies the whole dataset in memory at one instant, and the rewrite buffer starts at that same instant. It runs as a read command, holding the shared side of the command lock, so no write can land between the copy and the start of buffering, while reads keep going. The copy is cheap because Go strings are immutable: values are shared, not copied, and only list item headers are duplicated. Copying 1M keys takes **~42 ms**, and that's the only time writes wait. Writing the file, which is the slow part, happens in a background goroutine with no lock held. Copy-on-write (writers save a key's old value during a rewrite) would remove the pause entirely, at the cost of a lot more complexity.

**Swapping in the new file safely.**
The new file is built at `<aof>.rewrite.tmp`. It holds the snapshot (`SET k v [PXAT ms]` for strings, `RPUSH` in chunks of 64 items for lists, expired keys skipped), then the buffered writes. Most of the buffer is drained with no lock held. The final step takes `flushMu` and then `mu`, so no group-commit batch can go to the old file and no new entry can arrive. In that step it writes the last of the buffer, fsyncs, renames the temp file, fsyncs, and switches the file handle. Entries still pending for the old file are dropped there, because each one is already in the snapshot or buffer. A leftover temp file is deleted on startup. If the rewrite fails, or the server shuts down during it, the temp file is removed and the old file keeps receiving writes as normal.

**Replication reuses the rewrite snapshot.**
A full sync needs what an AOF rewrite needs: a copy of the data at one instant, plus every write made after it. A replica connects and sends `PSYNC ? -1`. The primary copies the data with the same in-memory `Snapshot`, and registers the replica for the live stream while holding the same lock, so each write is in the snapshot or in the stream, never both and never neither. It replies `+FULLRESYNC <replid> <offset>`, then the snapshot as one length-prefixed bulk string, then the writes. The snapshot uses the same commands as a rewritten AOF (`SET ... PXAT`, chunked `RPUSH`), not Redis's RDB format, so only redis-go servers can replicate from each other. The stream is exactly what goes into the AOF, including eviction `DEL`s and `MULTI` ... `EXEC` wrappers, so a replica applies the same writes in the same order. A test runs 8 writers during a full sync of 20k keys and checks the replica matches exactly. It fails if registration is moved outside the lock.

**Loading the snapshot as one transaction.**
The replica runs the snapshot as `MULTI`, `FLUSHALL`, the snapshot commands, `EXEC`, through the normal transaction path. Its clients never see a half-loaded dataset, because `EXEC` holds the write lock throughout. The replica's own AOF gets the same transaction, and a transaction without its `EXEC` is dropped on load, so a crash mid-sync leaves the replica's previous data intact. Everything after the snapshot is applied like a client's commands, logged to the replica's AOF, and fed to any replicas of its own. Replicas don't evict: they apply the primary's `DEL`s.

**Never block a write for a slow replica.**
Writes are fed to replicas while holding the write lock, so feeding only appends to a per-replica queue; a goroutine per replica does the socket writes. If a replica stops reading and its queue passes 256 MB (Redis's default limit), the primary drops it, closing the socket so even a stuck write returns. The replica then reconnects and does a fresh full sync. Under load, the writer pauses for 1 ms after a small send so writes go out in batches. Profiling showed that sending each write on its own spent about 20% of CPU on system calls and wake-ups.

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

| Policy     | redis-go | redis-go (`-P 16`) | Redis | Redis (`-P 16`) |
| ---------- | -------- | ------------------ | ----- | --------------- |
| `always`   | 6.5k     | 94k                | 7.1k  | 93k             |
| `everysec` | 182k     | 917k               | 201k  | 1,471k          |

The `always` row is the mean of 3 runs, with Redis run as `redis-server --appendonly yes --appendfsync always --save ""`.

### Group commit: before and after (`-P 16`)

|                   | Before | Reply batching only | + Group commit |
| ----------------- | ------ | ------------------- | -------------- |
| SET, `always`     | 279    | 293                 | **80.8k**      |
| LPUSH, `always`   | 262    | 291                 | **102k**       |
| SET, `everysec`   | 187k   | 281k                | **847k**       |
| LPUSH, `everysec` | 193k   | 292k                | **1.0M**       |
| GET               | 704k   | 2.94M               | **3.12M**      |

Without pipelining, the write limit rose from about 140k to about 183k ops/s, because the AOF system call no longer happens while holding the write lock.

### AOF rewrite

The AOF was built with `redis-benchmark`: 1M `INCR` on one key, 1M `SET` over 100k keys, and 200k `LPUSH` onto one list (all `-P 16`). Startup time is the median of 3 restarts (the server prints it as `loaded ... in`).

|                  | Before rewrite | After rewrite |
| ---------------- | -------------- | ------------- |
| File size        | 93.2 MB        | **6.4 MB**    |
| Startup (replay) | 1.33 s         | **85 ms**     |

The rewrite itself took 47 ms for 100k keys. Writes waited only for the in-memory copy (about 42 ms per 1M keys, from `BenchmarkSnapshot`).

### Replication

SET throughput on the primary with a replica attached (`appendfsync everysec`). "Discard-only" is a client that sends `PSYNC` and throws the stream away, which isolates the primary's cost; the real replica shares the same laptop's cores.

|                     | No replica | Discard-only replica | Real replica |
| ------------------- | ---------- | -------------------- | ------------ |
| SET                 | 173k       | 174k                 | 165k         |
| SET (`-P 16`)       | 795k       | **730k**             | 655k         |

The first version cost 33% at `-P 16`; batching socket writes and removing per-write allocations brought it to 8%. After both benchmarks, both servers reported the same offset, 504,000,000 bytes. A full sync of 982k keys was a 44 MB snapshot, which the replica loaded in 1.15 s.

## Testing

```bash
go test -race ./...
```

Testing covers the Parser, Store, Commands, Transactions, Memory management, AOF, Replication, Shutdown.

## Limitations

- Only strings and lists (no hashes, sets, or sorted sets)
- No RDB snapshots or authentication
- Replication is asynchronous and full-resync only: a write reaches replicas when it's appended, before fsync, so a replica can have a write the primary loses in a crash, and every reconnect copies the whole dataset. The snapshot travels as one bulk string, so it's capped at 512 MB, and the replica holds it in memory while loading it
- Replicas expire keys by their own clock. TTLs are sent as absolute times, but if the clocks differ, a write on a key right at its expiry (like `INCR`) can give different results
- Transactions have no `WATCH` / `UNWATCH` (optimistic locking)
- The AOF is only compacted when `BGREWRITEAOF` is run. Writes pause briefly while the snapshot is copied (about 42 ms per 1M keys)

## Future work

- **Automatic AOF rewrite**: start `BGREWRITEAOF` when the file grows past a threshold (Redis's `auto-aof-rewrite-percentage`)
- **Partial resync**: keep a backlog of recent writes so a replica that briefly disconnects only gets what it missed (`PSYNC <replid> <offset>`)
- **Expiry from the primary**: have the primary send `DEL` when a key expires, as Redis does, so replicas don't depend on their own clock
- **`WATCH` / `UNWATCH`**: abort an `EXEC` if a watched key changed since it was watched
