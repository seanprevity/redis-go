package aof

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seanprevity/redis-go/resp"
)

// builds a command as an array of bulk strings.
func cmd(parts ...string) resp.Value {
	arr := make([]resp.Value, len(parts))
	for i, p := range parts {
		arr[i] = resp.Value{Typ: '$', Str: p}
	}
	return resp.Value{Typ: '*', Array: arr}
}

// appendAndClose opens the AOF, appends cmds, and closes it (flushing to disk).
func appendAndClose(t *testing.T, path string, cmds ...resp.Value) {
	t.Helper()
	a, err := Open(path, SyncNo)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	for _, c := range cmds {
		words := make([]string, len(c.Array))
		for i, item := range c.Array {
			words[i] = item.Str
		}
		if _, err := a.Append(words); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	if err := a.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// loadAll opens the AOF at path and returns every command in it.
func loadAll(t *testing.T, path string) []resp.Value {
	t.Helper()
	a, err := Open(path, SyncNo)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer a.Close()

	var got []resp.Value
	if err := a.Load(func(v resp.Value) { got = append(got, v) }); err != nil {
		t.Fatalf("Load: %v", err)
	}
	return got
}

func TestAppendThenLoad(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	want := []resp.Value{
		cmd("SET", "k", "v"),
		cmd("RPUSH", "l", "a", "b"),
	}
	appendAndClose(t, path, want...)

	if got := loadAll(t, path); !reflect.DeepEqual(got, want) {
		t.Errorf("loaded %+v; want %+v", got, want)
	}
}

func TestLoadEmptyFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")

	if got := loadAll(t, path); len(got) != 0 {
		t.Errorf("loaded %d commands from a new file; want 0", len(got))
	}
}

// Reopening must add to the file, not overwrite it (O_APPEND).
func TestAppendAfterReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	appendAndClose(t, path, cmd("SET", "a", "1"))
	appendAndClose(t, path, cmd("SET", "b", "2"))

	want := []resp.Value{cmd("SET", "a", "1"), cmd("SET", "b", "2")}
	if got := loadAll(t, path); !reflect.DeepEqual(got, want) {
		t.Errorf("loaded %+v; want %+v", got, want)
	}
}

// Values are stored by length, so CRLF inside a value must survive.
func TestValueContainingCRLF(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	want := []resp.Value{cmd("SET", "k", "a\r\nb")}
	appendAndClose(t, path, want...)

	if got := loadAll(t, path); !reflect.DeepEqual(got, want) {
		t.Errorf("loaded %+v; want %+v", got, want)
	}
}

func TestCorruptFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	if err := os.WriteFile(path, []byte("this is not RESP\r\n"), 0644); err != nil {
		t.Fatal(err)
	}

	a, err := Open(path, SyncNo)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer a.Close()

	if err := a.Load(func(resp.Value) {}); err == nil {
		t.Fatal("Load accepted a corrupt file; want an error")
	}
}

func TestEachPolicyRoundTrips(t *testing.T) {
	policies := map[string]SyncPolicy{"always": SyncAlways, "everysec": SyncEverySec, "no": SyncNo}

	for name, policy := range policies {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "test.aof")
			a, err := Open(path, policy)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if _, err := a.Append([]string{"SET", "k", "v"}); err != nil {
				t.Fatalf("Append: %v", err)
			}
			if err := a.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			want := []resp.Value{cmd("SET", "k", "v")}
			if got := loadAll(t, path); !reflect.DeepEqual(got, want) {
				t.Errorf("loaded %+v; want %+v", got, want)
			}
		})
	}
}

func TestCloseTwice(t *testing.T) {
	a, err := Open(filepath.Join(t.TempDir(), "test.aof"), SyncEverySec)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestParsePolicy(t *testing.T) {
	tests := []struct {
		in      string
		want    SyncPolicy
		wantErr bool
	}{
		{"always", SyncAlways, false},
		{"everysec", SyncEverySec, false},
		{"EVERYSEC", SyncEverySec, false},
		{"no", SyncNo, false},
		{"sometimes", 0, true},
	}
	for _, tt := range tests {
		got, err := ParsePolicy(tt.in)
		if (err != nil) != tt.wantErr || (!tt.wantErr && got != tt.want) {
			t.Errorf("ParsePolicy(%q) = %v, %v; want %v, error=%v", tt.in, got, err, tt.want, tt.wantErr)
		}
	}
}

// A crash partway through a write leaves half a command at the end.
func TestTruncatedLastCommand(t *testing.T) {
	full := "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n"
	partials := map[string]string{
		"only type byte":     "*",
		"array header":       "*2\r\n",
		"mid length":         "*2\r\n$3",
		"mid bulk":           "*2\r\n$3\r\nGE",
		"missing final CRLF": "*2\r\n$3\r\nGET\r\n$1\r\nk",
	}

	for name, partial := range partials {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "test.aof")
			if err := os.WriteFile(path, []byte(full+partial), 0644); err != nil {
				t.Fatal(err)
			}

			want := []resp.Value{cmd("SET", "k", "v")}
			if got := loadAll(t, path); !reflect.DeepEqual(got, want) {
				t.Fatalf("loaded %+v; want %+v", got, want)
			}

			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			if info.Size() != int64(len(full)) {
				t.Fatalf("file is %d bytes; want truncated to %d", info.Size(), len(full))
			}

			// After recovering, new appends must produce a clean file.
			appendAndClose(t, path, cmd("SET", "k2", "v2"))
			want = append(want, cmd("SET", "k2", "v2"))
			if got := loadAll(t, path); !reflect.DeepEqual(got, want) {
				t.Errorf("after appending: loaded %+v; want %+v", got, want)
			}
		})
	}
}

// enc encodes one logged command the way Append does.
func enc(parts ...string) string {
	var b bytes.Buffer
	resp.WriteArray(&b, parts)
	return b.String()
}

// A complete transaction is passed to apply whole, MULTI and EXEC included.
func TestLoadCompleteTransaction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	contents := enc("SET", "x", "0") + enc("MULTI") + enc("SET", "a", "1") + enc("SET", "b", "1") + enc("EXEC") + enc("SET", "y", "0")
	if err := os.WriteFile(path, []byte(contents), 0644); err != nil {
		t.Fatal(err)
	}

	want := []resp.Value{
		cmd("SET", "x", "0"), cmd("MULTI"), cmd("SET", "a", "1"), cmd("SET", "b", "1"), cmd("EXEC"), cmd("SET", "y", "0"),
	}
	if got := loadAll(t, path); !reflect.DeepEqual(got, want) {
		t.Errorf("loaded %+v; want %+v", got, want)
	}
	if info, _ := os.Stat(path); info.Size() != int64(len(contents)) {
		t.Errorf("file changed from %d to %d bytes; a complete file must be left alone", len(contents), info.Size())
	}
}

// A crash during a transaction must not half-apply it: none of it loads, and
// the file is cut back to just before its MULTI.
func TestLoadDropsUnfinishedTransaction(t *testing.T) {
	before := enc("SET", "k", "v")
	multi, setA, setB, exec := enc("MULTI"), enc("SET", "a", "1"), enc("SET", "b", "1"), enc("EXEC")

	tails := map[string]string{
		"only MULTI":                multi,
		"cut inside MULTI":          multi[:5],
		"commands but no EXEC":      multi + setA + setB,
		"cut inside a command":      multi + setA + setB[:10],
		"cut inside EXEC":           multi + setA + setB + exec[:len(exec)-1],
		"one command, cut after":    multi + setA,
		"cut right after the MULTI": multi + setA[:1],
	}

	for name, tail := range tails {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "test.aof")
			if err := os.WriteFile(path, []byte(before+tail), 0644); err != nil {
				t.Fatal(err)
			}

			want := []resp.Value{cmd("SET", "k", "v")}
			if got := loadAll(t, path); !reflect.DeepEqual(got, want) {
				t.Fatalf("loaded %+v; want only the command before the transaction", got)
			}
			if info, _ := os.Stat(path); info.Size() != int64(len(before)) {
				t.Fatalf("file is %d bytes; want truncated to %d (before MULTI)", info.Size(), len(before))
			}

			// New appends after recovery must load as ordinary commands.
			appendAndClose(t, path, cmd("SET", "k2", "v2"))
			want = append(want, cmd("SET", "k2", "v2"))
			if got := loadAll(t, path); !reflect.DeepEqual(got, want) {
				t.Errorf("after appending: loaded %+v; want %+v", got, want)
			}
		})
	}
}

// Damage in the middle must stop loading, and must NOT truncate the file.
func TestCorruptInMiddle(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	full := "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n"
	contents := full + "garbage\r\n" + full
	if err := os.WriteFile(path, []byte(contents), 0644); err != nil {
		t.Fatal(err)
	}

	a, err := Open(path, SyncNo)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer a.Close()

	var got []resp.Value
	if err := a.Load(func(v resp.Value) { got = append(got, v) }); err == nil {
		t.Fatal("Load accepted a file with damage in the middle; want an error")
	}
	if len(got) != 1 {
		t.Errorf("applied %d commands; want only the 1 before the damage", len(got))
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != int64(len(contents)) {
		t.Errorf("file changed from %d to %d bytes; damaged files must be left alone", len(contents), info.Size())
	}
}

// Positions grow by each entry's encoded size.
func TestAppendReturnsPositions(t *testing.T) {
	a, err := Open(filepath.Join(t.TempDir(), "test.aof"), SyncNo)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer a.Close()

	entry := []string{"SET", "k", "v"}
	size := int64(len("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n")) // 27 bytes

	for i := int64(1); i <= 3; i++ {
		pos, err := a.Append(entry)
		if err != nil || pos != i*size {
			t.Fatalf("Append #%d = %d, %v; want %d, nil", i, pos, err, i*size)
		}
	}
}

// Append only buffers; nothing reaches the file until WaitDurable.
func TestAppendBuffersUntilWaitDurable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	a, err := Open(path, SyncNo)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer a.Close()

	pos, err := a.Append([]string{"SET", "k", "v"})
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	if info, _ := os.Stat(path); info.Size() != 0 {
		t.Fatalf("file has %d bytes before WaitDurable; want 0", info.Size())
	}

	if err := a.WaitDurable(pos); err != nil {
		t.Fatalf("WaitDurable: %v", err)
	}
	if info, _ := os.Stat(path); info.Size() != pos {
		t.Fatalf("file has %d bytes after WaitDurable; want %d", info.Size(), pos)
	}

	// Waiting again for the same position is a no-op.
	if err := a.WaitDurable(pos); err != nil {
		t.Fatalf("second WaitDurable: %v", err)
	}
}

// Every entry appended concurrently lands in the file exactly once.
func TestConcurrentAppendsAllDurable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	a, err := Open(path, SyncNo)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	var wg sync.WaitGroup
	for i := range 100 {
		wg.Go(func() {
			pos, err := a.Append([]string{"SET", fmt.Sprintf("k%d", i), "v"})
			if err != nil {
				t.Errorf("Append: %v", err)
				return
			}
			if err := a.WaitDurable(pos); err != nil {
				t.Errorf("WaitDurable: %v", err)
			}
		})
	}
	wg.Wait()
	if err := a.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	got := loadAll(t, path)
	if len(got) != 100 {
		t.Fatalf("loaded %d entries; want 100", len(got))
	}
	seen := make(map[string]bool)
	for _, v := range got {
		key := v.Array[1].Str
		if seen[key] {
			t.Fatalf("key %q written twice", key)
		}
		seen[key] = true
	}
}

// With a slow disk, concurrent writers share fsyncs instead of one each.
func TestGroupCommitBatchesSyncs(t *testing.T) {
	a, err := Open(filepath.Join(t.TempDir(), "test.aof"), SyncAlways)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer a.Close()

	var syncs atomic.Int64
	a.syncFn = func() error {
		syncs.Add(1)
		time.Sleep(2 * time.Millisecond) // pretend the disk is slow
		return nil
	}

	const writers = 50
	var wg sync.WaitGroup
	for i := range writers {
		wg.Go(func() {
			pos, err := a.Append([]string{"SET", fmt.Sprintf("k%d", i), "v"})
			if err != nil {
				t.Errorf("Append: %v", err)
				return
			}
			if err := a.WaitDurable(pos); err != nil {
				t.Errorf("WaitDurable: %v", err)
			}
		})
	}
	wg.Wait()

	n := syncs.Load()
	t.Logf("%d writers needed %d fsyncs", writers, n)
	if n >= writers {
		t.Errorf("got %d fsyncs for %d writers; want fewer (batching isn't happening)", n, writers)
	}
}

// Compares the two ways to sync on macOS: File.Sync (fcntl F_FULLFSYNC, what
// the AOF uses) and plain fsync(2), which only reaches the drive's cache.
// Each iteration writes one SET-sized entry, then syncs.
// Run with: go test -run '^$' -bench Sync ./aof
func BenchmarkSync(b *testing.B) {
	entry := []byte("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n")

	for _, bm := range []struct {
		name string
		sync func(*os.File) error
	}{
		{"file.Sync", func(f *os.File) error { return f.Sync() }},
		{"syscall.Fsync", func(f *os.File) error { return syscall.Fsync(int(f.Fd())) }},
	} {
		b.Run(bm.name, func(b *testing.B) {
			f, err := os.OpenFile(filepath.Join(b.TempDir(), "bench.aof"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
			if err != nil {
				b.Fatal(err)
			}
			defer f.Close()

			for b.Loop() {
				if _, err := f.Write(entry); err != nil {
					b.Fatal(err)
				}
				if err := bm.sync(f); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
