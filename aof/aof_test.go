package aof

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"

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
		if err := a.Append(words); err != nil {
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

// A crash partway through a write leaves half a command at the end.
func TestTruncatedLastCommand(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	full := "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n"
	partial := "*2\r\n$3\r\nGET\r\n$5\r\nab" // says 5 bytes, only 2 arrive
	if err := os.WriteFile(path, []byte(full+partial), 0644); err != nil {
		t.Fatal(err)
	}

	a, err := Open(path, SyncNo)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer a.Close()

	var got []resp.Value
	err = a.Load(func(v resp.Value) { got = append(got, v) })

	if want := []resp.Value{cmd("SET", "k", "v")}; !reflect.DeepEqual(got, want) {
		t.Errorf("applied %+v; want only the complete command %+v", got, want)
	}
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("err = %v; want io.ErrUnexpectedEOF", err)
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
			if err := a.Append([]string{"SET", "k", "v"}); err != nil {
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
