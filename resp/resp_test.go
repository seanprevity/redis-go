package resp

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"testing"
)

func TestReadValue(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    Value
		wantErr bool
	}{
		{
			name:  "ping command",
			input: "*1\r\n$4\r\nping\r\n",
			want:  Value{Typ: '*', Array: []Value{{Typ: '$', Str: "ping"}}},
		},
		{
			name:    "negative bulk length",
			input:   "*1\r\n$-5\r\n",
			wantErr: true,
		},
		{
			name:    "negative array length",
			input:   "*-5\r\n",
			wantErr: true,
		},
		{
			name:    "missing CRLF",
			input:   "*1\r\n$4\r\npingXX",
			wantErr: true,
		},
		{
			name:    "invalid Atoi parsing",
			input:   "*1\r\n$abc\r\n",
			wantErr: true,
		},
		{
			name:    "invalid type byte",
			input:   "PING\r\n",
			wantErr: true,
		},
		{
			name:  "echo hello",
			input: "*2\r\n$4\r\necho\r\n$5\r\nhello\r\n",
			want: Value{Typ: '*', Array: []Value{
				{Typ: '$', Str: "echo"},
				{Typ: '$', Str: "hello"},
			}},
		},
		{
			name:  "ping with two args (valid RESP; arg check is the handler's job)",
			input: "*3\r\n$4\r\nping\r\n$1\r\na\r\n$1\r\nb\r\n",
			want: Value{Typ: '*', Array: []Value{
				{Typ: '$', Str: "ping"},
				{Typ: '$', Str: "a"},
				{Typ: '$', Str: "b"},
			}},
		},
		{
			name:  "simple string",
			input: "+OK\r\n",
			want:  Value{Typ: '+', Str: "OK"},
		},
		{
			name:  "error",
			input: "-ERR bad\r\n",
			want:  Value{Typ: '-', Str: "ERR bad"},
		},
		{
			name:  "integer",
			input: ":42\r\n",
			want:  Value{Typ: ':', Num: 42},
		},
		{
			name:  "negative integer",
			input: ":-7\r\n",
			want:  Value{Typ: ':', Num: -7},
		},
		{
			name:  "null bulk string",
			input: "$-1\r\n",
			want:  Value{Typ: '$', Null: true},
		},
		{
			name:  "empty bulk string",
			input: "$0\r\n\r\n",
			want:  Value{Typ: '$', Str: ""},
		},
		{
			name:  "bulk string containing CRLF",
			input: "$7\r\nab\r\ncde\r\n",
			want:  Value{Typ: '$', Str: "ab\r\ncde"},
		},
		{
			name:  "empty array",
			input: "*0\r\n",
			want:  Value{Typ: '*', Array: []Value{}},
		},
		{
			name:  "null array",
			input: "*-1\r\n",
			want:  Value{Typ: '*', Null: true},
		},
		{
			name:    "truncated command",
			input:   "*2\r\n$4\r\necho\r\n",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := bufio.NewReader(strings.NewReader(tt.input))
			got, err := ReadValue(r)

			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected an error, got %+v", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got %+v, want %+v", got, tt.want)
			}
		})
	}
}

// Tests two commands arriving in one chunk.
func TestPipelined(t *testing.T) {
	input := "*1\r\n$4\r\nping\r\n" + "*2\r\n$4\r\necho\r\n$2\r\nhi\r\n"
	r := bufio.NewReader(strings.NewReader(input))

	want := []Value{
		{Typ: '*', Array: []Value{{Typ: '$', Str: "ping"}}},
		{Typ: '*', Array: []Value{{Typ: '$', Str: "echo"}, {Typ: '$', Str: "hi"}}},
	}

	for i, w := range want {
		got, err := ReadValue(r)
		if err != nil {
			t.Fatalf("value %d: unexpected error: %v", i, err)
		}
		if !reflect.DeepEqual(got, w) {
			t.Errorf("value %d: got %+v, want %+v", i, got, w)
		}
	}

	// Check nothing is left over
	if _, err := ReadValue(r); !errors.Is(err, io.EOF) {
		t.Errorf("expected io.EOF after all values, got %v", err)
	}
}

func TestWriteRoundTrip(t *testing.T) {
	tests := []struct {
		name      string
		write     func(w io.Writer) error
		wantBytes string
		want      Value
	}{
		{
			name:      "simple string",
			write:     func(w io.Writer) error { return WriteSimple(w, "OK") },
			wantBytes: "+OK\r\n",
			want:      Value{Typ: '+', Str: "OK"},
		},
		{
			name:      "bulk string",
			write:     func(w io.Writer) error { return WriteBulk(w, "hello") },
			wantBytes: "$5\r\nhello\r\n",
			want:      Value{Typ: '$', Str: "hello"},
		},
		{
			name:      "error string",
			write:     func(w io.Writer) error { return WriteError(w, "ERR protocol error") },
			wantBytes: "-ERR protocol error\r\n",
			want:      Value{Typ: '-', Str: "ERR protocol error"},
		},
		{
			name:      "null string",
			write:     func(w io.Writer) error { return WriteNull(w) },
			wantBytes: "$-1\r\n",
			want:      Value{Typ: '$', Null: true},
		},
		{
			name:      "integer string",
			write:     func(w io.Writer) error { return WriteInteger(w, 42) },
			wantBytes: ":42\r\n",
			want:      Value{Typ: ':', Num: 42},
		},
		{
			name:      "negative integer string",
			write:     func(w io.Writer) error { return WriteInteger(w, -7) },
			wantBytes: ":-7\r\n",
			want:      Value{Typ: ':', Num: -7},
		},
		{
			name:      "bulk string with CRLF",
			write:     func(w io.Writer) error { return WriteBulk(w, "he\r\nllo") },
			wantBytes: "$7\r\nhe\r\nllo\r\n",
			want:      Value{Typ: '$', Str: "he\r\nllo"},
		},
		{
			name:      "empty bulk string",
			write:     func(w io.Writer) error { return WriteBulk(w, "") },
			wantBytes: "$0\r\n\r\n",
			want:      Value{Typ: '$', Str: ""},
		},
		{
			name:      "array",
			write:     func(w io.Writer) error { return WriteArray(w, []string{"a", "bb"}) },
			wantBytes: "*2\r\n$1\r\na\r\n$2\r\nbb\r\n",
			want:      Value{Typ: '*', Array: []Value{{Typ: '$', Str: "a"}, {Typ: '$', Str: "bb"}}},
		},
		{
			name:      "empty array",
			write:     func(w io.Writer) error { return WriteArray(w, nil) },
			wantBytes: "*0\r\n",
			want:      Value{Typ: '*', Array: []Value{}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := tt.write(&buf); err != nil {
				t.Fatalf("write failed: %v", err)
			}

			if got := buf.String(); got != tt.wantBytes {
				t.Fatalf("bytes = %q; want %q", got, tt.wantBytes)
			}

			got, err := ReadValue(bufio.NewReader(&buf))
			if err != nil {
				t.Fatalf("read back failed: %v", err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestReadValueTruncated(t *testing.T) {
	inputs := []string{
		"*",
		"*2",
		"*2\r\n",
		"*2\r\n$3",
		"*2\r\n$3\r\nSE",
		"*1\r\n$3\r\nSET",
		"*1\r\n$3\r\nSET\r",
		"+OK",
		":42",
	}

	for _, input := range inputs {
		t.Run(fmt.Sprintf("%q", input), func(t *testing.T) {
			_, err := ReadValue(bufio.NewReader(strings.NewReader(input)))
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Errorf("err = %v; want io.ErrUnexpectedEOF", err)
			}
		})
	}
}

func TestReadValueCleanEOF(t *testing.T) {
	_, err := ReadValue(bufio.NewReader(strings.NewReader("")))
	if !errors.Is(err, io.EOF) {
		t.Errorf("err = %v; want io.EOF", err)
	}
}

// A header followed by mixed values parses back as one array.
func TestWriteArrayHeader(t *testing.T) {
	var buf bytes.Buffer
	WriteArrayHeader(&buf, 3)
	WriteSimple(&buf, "OK")
	WriteInteger(&buf, 7)
	WriteError(&buf, "ERR boom")

	if got, want := buf.String(), "*3\r\n+OK\r\n:7\r\n-ERR boom\r\n"; got != want {
		t.Fatalf("wrote %q; want %q", got, want)
	}
	v, err := ReadValue(bufio.NewReader(&buf))
	if err != nil {
		t.Fatalf("ReadValue: %v", err)
	}
	if len(v.Array) != 3 || v.Array[0].Str != "OK" || v.Array[1].Num != 7 || v.Array[2].Str != "ERR boom" {
		t.Errorf("parsed %+v; want [OK 7 ERR boom]", v)
	}
}

// AppendArray produces the same bytes as WriteArray and appends to dst.
func TestAppendArray(t *testing.T) {
	for _, items := range [][]string{{}, {"PING"}, {"SET", "k", ""}, {"RPUSH", "l", strings.Repeat("x", 1234), "a\r\nb"}} {
		var want bytes.Buffer
		WriteArray(&want, items)
		if got := AppendArray([]byte("pre"), items); string(got) != "pre"+want.String() {
			t.Errorf("AppendArray(%q) = %q; want %q", items, got, "pre"+want.String())
		}
	}
}
