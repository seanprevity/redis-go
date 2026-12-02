package resp

import (
	"bufio"
	"errors"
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
