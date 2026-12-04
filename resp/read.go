package resp

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

const maxArrayLen = 1024 * 1024
const maxBulkLen = 512 * 1024 * 1024

type Value struct {
	Typ   byte
	Str   string
	Num   int
	Array []Value
	Null  bool
}

func ReadValue(r *bufio.Reader) (Value, error) {
	typ, err := r.ReadByte()
	if err != nil {
		return Value{}, err
	}

	v, err := readBody(typ, r)
	if errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	return v, err
}

func readBody(typ byte, r *bufio.Reader) (Value, error) {
	switch typ {
	case '*':
		return readArray(r)
	case '$':
		return readBulk(r)
	case '+', '-':
		str, err := readLine(r)
		if err != nil {
			return Value{}, err
		}

		return Value{Typ: typ, Str: str}, nil
	case ':':
		str, err := readLine(r)
		if err != nil {
			return Value{}, err
		}

		num, err := strconv.Atoi(str)
		if err != nil {
			return Value{}, err
		}

		return Value{Typ: typ, Num: num}, nil
	default:
		return Value{}, fmt.Errorf("unknown type byte: %q", typ)
	}
}

func readLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}

	return strings.TrimSuffix(line, "\r\n"), nil
}

func readArray(r *bufio.Reader) (Value, error) {
	line, err := readLine(r)
	if err != nil {
		return Value{}, err
	}

	n, err := strconv.Atoi(line)
	if err != nil {
		return Value{}, fmt.Errorf("bad array length %q: %w", line, err)
	}

	if n == -1 {
		return Value{Typ: '*', Null: true}, nil
	}
	if n < 0 || n > maxArrayLen {
		return Value{}, fmt.Errorf("invalid array length %d", n)
	}

	arr := make([]Value, 0, n)
	for range n {
		v, err := ReadValue(r)

		if err != nil {
			return Value{}, err
		}

		arr = append(arr, v)
	}

	return Value{Typ: '*', Array: arr}, nil
}

func readBulk(r *bufio.Reader) (Value, error) {
	line, err := readLine(r)
	if err != nil {
		return Value{}, err
	}

	n, err := strconv.Atoi(line)
	if err != nil {
		return Value{}, err
	}

	if n == -1 {
		return Value{Typ: '$', Null: true}, nil
	}
	if n < 0 || n > maxBulkLen {
		return Value{}, fmt.Errorf("invalid bulk length %d", n)
	}

	buf := make([]byte, n)

	if _, err := io.ReadFull(r, buf); err != nil {
		return Value{}, err
	}

	crlf := make([]byte, 2)
	if _, err := io.ReadFull(r, crlf); err != nil {
		return Value{}, err
	}
	if crlf[0] != '\r' || crlf[1] != '\n' {
		return Value{}, fmt.Errorf("expected \\r\\n after bulk string")
	}

	return Value{Typ: '$', Str: string(buf)}, nil
}
