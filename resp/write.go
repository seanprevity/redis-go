package resp

import (
	"fmt"
	"io"
	"strconv"
)

// writes a simple string: +OK\r\n
func WriteSimple(w io.Writer, s string) error {
	_, err := fmt.Fprintf(w, "+%s\r\n", s)
	return err
}

// writes an error: -ERR message\r\n
func WriteError(w io.Writer, msg string) error {
	_, err := fmt.Fprintf(w, "-%s\r\n", msg)
	return err
}

// writes a bulk string: $5\r\nhello\r\n
func WriteBulk(w io.Writer, s string) error {
	_, err := fmt.Fprintf(w, "$%d\r\n%s\r\n", len(s), s)
	return err
}

// writes a null bulk string, shown as (nil).
func WriteNull(w io.Writer) error {
	_, err := io.WriteString(w, "$-1\r\n")
	return err
}

// writes an integer: :42\r\n
func WriteInteger(w io.Writer, n int64) error {
	_, err := fmt.Fprintf(w, ":%d\r\n", n)
	return err
}

// writes just an array header: *3\r\n. The caller then writes n values of any type.
func WriteArrayHeader(w io.Writer, n int) error {
	_, err := fmt.Fprintf(w, "*%d\r\n", n)
	return err
}

// AppendArray appends items to dst as an array of bulk strings, without
// allocating when dst has room.
func AppendArray(dst []byte, items []string) []byte {
	dst = append(dst, '*')
	dst = strconv.AppendInt(dst, int64(len(items)), 10)
	dst = append(dst, '\r', '\n')
	for _, s := range items {
		dst = append(dst, '$')
		dst = strconv.AppendInt(dst, int64(len(s)), 10)
		dst = append(dst, '\r', '\n')
		dst = append(dst, s...)
		dst = append(dst, '\r', '\n')
	}
	return dst
}

// writes an array of bulk strings with the * header
func WriteArray(w io.Writer, items []string) error {
	if err := WriteArrayHeader(w, len(items)); err != nil {
		return err
	}

	for _, s := range items {
		err := WriteBulk(w, s)
		if err != nil {
			return err
		}
	}

	return nil
}
