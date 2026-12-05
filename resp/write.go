package resp

import (
	"fmt"
	"io"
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
