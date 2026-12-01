package main

import (
	"errors"
	"fmt"
	"io"
	"net"
)

func handleConnection(conn net.Conn) {
	defer conn.Close()
	buf := make([]byte, 1024)

	for {
		n, err := conn.Read(buf)
		if n > 0 {
			data := buf[:n]
			fmt.Printf("Recieved %d bytes: %q\n", n, string(data))

			if _, err := conn.Write([]byte("+PONG\r\n")); err != nil {
				fmt.Printf("Write error: %v\n", err)
				break
			}
		}

		if err != nil {
			if errors.Is(err, io.EOF) {
				fmt.Println("Client closed connection.")
			} else {
				fmt.Printf("Read error: %v\n", err)
			}
			break
		}
	}
}

func main() {
	ln, err := net.Listen("tcp", ":6379")

	if err != nil {
		fmt.Println("Error listening:", err)
		return
	}

	for {
		conn, err := ln.Accept()

		if err != nil {
			fmt.Println("Accept failed:", err)
			continue
		}

		go handleConnection(conn)
	}
}
