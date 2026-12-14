package main

import (
	"encoding/binary"
	"flag"
	"fmt"
	"io"
	"net"
	"strings"
	"time"
	"unicode/utf8"
)

func handle(c net.Conn) {
	defer c.Close()
	for {
		c.SetDeadline(time.Now().Add(10 * time.Second))
		var n uint32
		if binary.Read(c, binary.BigEndian, &n) != nil || n == 0 || n > 65536 {
			return
		}
		b := make([]byte, n)
		if _, err := io.ReadFull(c, b); err != nil || !utf8.Valid(b) {
			return
		}
		msg := string(b)
		reply := "ERROR UNKNOWN_COMMAND"
		if msg == "PING" {
			reply = "PONG"
		} else if strings.HasPrefix(msg, "ECHO ") {
			reply = msg
		}
		if err := binary.Write(c, binary.BigEndian, uint32(len(reply))); err != nil {
			return
		}
		if _, err := io.WriteString(c, reply); err != nil {
			return
		}
	}
}
func main() {
	host := flag.String("host", "127.0.0.1", "bind address")
	port := flag.Int("port", 9103, "port")
	flag.Parse()
	address := fmt.Sprintf("%s:%d", *host, *port)
	listener, err := net.Listen("tcp", address)
	if err != nil {
		panic(err)
	}
	defer listener.Close()
	fmt.Println("Go TCP", address)
	slots := make(chan struct{}, 32)
	for {
		c, err := listener.Accept()
		if err != nil {
			panic(err)
		}
		slots <- struct{}{}
		go func(conn net.Conn) { defer func() { <-slots }(); handle(conn) }(c)
	}
}
