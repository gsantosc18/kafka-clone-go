package main

import (
	"github.com/gsantosc18/kafka-clone-go/internal/core"
	"github.com/gsantosc18/kafka-clone-go/internal/socket"
	"github.com/gsantosc18/kafka-clone-go/pkg"
)

func main() {
	s := socket.NewSocketServer(pkg.SocketConfig{
		Host: "0.0.0.0",
		Port: 8080,
	})
	h := core.NewHandle()

	s.Init(h.HandleConnection)
}
