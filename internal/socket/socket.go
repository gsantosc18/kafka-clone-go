package socket

import (
	"bufio"
	"fmt"
	"log/slog"
	"net"
	"strings"

	"github.com/gsantosc18/kafka-clone-go/pkg"
)

type SocketServer struct {
	cfg pkg.SocketConfig
}

func NewSocketServer(cfg pkg.SocketConfig) *SocketServer {
	return &SocketServer{
		cfg: cfg,
	}
}

func (ss *SocketServer) network() string {
	return fmt.Sprintf("%s:%d", ss.cfg.Host, ss.cfg.Port)
}

func (ss *SocketServer) handle(conn net.Conn, receiver pkg.ReceiveMessage) {
	defer conn.Close()

	slog.Info("received connection", "from", conn.RemoteAddr().String())

	reader := bufio.NewReader(conn)
	for {
		payload, err := reader.ReadString('\n')
		if err != nil {
			break
		}

		payload = strings.TrimSpace(payload)

		if payload == "" {
			continue
		}

		response := NewResponseSocket(conn)
		receiver([]byte(payload), response)
	}
}

func (ss *SocketServer) Init(receiver pkg.ReceiveMessage) {
	listen, err := net.Listen("tcp", ss.network())
	if err != nil {
		panic(err)
	}
	slog.Info("init socket server", "address", ss.network())

	for {
		slog.Info("waiting new connections")
		conn, err := listen.Accept()
		if err != nil {
			slog.Error("erro on accept new connection", "error", err)
			continue
		}
		go ss.handle(conn, receiver)
	}
}
