package socket

import (
	"encoding/json"
	"log/slog"

	"github.com/gsantosc18/kafka-clone-go/pkg"
)

func HandleReceiveMessage(msg []byte) {
	var req pkg.Request
	if err := json.Unmarshal(msg, &req); err != nil {
		slog.Error("failed on receive message", "err", err)
	}
	slog.Info("received message", "request", req)
}
