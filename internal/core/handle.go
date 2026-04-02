package core

import (
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/gsantosc18/kafka-clone-go/pkg"
)

type Handle struct {
	broker *Broker
}

func NewHandle() *Handle {
	broker := NewBroker()
	return &Handle{broker}
}

func (h *Handle) HandleConnection(msg []byte, r pkg.ResponseMessage) {
	var req pkg.Request
	if err := json.Unmarshal(msg, &req); err != nil {
		slog.Error("failed on receive message", "err", err)
		return
	}

	switch req.Action {
	case "produce":
		part, err := h.broker.GetOrCreatePartition(req.Topic)
		if err != nil {
			slog.Error("failure on create new partition", "error", err)
			return
		}

		offset, err := part.Append([]byte(req.Msg))
		if err != nil {
			slog.Error("failure on write in the disc", "error", err)
			return
		}
		slog.Info("success on save data in the disc", "currentOffset", offset)
	case "fetch":
		part, err := h.broker.GetOrCreatePartition(req.Topic)
		if err != nil {
			slog.Error("failure on create new partition", "error", err)
			return
		}
		msg, err := part.Fetch(req.Offset)
		if err != nil {
			slog.Error("failure on find offset", "error", err)
			return
		}
		r.Write(msg)
		fmt.Printf("message: %s\n", msg)
	}
}
