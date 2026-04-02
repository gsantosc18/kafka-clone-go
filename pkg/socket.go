package pkg

type SocketConfig struct {
	Port uint16
	Host string
}

type Request struct {
	Action string `json:"action"`
	Topic  string `json:"topic"`
	Msg    string `json:"message,omitempty"`
	Offset uint64 `json:"offset,omitempty"`
}

type ResponseMessage interface {
	Write([]byte) error
}

type ReceiveMessage func([]byte, ResponseMessage)

type SocketServer interface {
	Init(ReceiveMessage) error
}
