package socket

import (
	"fmt"
	"net"
)

type ResponseSocket struct {
	conn net.Conn
}

func NewResponseSocket(conn net.Conn) *ResponseSocket {
	return &ResponseSocket{
		conn: conn,
	}
}

func (rs *ResponseSocket) Write(msg []byte) error {
	_, err := fmt.Fprintln(rs.conn, string(msg))
	return err
}
