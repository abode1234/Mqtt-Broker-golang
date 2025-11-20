package model

import "net"

const (
	
	CONNECT = 1
	CONNACT = 2
	PUBLISH = 3
	SUBSCRIBE = 8
	SUBACK   = 9
)

type Client struct {
	ID        string
	Conn      net.Conn
}
type FixedHeader struct {
	MessageType byte
	Flags       byte
	RemainingLength int
}
