package handling

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"mqtt-broker/internal/model"
	"mqtt-broker/internal/packets"
	"mqtt-broker/internal/store"
)

type ScriptEngine struct {
	Store *store.MemoryStore
}

func (s *ScriptEngine) HandleConnect(r io.Reader, client *model.Client) error {
	_, _ = packets.ReadString(r) 
	io.ReadFull(r, make([]byte, 4)) 

	clientID, _ := packets.ReadString(r)
	client.ID = clientID
	fmt.Printf("Client %s connected\n", clientID)

	_, err := client.Conn.Write([]byte{0x20, 0x02, 0x00, 0x00})
	return err
}

func (s *ScriptEngine) HandlePublish(r io.Reader, fh *model.FixedHeader) error {
	topic, _ := packets.ReadString(r)
	
	payloadSize := fh.RemainingLength - (2 + len(topic))
	payload := make([]byte, payloadSize)
	io.ReadFull(r, payload)

	fmt.Printf("Publish to %s: %s\n", topic, string(payload))

	subscribers := s.Store.GetSubscribers(topic)
	for _, sub := range subscribers {
		go s.forwardMessage(sub, topic, payload)
	}
	return nil
}

func (s *ScriptEngine) forwardMessage(c *model.Client, topic string, payload []byte) {
	var buf bytes.Buffer
	buf.WriteByte(0x30) 
	
	remLen := 2 + len(topic) + len(payload)
	buf.WriteByte(byte(remLen))

	binary.Write(&buf, binary.BigEndian, uint16(len(topic)))
	buf.WriteString(topic)

	buf.Write(payload)

	c.Conn.Write(buf.Bytes())
}

func (s *ScriptEngine) HandleSubscribe(r io.Reader, client *model.Client, fh *model.FixedHeader) error {
	packetIDBuf := make([]byte, 2)
	io.ReadFull(r, packetIDBuf)

	topic, _ := packets.ReadString(r)
	io.ReadFull(r, make([]byte, 1)) // QoS byte

	fmt.Printf("Client %s subscribed to %s\n", client.ID, topic)
	s.Store.Subscribe(topic, client)

	resp := []byte{0x90, 0x03}
	resp = append(resp, packetIDBuf...)
	resp = append(resp, 0x00)
	
	_, err := client.Conn.Write(resp)
	return err
}

