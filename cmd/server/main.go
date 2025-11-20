package main

import (
	"bufio"
	"fmt"
	"io"
	"log"
	"net"
	"mqtt-broker/internal/handling"
	"mqtt-broker/internal/model"
	"mqtt-broker/internal/packets"
	"mqtt-broker/internal/store"
)

func main() {
	store := store.NewMemoryStore()
	engine := &handling.ScriptEngine{Store: store}

	listener, err := net.Listen("tcp", ":1883")
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()
	fmt.Println("MQTT Broker started on :1883 (Transaction Script Pattern)")

	for {
		conn, err := listener.Accept()
		if err != nil {
			continue
		}
		go handleConnection(conn, engine, store)
	}
}

func handleConnection(conn net.Conn, engine *handling.ScriptEngine, store *store.MemoryStore) {
	client := &model.Client{Conn: conn}
	defer func() {
		store.RemoveClient(client)
		conn.Close()
		fmt.Println("Connection closed")
	}()

	reader := bufio.NewReader(conn)

	for {
		fh, err := packets.ReadFixedHeader(reader)
		if err != nil {
			if err != io.EOF {
				log.Println("Error reading header:", err)
			}
			return
		}

		limitReader := io.LimitReader(reader, int64(fh.RemainingLength))

		switch fh.MessageType {
		case model.CONNECT:
			err = engine.HandleConnect(limitReader, client)
		case model.PUBLISH:
			err = engine.HandlePublish(limitReader, fh)
		case model.SUBSCRIBE:
			err = engine.HandleSubscribe(limitReader, client, fh)
		case 12: // PINGREQ
			conn.Write([]byte{0xD0, 0x00}) // PINGRESP
		case 14: // DISCONNECT
			return
		default:
			fmt.Printf("Unhandled packet type: %d\n", fh.MessageType)
			io.Copy(io.Discard, limitReader)
		}

		if err != nil {
			log.Println("Error handling packet:", err)
			return
		}
	}
}
