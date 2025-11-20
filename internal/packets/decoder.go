package packets

import (
	"bufio"
	"encoding/binary"
	"io"
	"mqtt-broker/internal/model"
)

func ReadFixedHeader(r *bufio.Reader) (*model.FixedHeader, error) {
	b, err := r.ReadByte()
	if err != nil {
		return nil, err
	}

	packetType := b >> 4
	flags := b & 0x0F

	multiplier := 1
	remaining := 0
	for {
		b, err := r.ReadByte()
		if err != nil {
			return nil, err
		}
		remaining += int(b&127) * multiplier
		if (b & 128) == 0 {
			break
		}
		multiplier *= 128
	}

	return &model.FixedHeader{MessageType: packetType, Flags: flags, RemainingLength: remaining}, nil
}

func ReadString(r io.Reader) (string, error) {
	lenBuf := make([]byte, 2)
	if _, err := io.ReadFull(r, lenBuf); err != nil {
		return "", err
	}
	strLen := binary.BigEndian.Uint16(lenBuf)

	strBuf := make([]byte, strLen)
	if _, err := io.ReadFull(r, strBuf); err != nil {
		return "", err
	}
	return string(strBuf), nil
}
