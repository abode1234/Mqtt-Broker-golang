package packets

import (
	"bufio"
	"bytes"
	"testing"
)

func TestReadFixedHeader(t *testing.T) {
	raw := []byte{0x10, 0x0C}
	reader := bufio.NewReader(bytes.NewReader(raw))

	fh, err := ReadFixedHeader(reader)
	if err != nil {
		t.Fatalf("Expected no error, got %v", err)
	}

	if fh.MessageType != 1 { // CONNECT = 1
		t.Errorf("Expected Type 1, got %d", fh.MessageType)
	}

	if fh.RemainingLength != 12 {
		t.Errorf("Expected Remaining 12, got %d", fh.RemainingLength)
	}
}

func TestReadVariableLength(t *testing.T) {
	raw := []byte{0x10, 0x80, 0x01} 
	reader := bufio.NewReader(bytes.NewReader(raw))

	fh, err := ReadFixedHeader(reader)
	if err != nil {
		t.Fatalf("Failed to read: %v", err)
	}

	if fh.RemainingLength != 128 {
		t.Errorf("Expected 128, got %d", fh.RemainingLength)
	}
}
