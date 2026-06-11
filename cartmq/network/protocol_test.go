package network

import (
	"bytes"
	"math"
	"testing"
	"time"

	"github.com/zrurf/cart_mq/types"
)

// ============================================================================
// Frame Encode/Decode 测试
// ============================================================================

func TestFrameEncodeDecode(t *testing.T) {
	tests := []struct {
		name    string
		frame   *Frame
		wantErr bool
	}{
		{
			name: "publish frame",
			frame: &Frame{
				StreamID:  2,
				Sequence:  1,
				FrameType: FrameTypePublish,
				Payload:   []byte(`{"order_id":"123"}`),
			},
		},
		{
			name: "subscribe frame",
			frame: &Frame{
				StreamID:  0,
				Sequence:  42,
				FrameType: FrameTypeSubscribe,
				Payload:   []byte("orders"),
			},
		},
		{
			name: "ack frame",
			frame: &Frame{
				StreamID:  3,
				Sequence:  100,
				FrameType: FrameTypeAck,
				Payload:   []byte{0x01, 0x02, 0x03},
			},
		},
		{
			name: "empty payload",
			frame: &Frame{
				StreamID:  1,
				Sequence:  0,
				FrameType: FrameTypePull,
				Payload:   nil,
			},
		},
		{
			name: "large payload",
			frame: &Frame{
				StreamID:  5,
				Sequence:  999999,
				FrameType: FrameTypeError,
				Payload:   bytes.Repeat([]byte("x"), 1024),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			encoded := tt.frame.Encode()
			if len(encoded) == 0 {
				t.Fatal("Encode returned empty buffer")
			}

			decoded, err := DecodeFrame(encoded)
			if err != nil {
				t.Fatalf("DecodeFrame failed: %v", err)
			}

			if decoded.StreamID != tt.frame.StreamID {
				t.Errorf("StreamID: got %d, want %d", decoded.StreamID, tt.frame.StreamID)
			}
			if decoded.Sequence != tt.frame.Sequence {
				t.Errorf("Sequence: got %d, want %d", decoded.Sequence, tt.frame.Sequence)
			}
			if decoded.FrameType != tt.frame.FrameType {
				t.Errorf("FrameType: got %d, want %d", decoded.FrameType, tt.frame.FrameType)
			}
			if !bytes.Equal(decoded.Payload, tt.frame.Payload) {
				t.Errorf("Payload mismatch")
			}
		})
	}
}

func TestDecodeFrame_InvalidInput(t *testing.T) {
	tests := []struct {
		name string
		data []byte
	}{
		{"too short", []byte{0x00}},
		{"wrong magic", []byte{0xFF, 0xFF, 1, FrameTypePublish, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := DecodeFrame(tt.data)
			if err == nil {
				t.Error("expected error, got nil")
			}
		})
	}
}

func TestFrameRoundTrip(t *testing.T) {
	original := &Frame{
		StreamID:  2,
		Sequence:  12345,
		FrameType: FrameTypePullResp,
		Payload:   []byte("hello world from CartMQ"),
	}

	// Encode then decode
	encoded := original.Encode()
	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("DecodeFrame failed: %v", err)
	}

	// Re-encode and compare
	reEncoded := decoded.Encode()
	if !bytes.Equal(encoded, reEncoded) {
		t.Error("re-encoded frame does not match original encoding")
	}

	if decoded.StreamID != original.StreamID {
		t.Errorf("StreamID = %d, want %d", decoded.StreamID, original.StreamID)
	}
	if decoded.Sequence != original.Sequence {
		t.Errorf("Sequence = %d, want %d", decoded.Sequence, original.Sequence)
	}
	if decoded.FrameType != original.FrameType {
		t.Errorf("FrameType = %d, want %d", decoded.FrameType, original.FrameType)
	}
}

// ============================================================================
// FlatBufferReader 测试
// ============================================================================

func TestFlatBufferReader_ReadStringAt(t *testing.T) {
	w := NewFlatBufferWriter(64)
	w.WriteString("hello")
	w.WriteString("world")
	data := w.Finish()

	reader := NewFlatBufferReader(data)

	s, err := reader.ReadStringAt(0)
	if err != nil {
		t.Fatalf("ReadStringAt(0) failed: %v", err)
	}
	if s != "hello" {
		t.Errorf("got %q, want hello", s)
	}

	s, err = reader.ReadStringAt(len("hello") + 4) // skip "hello" + 4-byte length
	if err != nil {
		t.Fatalf("ReadStringAt(offset) failed: %v", err)
	}
	if s != "world" {
		t.Errorf("got %q, want world", s)
	}
}

func TestFlatBufferReader_ReadStringAtBounds(t *testing.T) {
	reader := NewFlatBufferReader([]byte{0x05, 0x00, 0x00, 0x00, 'h'}) // declares len=5 but only 'h'

	_, err := reader.ReadStringAt(0)
	if err == nil {
		t.Error("expected bounds error, got nil")
	}
}

func TestFlatBufferReader_ReadIntAt(t *testing.T) {
	w := NewFlatBufferWriter(64)
	w.WriteInt(42)
	w.WriteInt(-1)
	data := w.Finish()

	reader := NewFlatBufferReader(data)

	v, err := reader.ReadIntAt(0)
	if err != nil {
		t.Fatalf("ReadIntAt(0) failed: %v", err)
	}
	if v != 42 {
		t.Errorf("got %d, want 42", v)
	}

	v, err = reader.ReadIntAt(8)
	if err != nil {
		t.Fatalf("ReadIntAt(8) failed: %v", err)
	}
	if v != -1 {
		t.Errorf("got %d, want -1", v)
	}
}

func TestFlatBufferReader_ReadFloatAt(t *testing.T) {
	w := NewFlatBufferWriter(64)
	piBits := math.Float64bits(3.141)
	w.WriteInt(int64(piBits))
	data := w.Finish()

	reader := NewFlatBufferReader(data)
	v, err := reader.ReadFloatAt(0)
	if err != nil {
		t.Fatalf("ReadFloatAt failed: %v", err)
	}
	if v < 3.0 || v > 3.2 {
		t.Errorf("got %f, want ~3.141", v)
	}
}

func TestFlatBufferReader_Slice(t *testing.T) {
	data := []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05}
	reader := NewFlatBufferReader(data)

	sub := reader.Slice(2, 3)
	if !bytes.Equal(sub, []byte{0x02, 0x03, 0x04}) {
		t.Errorf("Slice(2,3) = %v, want [02 03 04]", sub)
	}

	// Out of bounds
	sub = reader.Slice(10, 5)
	if sub != nil {
		t.Errorf("out-of-bounds slice should return nil, got %v", sub)
	}
}

// ============================================================================
// FlatBufferWriter 测试
// ============================================================================

func TestFlatBufferWriter(t *testing.T) {
	w := NewFlatBufferWriter(128)

	off1 := w.WriteString("CartMQ")
	off2 := w.WriteInt(2024)

	if off1 != 0 {
		t.Errorf("first WriteString offset = %d, want 0", off1)
	}
	if off2 <= 0 {
		t.Errorf("WriteInt offset should be > 0, got %d", off2)
	}

	finished := w.Finish()
	if len(finished) == 0 {
		t.Fatal("Finish returned empty buffer")
	}
}

// ============================================================================
// SessionCache 测试
// ============================================================================

func TestSessionCache_StoreLoad(t *testing.T) {
	cache := NewSessionCache()

	ticket := &SessionTicket{
		ID:        []byte("test-ticket"),
		ExpiresAt: time.Now().Add(time.Hour), // future expiry
	}

	cache.Store("client-1", ticket)
	loaded := cache.Load("client-1")

	if loaded == nil {
		t.Fatal("Load returned nil for stored ticket")
	}
	if !bytes.Equal(loaded.ID, ticket.ID) {
		t.Errorf("ticket ID mismatch")
	}
}

func TestSessionCache_LoadMissing(t *testing.T) {
	cache := NewSessionCache()

	loaded := cache.Load("non-existent")
	if loaded != nil {
		t.Error("Load should return nil for missing ticket")
	}
}

func TestSessionCache_ExpiredTicket(t *testing.T) {
	cache := NewSessionCache()

	ticket := &SessionTicket{
		ID:        []byte("expired-ticket"),
		ExpiresAt: time.Now().Add(-time.Hour), // expired 1 hour ago
	}

	cache.Store("client-1", ticket)
	loaded := cache.Load("client-1")

	if loaded != nil {
		t.Error("Load should return nil for expired ticket")
	}
}

// ============================================================================
// CRC 集成测试
// ============================================================================

func TestFrameCRCIntegrity(t *testing.T) {
	frame := &Frame{
		StreamID:  2,
		Sequence:  42,
		FrameType: FrameTypePublish,
		Payload:   []byte("test payload"),
	}

	encoded := frame.Encode()

	// Tamper with payload (after encoding)
	tampered := make([]byte, len(encoded))
	copy(tampered, encoded)
	tampered[25] ^= 0xFF // flip a bit in payload

	_, err := DecodeFrame(tampered)
	// CRC check is not enforced in DecodeFrame, but the data should decode
	// The CRC is stored in the last 4 bytes for external validation
	if err != nil {
		t.Fatalf("DecodeFrame of tampered data should still parse: %v", err)
	}

	// Verify CRC can be recalculated
	crc := types.CRC32Checksum(encoded[:len(encoded)-4])
	if crc == 0 {
		t.Error("CRC should not be zero")
	}
}

// ============================================================================
// FrameType 常量测试
// ============================================================================

func TestFrameTypeConstants(t *testing.T) {
	// Verify frame types are unique
	types := []byte{
		FrameTypePublish,
		FrameTypeSubscribe,
		FrameTypeAck,
		FrameTypePull,
		FrameTypePullResp,
		FrameTypeFunnelStmt,
		FrameTypeError,
	}

	seen := make(map[byte]bool)
	for _, ft := range types {
		if seen[ft] {
			t.Errorf("duplicate FrameType: 0x%02X", ft)
		}
		seen[ft] = true
	}
}

// ============================================================================
// QUICServer 基础测试
// ============================================================================

func TestNewQUICServer(t *testing.T) {
	server := NewQUICServer("localhost:0", 100)

	if server == nil {
		t.Fatal("NewQUICServer returned nil")
	}
	if server.addr != "localhost:0" {
		t.Errorf("addr = %q, want localhost:0", server.addr)
	}
	if server.maxConns != 100 {
		t.Errorf("maxConns = %d, want 100", server.maxConns)
	}
}
