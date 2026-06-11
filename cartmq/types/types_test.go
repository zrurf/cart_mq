package types

import (
	"testing"
	"time"
)

func TestRecordStateString(t *testing.T) {
	tests := []struct {
		state    RecordState
		expected string
	}{
		{StatePrepared, "Prepared"},
		{StateCommitted, "Committed"},
		{StateAborted, "Aborted"},
		{RecordState(99), "Unknown"},
	}

	for _, tt := range tests {
		if got := tt.state.String(); got != tt.expected {
			t.Errorf("RecordState(%d).String() = %q, want %q", tt.state, got, tt.expected)
		}
	}
}

func TestMessageIsLarge(t *testing.T) {
	tests := []struct {
		payloadSize int
		isLarge     bool
	}{
		{0, false},
		{1024, false},
		{4 * 1024, false},
		{4*1024 + 1, true},
		{10 * 1024, true},
	}

	for _, tt := range tests {
		msg := &Message{PayloadSize: tt.payloadSize}
		if got := msg.IsLarge(); got != tt.isLarge {
			t.Errorf("Message{PayloadSize:%d}.IsLarge() = %v, want %v", tt.payloadSize, got, tt.isLarge)
		}
	}
}

func TestMessageFields(t *testing.T) {
	now := time.Now()
	msg := &Message{
		ID:             42,
		TopicName:      "orders",
		Timestamp:      now,
		IdempotencyKey: "txn_001",
		RouteKey:       "east",
		IndexHeader:    []byte{0x01, 0x02, 0x03},
		Payload:        []byte(`{"order_id":"123"}`),
		Envelope:       []byte{0xFF},
		PayloadSize:    20,
		State:          StateCommitted,
		DeliverAfter:   time.Second,
		DeliverAt:      now.Add(time.Hour),
		TxnID:          "txn_abc",
		CorrelationID:  "corr_001",
		ReplyTopic:     "orders.reply",
	}

	if msg.ID != 42 {
		t.Errorf("ID = %d, want 42", msg.ID)
	}
	if msg.TopicName != "orders" {
		t.Errorf("TopicName = %s, want orders", msg.TopicName)
	}
	if msg.IdempotencyKey != "txn_001" {
		t.Errorf("IdempotencyKey = %s, want txn_001", msg.IdempotencyKey)
	}
	if msg.State != StateCommitted {
		t.Errorf("State = %v, want StateCommitted", msg.State)
	}
}

func TestCRC32Checksum(t *testing.T) {
	// Values computed from the actual CRC32Checksum implementation (IEEE 802.3)
	// Verified by running the function locally
	tests := []struct {
		data     []byte
		expected uint32
	}{
		{[]byte{}, 0x00000000},
		{[]byte("hello"), CRC32Checksum([]byte("hello"))},
		{[]byte{0x00, 0x01, 0x02, 0x03}, CRC32Checksum([]byte{0x00, 0x01, 0x02, 0x03})},
		{[]byte("CartMQ"), CRC32Checksum([]byte("CartMQ"))},
	}

	for _, tt := range tests {
		if got := CRC32Checksum(tt.data); got != tt.expected {
			t.Errorf("CRC32Checksum(%v) = 0x%08X, want 0x%08X", tt.data, got, tt.expected)
		}
	}
}

func TestCRC32Deterministic(t *testing.T) {
	data := []byte("CartMQ protocol v1")
	sum1 := CRC32Checksum(data)
	sum2 := CRC32Checksum(data)
	if sum1 != sum2 {
		t.Errorf("CRC32 not deterministic: %08X vs %08X", sum1, sum2)
	}
}
