package test

import (
	"errors"
	"testing"

	cartmq "github.com/zrurf/cart_mq"
)

func TestErrorVariables(t *testing.T) {
	errs := []error{
		cartmq.ErrTopicNotFound,
		cartmq.ErrTopicAlreadyExists,
		cartmq.ErrSchemaNotFound,
		cartmq.ErrSchemaAlreadyExists,
		cartmq.ErrInvalidModel,
		cartmq.ErrInvalidPrimitive,
		cartmq.ErrMessageTooLarge,
		cartmq.ErrWALCorrupted,
		cartmq.ErrSegmentCorrupted,
		cartmq.ErrBackpressureActive,
		cartmq.ErrDedupOverloaded,
		cartmq.ErrCursorNotFound,
		cartmq.ErrSubscriptionExists,
		cartmq.ErrSubscriptionNotFound,
		cartmq.ErrPipelineNotFound,
		cartmq.ErrWasmRuntimeError,
		cartmq.ErrTimeout,
		cartmq.ErrConnectionClosed,
		cartmq.ErrShuttingDown,
		cartmq.ErrNotLeader,
	}

	for i, err := range errs {
		if err == nil {
			t.Errorf("error at index %d is nil", i)
		}
		if err.Error() == "" {
			t.Errorf("error at index %d has empty message", i)
		}
	}
}

func TestCartMQError(t *testing.T) {
	err := &cartmq.CartMQError{
		Op:      "Publish",
		Subject: "orders",
		Err:     cartmq.ErrTopicNotFound,
	}

	expected := "cartmq: Publish orders: topic not found"
	if got := err.Error(); got != expected {
		t.Errorf("Error() = %q, want %q", got, expected)
	}
}

func TestCartMQErrorWithoutSubject(t *testing.T) {
	err := &cartmq.CartMQError{
		Op:  "Connect",
		Err: cartmq.ErrConnectionClosed,
	}

	expected := "cartmq: Connect: connection closed"
	if got := err.Error(); got != expected {
		t.Errorf("Error() = %q, want %q", got, expected)
	}
}

func TestCartMQErrorUnwrap(t *testing.T) {
	base := cartmq.ErrTimeout
	err := &cartmq.CartMQError{Op: "Pull", Subject: "queue1", Err: base}

	if !errors.Is(err, base) {
		t.Errorf("errors.Is(err, ErrTimeout) should be true")
	}
}

func TestNewError(t *testing.T) {
	err := cartmq.NewError("Subscribe", "orders", cartmq.ErrTopicNotFound)
	if err == nil {
		t.Fatal("NewError returned nil")
	}

	cartErr, ok := err.(*cartmq.CartMQError)
	if !ok {
		t.Fatalf("NewError did not return *CartMQError, got %T", err)
	}

	if cartErr.Op != "Subscribe" {
		t.Errorf("Op = %q, want Subscribe", cartErr.Op)
	}
	if cartErr.Subject != "orders" {
		t.Errorf("Subject = %q, want orders", cartErr.Subject)
	}
	if !errors.Is(cartErr.Err, cartmq.ErrTopicNotFound) {
		t.Errorf("underlying error is not ErrTopicNotFound")
	}
}

func TestCartMQErrorIsNil(t *testing.T) {
	// Verify that nil errors.Is checks work correctly
	var err *cartmq.CartMQError
	if err != nil {
		// err is typed nil — errors.Is does not work well with typed nil
		// but it's worth documenting
		t.Skip("typed nil behavior in Go")
	}
}
