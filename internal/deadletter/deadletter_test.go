// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package deadletter

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func TestSubject(t *testing.T) {
	if got := Subject(SourceKV); got != "dlq.v1_sync_helper.kv" {
		t.Fatalf("Subject(kv) = %q", got)
	}
	cfg := StreamConfig()
	if cfg.Name != "dlq_v1_sync_helper" || len(cfg.Subjects) != 1 || cfg.Subjects[0] != "dlq.v1_sync_helper.>" {
		t.Fatalf("stream config = %+v", cfg)
	}
}

func TestIsMessageTooLarge(t *testing.T) {
	for _, err := range []error{nats.ErrMaxPayload, fmt.Errorf("wrapped: %w", nats.ErrMaxPayload), &jetstream.APIError{ErrorCode: 10054}} {
		if !IsMessageTooLarge(err) {
			t.Errorf("%v should be too large", err)
		}
	}
	for _, err := range []error{nil, nats.ErrTimeout, &jetstream.APIError{ErrorCode: jetstream.JSErrCodeStreamNotFound}} {
		if IsMessageTooLarge(err) {
			t.Errorf("%v should not be too large", err)
		}
	}
}

func TestTruncateError(t *testing.T) {
	if TruncateError(nil) != "" {
		t.Fatal("nil error must be empty")
	}
	long := errors.New(strings.Repeat("x", MaxErrorLen+10))
	if got := TruncateError(long); len(got) != MaxErrorLen {
		t.Fatalf("len = %d, want %d", len(got), MaxErrorLen)
	}
}
