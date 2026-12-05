// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linuxfoundation/lfx-v1-sync-helper/internal/deadletter"
)

var errKVTimeout = errors.New("nats: timeout")

// writeErrKV fails every Create and Update with a transient error.
type writeErrKV struct{ *fakeKV }

func (f writeErrKV) Create(context.Context, string, []byte, ...jetstream.KVCreateOpt) (uint64, error) {
	return 0, errKVTimeout
}

func (f writeErrKV) Update(context.Context, string, []byte, uint64) (uint64, error) {
	return 0, errKVTimeout
}

func walUpsertEvent() *WALEvent {
	return &WALEvent{
		Schema: "salesforce", Table: "Account", Action: "UPDATE",
		Data:       map[string]interface{}{"sfid": "001000000000001AAA", "lastmodifieddate": "2026-11-19T12:00:00Z"},
		CommitTime: "2026-11-19T12:00:00Z",
	}
}

func walDeleteEvent() *WALEvent {
	return &WALEvent{
		Schema: "salesforce", Table: "Account", Action: "DELETE",
		DataOld:    map[string]interface{}{"sfid": "001000000000001AAA"},
		CommitTime: "2026-11-19T12:00:00Z",
	}
}

func dynamoUpsertEvent() *DynamoDBStreamEvent {
	return &DynamoDBStreamEvent{
		EventName: "INSERT", TableName: "itx-poll",
		ApproximateCreationTime: time.Date(2026, 11, 19, 12, 0, 0, 0, time.UTC),
		Keys:                    map[string]interface{}{"id": "p-1"},
		NewImage:                map[string]interface{}{"id": "p-1"},
	}
}

// requireTransientRetry checks that a storage failure asked for a retry and
// recorded its cause for the dead-letter record, without a permanent flag.
func requireTransientRetry(t *testing.T, name string, retry bool, flag *deadLetterFlag) {
	t.Helper()
	if !retry {
		t.Fatalf("%s: a KV storage failure must retry, not ACK", name)
	}
	if flag.reason != "" {
		t.Fatalf("%s: a KV storage failure must not be flagged permanent (%q)", name, flag.reason)
	}
	if flag.transientCause == nil || !strings.Contains(flag.transientCause.Error(), "nats: timeout") {
		t.Fatalf("%s: transient cause = %v, want the KV error", name, flag.transientCause)
	}
}

func TestWALAndDynamoDBStorageFailuresRetry(t *testing.T) {
	cases := []struct {
		name string
		kv   func(*fakeKV) jetstream.KeyValue
		run  func(context.Context) bool
	}{
		{"wal upsert read", func(f *fakeKV) jetstream.KeyValue { return getErrKV{f} }, func(ctx context.Context) bool { return handleWALUpsert(ctx, walUpsertEvent()) }},
		{"wal upsert write", func(f *fakeKV) jetstream.KeyValue { return writeErrKV{f} }, func(ctx context.Context) bool { return handleWALUpsert(ctx, walUpsertEvent()) }},
		{"wal delete read", func(f *fakeKV) jetstream.KeyValue { return getErrKV{f} }, func(ctx context.Context) bool { return handleWALDelete(ctx, walDeleteEvent()) }},
		{"dynamodb upsert read", func(f *fakeKV) jetstream.KeyValue { return getErrKV{f} }, func(ctx context.Context) bool { return handleDynamoDBUpsert(ctx, dynamoUpsertEvent()) }},
		{"dynamodb upsert write", func(f *fakeKV) jetstream.KeyValue { return writeErrKV{f} }, func(ctx context.Context) bool { return handleDynamoDBUpsert(ctx, dynamoUpsertEvent()) }},
		{"dynamodb remove read", func(f *fakeKV) jetstream.KeyValue { return getErrKV{f} }, func(ctx context.Context) bool { return handleDynamoDBRemove(ctx, keysOnlyRemove()) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := withFakeV1KV(t, false)
			v1KV = tc.kv(fake)
			ctx, flag := withDeadLetterFlag(context.Background())
			requireTransientRetry(t, tc.name, tc.run(ctx), flag)
		})
	}
}

// A WAL delete whose stored entry exists but cannot be written retries too.
func TestWALDeleteWriteFailureRetries(t *testing.T) {
	fake := withFakeV1KV(t, false)
	raw, _ := json.Marshal(map[string]interface{}{"sfid": "001000000000001AAA"})
	if _, err := fake.Create(context.Background(), "salesforce-Account.001000000000001AAA", raw); err != nil {
		t.Fatal(err)
	}
	v1KV = writeErrKV{fake}
	ctx, flag := withDeadLetterFlag(context.Background())
	requireTransientRetry(t, "wal delete write", handleWALDelete(ctx, walDeleteEvent()), flag)
}

// A stored DynamoDB entry that cannot be decoded is a permanent failure.
func TestDynamoDBUpsertUndecodableStoredValueIsPermanent(t *testing.T) {
	fake := withFakeV1KV(t, false)
	if _, err := fake.Create(context.Background(), "itx-poll.p-1", []byte{0xc1}); err != nil {
		t.Fatal(err)
	}
	ctx, flag := withDeadLetterFlag(context.Background())
	if handleDynamoDBUpsert(ctx, dynamoUpsertEvent()) {
		t.Fatal("an undecodable stored value must not retry")
	}
	if out := flag.outcome(false); out.kind != outcomePermanent || out.reason != "undecodable_stored_value" {
		t.Fatalf("outcome = %+v, want an undecodable_stored_value dead letter", out)
	}
}

// On the last delivery a WAL message whose KV read keeps failing is
// dead-lettered as exhausted, and the record carries the KV error.
func TestWALStorageFailureExhaustedDeadLetterCarriesError(t *testing.T) {
	dlq := useFakeDLQ(t)
	fake := withFakeV1KV(t, false)
	v1KV = getErrKV{fake}
	data, _ := json.Marshal(walUpsertEvent())

	early := &fakeMsg{subject: "wal_listener.example", data: data, deliveries: 1, streamSeq: 4}
	walIngestHandler(early)
	if !early.nacked || early.acked || len(dlq.published()) != 0 {
		t.Fatalf("first delivery: nacked=%v acked=%v records=%d, want a NAK", early.nacked, early.acked, len(dlq.published()))
	}

	last := &fakeMsg{subject: "wal_listener.example", data: data, deliveries: jsMaxDeliver, streamSeq: 4}
	walIngestHandler(last)
	recs := dlq.published()
	if last.acked || last.termReason != "retries_exhausted" || len(recs) != 1 {
		t.Fatalf("last delivery: acked=%v term=%q records=%d, want an exhausted dead letter", last.acked, last.termReason, len(recs))
	}
	if got := recs[0].Header.Get(deadletter.HeaderClass); got != string(deadletter.ClassExhausted) {
		t.Fatalf("class = %q", got)
	}
	if got := recs[0].Header.Get(deadletter.HeaderError); !strings.Contains(got, "nats: timeout") {
		t.Fatalf("%s = %q, want the KV error", deadletter.HeaderError, got)
	}
}

func TestDeadLetterFlagRecordsTransientCause(t *testing.T) {
	ctx, flag := withDeadLetterFlag(t.Context())
	if !retryTransient(ctx, errors.New("first")) || !retryTransient(ctx, errKVTimeout) {
		t.Fatal("retryTransient must return true")
	}
	if out := flag.outcome(true); out.kind != outcomeRetry || !errors.Is(out.cause, errKVTimeout) {
		t.Fatalf("outcome = %+v, want a retry carrying the latest cause", out)
	}
	// No flag in the context, and a nil flag: no panic.
	noteTransientFailure(t.Context(), errKVTimeout)
	var nilFlag *deadLetterFlag
	if out := nilFlag.outcome(true); out.kind != outcomeRetry || out.cause != nil {
		t.Fatalf("nil flag outcome = %+v", out)
	}
}
