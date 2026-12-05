// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/linuxfoundation/lfx-v1-sync-helper/internal/deadletter"
)

// fakeDLQ records dead-letter publishes. errs are returned by successive
// publishes (nil once exhausted).
type fakeDLQ struct {
	mu   sync.Mutex
	msgs []*nats.Msg
	errs []error
}

func (f *fakeDLQ) PublishMsg(_ context.Context, msg *nats.Msg, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.errs) > 0 {
		err := f.errs[0]
		f.errs = f.errs[1:]
		if err != nil {
			return nil, err
		}
	}
	cp := nats.NewMsg(msg.Subject)
	cp.Data = append([]byte(nil), msg.Data...)
	for k, v := range msg.Header {
		cp.Header[k] = append([]string(nil), v...)
	}
	f.msgs = append(f.msgs, cp)
	return &jetstream.PubAck{Stream: deadletter.StreamName, Sequence: uint64(len(f.msgs))}, nil
}

func (f *fakeDLQ) published() []*nats.Msg {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*nats.Msg(nil), f.msgs...)
}

// useFakeDLQ installs a fakeDLQ as the dead-letter publisher for one test.
func useFakeDLQ(t *testing.T, errs ...error) *fakeDLQ {
	t.Helper()
	f := &fakeDLQ{errs: errs}
	orig := deadLetterPublisher
	deadLetterPublisher = f
	t.Cleanup(func() { deadLetterPublisher = orig })
	return f
}

func TestJSRetryDelay(t *testing.T) {
	for _, tc := range []struct {
		delivered uint64
		want      time.Duration
	}{{0, 2 * time.Second}, {1, 2 * time.Second}, {2, 10 * time.Second}, {5, 10 * time.Second}} {
		if got := jsRetryDelay(tc.delivered); got != tc.want {
			t.Errorf("jsRetryDelay(%d) = %v, want %v", tc.delivered, got, tc.want)
		}
	}
}

func TestFinishMsg(t *testing.T) {
	cause := errors.New("synthetic failure")
	for _, tc := range []struct {
		name       string
		outcome    msgOutcome
		deliveries uint64
		dlqErrs    []error
		wantAck    bool
		wantNak    time.Duration // 0 = no NAK
		wantTerm   string        // "" = no Term
		wantClass  deadletter.Class
		wantDLQ    int
		omitted    bool
	}{
		{name: "ack", outcome: ackOutcome(), deliveries: 1, wantAck: true},
		{name: "retry first delivery", outcome: retryOutcome(cause), deliveries: 1, wantNak: 2 * time.Second},
		{name: "retry second delivery", outcome: retryOutcome(cause), deliveries: 2, wantNak: 10 * time.Second},
		{name: "retry delay override", outcome: retryAfterOutcome(70*time.Second, cause), deliveries: 2, wantNak: 70 * time.Second},
		{name: "retry last delivery dead-letters", outcome: retryOutcome(cause), deliveries: 3,
			wantTerm: "retries_exhausted", wantClass: deadletter.ClassExhausted, wantDLQ: 1},
		{name: "permanent dead-letters on first delivery", outcome: permanentOutcome("invalid_key", cause), deliveries: 1,
			wantTerm: "invalid_key", wantClass: deadletter.ClassPermanent, wantDLQ: 1},
		{name: "dead-letter publish failure with deliveries left NAKs", outcome: permanentOutcome("invalid_key", cause), deliveries: 1,
			dlqErrs: []error{nats.ErrTimeout}, wantNak: 2 * time.Second},
		{name: "dead-letter publish failure on last delivery terminates", outcome: retryOutcome(cause), deliveries: 3,
			dlqErrs: []error{nats.ErrTimeout}, wantTerm: "retries_exhausted"},
		{name: "oversized payload is retried without the body", outcome: permanentOutcome("undecodable_payload", cause), deliveries: 1,
			dlqErrs: []error{nats.ErrMaxPayload}, wantTerm: "undecodable_payload", wantClass: deadletter.ClassPermanent, wantDLQ: 1, omitted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dlq := useFakeDLQ(t, tc.dlqErrs...)
			msg := &fakeMsg{
				subject: "wal_listener.example", data: []byte(`{"x":1}`), deliveries: tc.deliveries, streamSeq: 42,
				headers: nats.Header{"KV-Operation": []string{"PUT"}, "Nats-Rollup": []string{"sub"}, "Nats-Msg-Id": []string{"orig"}},
			}
			finishMsg(t.Context(), msg, deadletter.SourceWAL, tc.outcome)

			if msg.acked != tc.wantAck {
				t.Errorf("acked = %v, want %v", msg.acked, tc.wantAck)
			}
			if (tc.wantNak != 0) != msg.nacked || msg.nakDelay != tc.wantNak {
				t.Errorf("nacked = %v delay %v, want delay %v", msg.nacked, msg.nakDelay, tc.wantNak)
			}
			if (tc.wantTerm != "") != msg.termed || msg.termReason != tc.wantTerm {
				t.Errorf("termed = %v reason %q, want %q", msg.termed, msg.termReason, tc.wantTerm)
			}
			got := dlq.published()
			if len(got) != tc.wantDLQ {
				t.Fatalf("dead-letter records = %d, want %d", len(got), tc.wantDLQ)
			}
			if tc.wantDLQ == 0 {
				return
			}
			rec := got[0]
			if rec.Subject != "dlq.v1_sync_helper.wal" {
				t.Errorf("subject = %q", rec.Subject)
			}
			wantHeaders := map[string]string{
				deadletter.HeaderSubject:    "wal_listener.example",
				deadletter.HeaderStream:     "test_stream",
				deadletter.HeaderConsumer:   "test-consumer",
				deadletter.HeaderStreamSeq:  "42",
				deadletter.HeaderClass:      string(tc.wantClass),
				deadletter.HeaderReason:     tc.wantTerm,
				deadletter.HeaderError:      "synthetic failure",
				nats.MsgIdHdr:               "test_stream:42",
				"KV-Operation":              "PUT",
				deadletter.HeaderDeliveries: "",
			}
			wantHeaders[deadletter.HeaderDeliveries] = map[uint64]string{1: "1", 3: "3"}[tc.deliveries]
			for k, v := range wantHeaders {
				if rec.Header.Get(k) != v {
					t.Errorf("header %s = %q, want %q", k, rec.Header.Get(k), v)
				}
			}
			if rec.Header.Get("Nats-Rollup") != "" {
				t.Error("JetStream directive headers must not be copied")
			}
			if rec.Header.Get(deadletter.HeaderTime) == "" {
				t.Error("missing time header")
			}
			if tc.omitted {
				if len(rec.Data) != 0 || rec.Header.Get(deadletter.HeaderPayloadOmitted) != "true" {
					t.Errorf("oversized retry must omit the body: data=%q omitted=%q", rec.Data, rec.Header.Get(deadletter.HeaderPayloadOmitted))
				}
			} else if string(rec.Data) != `{"x":1}` {
				t.Errorf("data = %q, want the original payload", rec.Data)
			}
		})
	}
}

func TestFinishMsgWithoutMetadataDeadLetters(t *testing.T) {
	dlq := useFakeDLQ(t)
	msg := &fakeMsg{subject: "wal_listener.example", data: []byte(`{"x":1}`), noMetadata: true}
	finishMsg(t.Context(), msg, deadletter.SourceWAL, retryOutcome(errors.New("synthetic failure")))
	if msg.nacked || msg.termReason != "retries_exhausted" {
		t.Fatalf("nacked=%v term=%q: an unknown delivery count must be treated as the last delivery", msg.nacked, msg.termReason)
	}
	got := dlq.published()
	if len(got) != 1 || got[0].Header.Get(deadletter.HeaderClass) != string(deadletter.ClassExhausted) {
		t.Fatalf("dead-letter records = %+v, want one exhausted record", got)
	}

	ack := &fakeMsg{subject: "wal_listener.example", noMetadata: true}
	finishMsg(t.Context(), ack, deadletter.SourceWAL, ackOutcome())
	if !ack.acked || ack.termed {
		t.Fatal("a success without metadata must still ACK")
	}
}

func TestFinishMsgWithoutPublisher(t *testing.T) {
	orig := deadLetterPublisher
	deadLetterPublisher = nil
	t.Cleanup(func() { deadLetterPublisher = orig })

	msg := &fakeMsg{subject: "x", deliveries: 1}
	finishMsg(t.Context(), msg, deadletter.SourceKV, permanentOutcome("invalid_key", nil))
	if msg.acked || !msg.nacked || msg.termed {
		t.Fatalf("an unconfigured publisher must NAK while deliveries remain: %+v", msg)
	}
}

func TestDeadLetterFlag(t *testing.T) {
	ctx, flag := withDeadLetterFlag(t.Context())
	if out := flag.outcome(false); out.kind != outcomeAck {
		t.Fatal("unflagged success must ACK")
	}
	flagPermanentFailure(ctx, "first", errors.New("a"))
	flagPermanentFailure(ctx, "second", errors.New("b"))
	if out := flag.outcome(false); out.kind != outcomePermanent || out.reason != "first" {
		t.Fatalf("outcome = %+v, want the first permanent flag", out)
	}
	if out := flag.outcome(true); out.kind != outcomeRetry {
		t.Fatal("a retry must take precedence over the flag")
	}
	// No flag in the context: a no-op, not a panic.
	flagPermanentFailure(t.Context(), "ignored", nil)
}

func TestWALIngestHandlerDeadLettersUndecodable(t *testing.T) {
	dlq := useFakeDLQ(t)
	msg := &fakeMsg{subject: "wal_listener.example", data: []byte("not json"), deliveries: 1, streamSeq: 9}
	walIngestHandler(msg)
	if msg.acked || msg.termReason != "undecodable_payload" {
		t.Fatalf("acked=%v term=%q, want dead-letter + Term", msg.acked, msg.termReason)
	}
	if recs := dlq.published(); len(recs) != 1 || recs[0].Subject != "dlq.v1_sync_helper.wal" || string(recs[0].Data) != "not json" {
		t.Fatalf("dead-letter records = %v", recs)
	}
}

func TestWALIngestHandlerDeadLettersInvalidEvent(t *testing.T) {
	dlq := useFakeDLQ(t)
	msg := &fakeMsg{subject: "wal_listener.example", data: []byte(`{}`), deliveries: 1, streamSeq: 9}
	walIngestHandler(msg)
	if msg.termReason != "invalid_event" || len(dlq.published()) != 1 {
		t.Fatalf("term=%q records=%d, want an invalid_event dead letter", msg.termReason, len(dlq.published()))
	}
}

func TestDynamoDBIngestHandlerDeadLettersUndecodable(t *testing.T) {
	dlq := useFakeDLQ(t)
	msg := &fakeMsg{subject: "dynamodb_streams.table", data: []byte("{"), deliveries: 1, streamSeq: 3}
	dynamodbIngestHandler(msg)
	if msg.acked || msg.termReason != "undecodable_payload" {
		t.Fatalf("acked=%v term=%q, want dead-letter + Term", msg.acked, msg.termReason)
	}
	if recs := dlq.published(); len(recs) != 1 || recs[0].Subject != "dlq.v1_sync_helper.dynamodb" {
		t.Fatalf("dead-letter records = %v", recs)
	}
}

func TestDynamoDBIngestHandlerDeadLettersInvalidKey(t *testing.T) {
	dlq := useFakeDLQ(t)
	origKV := v1KV
	v1KV = &panicKV{t: t}
	t.Cleanup(func() { v1KV = origKV })
	data := []byte(`{"table_name":"t","event_name":"INSERT","keys":{"id":"` + hugeKeyPart + `"},"new_image":{"id":"x"}}`)
	msg := &fakeMsg{subject: "dynamodb_streams.t", data: data, deliveries: 1, streamSeq: 3}
	dynamodbIngestHandler(msg)
	if msg.acked || msg.termReason != "invalid_key" || len(dlq.published()) != 1 {
		t.Fatalf("acked=%v term=%q records=%d, want an invalid_key dead letter", msg.acked, msg.termReason, len(dlq.published()))
	}
}

func TestKVMessageHandlerDeadLettersUndecodableValue(t *testing.T) {
	dlq := useFakeDLQ(t)
	msg := &fakeMsg{subject: "$KV.v1-objects.salesforce-project__c.a0A000000000001AAA", data: []byte{0xc1}, deliveries: 1, streamSeq: 5}
	kvMessageHandler(msg)
	if msg.acked || msg.termReason != "undecodable_payload" {
		t.Fatalf("acked=%v term=%q, want dead-letter + Term", msg.acked, msg.termReason)
	}
	if recs := dlq.published(); len(recs) != 1 || recs[0].Subject != "dlq.v1_sync_helper.kv" {
		t.Fatalf("dead-letter records = %v", recs)
	}
}

// Against a real broker: a message that fails every delivery is written to
// the dead-letter stream exactly once, terminated, and not redelivered.
func TestCommitteeEventsExhaustedRetriesAreDeadLettered(t *testing.T) {
	origDelays := jsRetryDelays
	jsRetryDelays = [2]time.Duration{10 * time.Millisecond, 10 * time.Millisecond}
	t.Cleanup(func() { jsRetryDelays = origDelays })

	url := startCommitteeEventsTestBroker(t)
	js := connectCommitteeEventsTestClient(t, url)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: committeeEventsStreamName, Subjects: []string{"lfx.committee.>"}, Storage: jetstream.MemoryStorage,
	}); err != nil {
		t.Fatal(err)
	}
	if err := deadletter.EnsureStream(ctx, js); err != nil {
		t.Fatal(err)
	}
	// EnsureStream leaves an existing stream alone.
	if err := deadletter.EnsureStream(ctx, js); err != nil {
		t.Fatal(err)
	}
	orig := deadLetterPublisher
	deadLetterPublisher = js
	t.Cleanup(func() { deadLetterPublisher = orig })

	consumer, err := js.CreateOrUpdateConsumer(ctx, committeeEventsStreamName, committeeEventsConsumerConfig())
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	attempts := 0
	handler := newCommitteeEventsIngestHandler(func(context.Context, string, []byte) error {
		mu.Lock()
		attempts++
		mu.Unlock()
		return errors.New("synthetic v1 outage")
	}, okProc, okProc)
	cc, err := consumeCommitteeEvents(consumer, handler)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Stop()

	if _, err := js.Publish(ctx, "lfx.committee.created", []byte(`{"object_id":"00000000-0000-4000-8000-0000000000c1"}`)); err != nil {
		t.Fatal(err)
	}

	dlqStream, err := js.Stream(ctx, deadletter.StreamName)
	if err != nil {
		t.Fatal(err)
	}
	var rec *jetstream.RawStreamMsg
	for rec == nil {
		if ctx.Err() != nil {
			t.Fatal("no dead-letter record was written")
		}
		if m, err := dlqStream.GetLastMsgForSubject(ctx, deadletter.Subject(deadletter.SourceCommitteeEvents)); err == nil {
			rec = m
		} else {
			time.Sleep(20 * time.Millisecond)
		}
	}
	// Leave time for any (incorrect) further redelivery.
	time.Sleep(300 * time.Millisecond)

	mu.Lock()
	gotAttempts := attempts
	mu.Unlock()
	if gotAttempts != jsMaxDeliver {
		t.Fatalf("attempts = %d, want %d", gotAttempts, jsMaxDeliver)
	}
	info, err := dlqStream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.State.Msgs != 1 {
		t.Fatalf("dead-letter records = %d, want 1", info.State.Msgs)
	}
	for k, want := range map[string]string{
		deadletter.HeaderSubject:    "lfx.committee.created",
		deadletter.HeaderStream:     committeeEventsStreamName,
		deadletter.HeaderConsumer:   committeeEventsConsumerName,
		deadletter.HeaderStreamSeq:  "1",
		deadletter.HeaderDeliveries: "3",
		deadletter.HeaderClass:      string(deadletter.ClassExhausted),
		deadletter.HeaderReason:     "retries_exhausted",
		deadletter.HeaderError:      "synthetic v1 outage",
	} {
		if got := rec.Header.Get(k); got != want {
			t.Errorf("header %s = %q, want %q", k, got, want)
		}
	}
	ci, err := consumer.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if ci.NumAckPending != 0 || ci.NumRedelivered != 0 {
		t.Fatalf("consumer still holds the message: ack_pending=%d redelivered=%d", ci.NumAckPending, ci.NumRedelivered)
	}
}

func TestRetryOrFlagPermanent(t *testing.T) {
	ctx, flag := withDeadLetterFlag(t.Context())
	if !retryOrFlagPermanent(ctx, "project_sync_failed", wrapTransientStoreErr(errors.New("store outage"))) {
		t.Fatal("a transient store error must retry")
	}
	if flag.reason != "" {
		t.Fatal("a transient store error must not flag a permanent failure")
	}
	if retryOrFlagPermanent(ctx, "project_sync_failed", errors.New("v2 rejected the payload")) {
		t.Fatal("a non-transient error must not retry")
	}
	if out := flag.outcome(false); out.kind != outcomePermanent || out.reason != "project_sync_failed" {
		t.Fatalf("outcome = %+v, want a project_sync_failed dead letter", out)
	}
}
