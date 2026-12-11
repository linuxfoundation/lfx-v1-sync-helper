// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func init() {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
}

// fakeMsg is a test double for jetstream.Msg that records whether Ack or Nak was called.
type fakeMsg struct {
	subject    string
	data       []byte
	acked      bool
	nacked     bool
	ackCalls   int
	nakCalls   int
	nakDelay   time.Duration
	deliveries uint64
	headers    nats.Header
	streamSeq  uint64
	termed     bool
	termCalls  int
	termReason string
	// noMetadata makes Metadata fail, as for a message not delivered by
	// JetStream.
	noMetadata bool
}

func (m *fakeMsg) Subject() string      { return m.subject }
func (m *fakeMsg) Data() []byte         { return m.data }
func (m *fakeMsg) Headers() nats.Header { return m.headers }
func (m *fakeMsg) Reply() string        { return "" }
func (m *fakeMsg) Metadata() (*jetstream.MsgMetadata, error) {
	if m.noMetadata {
		return nil, jetstream.ErrNotJSMessage
	}
	deliveries := m.deliveries
	if deliveries == 0 {
		deliveries = 1 // an unset count is the first delivery
	}
	return &jetstream.MsgMetadata{
		NumDelivered: deliveries,
		Stream:       "test_stream",
		Consumer:     "test-consumer",
		Sequence:     jetstream.SequencePair{Stream: m.streamSeq, Consumer: deliveries},
	}, nil
}
func (m *fakeMsg) Ack() error {
	m.acked = true
	m.ackCalls++
	return nil
}
func (m *fakeMsg) DoubleAck(context.Context) error { return m.Ack() }
func (m *fakeMsg) Nak() error {
	m.nacked = true
	m.nakCalls++
	return nil
}
func (m *fakeMsg) NakWithDelay(delay time.Duration) error { m.nakDelay = delay; return m.Nak() }
func (m *fakeMsg) InProgress() error                      { return nil }
func (m *fakeMsg) Term() error                            { return m.TermWithReason("") }
func (m *fakeMsg) TermWithReason(reason string) error {
	m.termed = true
	m.termCalls++
	m.termReason = reason
	return nil
}

// errProc is a committeeEventProcessor that always returns a transient error.
func errProc(_ context.Context, _ string, _ []byte) error {
	return errors.New("transient V1 API failure")
}

// okProc is a committeeEventProcessor that always returns nil (success or permanent skip).
func okProc(_ context.Context, _ string, _ []byte) error {
	return nil
}

func TestCommitteeEventsConsumerConfig(t *testing.T) {
	origCfg := cfg
	t.Cleanup(func() { cfg = origCfg })
	cfg = &Config{}
	config := committeeEventsConsumerConfig()
	if config.Name != "v1-sync-helper-committee-events-consumer" || config.Durable != config.Name {
		t.Fatal("existing durable consumer identity must not change")
	}
	if config.AckWait != 90*time.Second || config.AckWait <= committeeEventsProcessingTimeout {
		t.Fatalf("AckWait = %v, want 90s and greater than the processing deadline", config.AckWait)
	}
	if config.DeliverPolicy != jetstream.DeliverNewPolicy || config.AckPolicy != jetstream.AckExplicitPolicy || config.MaxDeliver != 3 || config.MaxAckPending != 100 {
		t.Fatal("delivery, acknowledgement and retry policies must remain unchanged")
	}
	if config.MaxDeliver != jsMaxDeliver {
		t.Fatal("MaxDeliver must equal jsMaxDeliver, which finishMsg's exhaustion check uses")
	}
	wantSubjects := []string{"lfx.committee.>", "lfx.committee_member.>", "lfx.committee_settings.>"}
	if !reflect.DeepEqual(config.FilterSubjects, wantSubjects) {
		t.Fatalf("FilterSubjects = %v, want %v", config.FilterSubjects, wantSubjects)
	}
	cfg = &Config{CommitteeReviewSyncEnabled: true}
	wantSubjects = append(wantSubjects, "lfx.committee-api.committee_review.recorded")
	if got := committeeEventsConsumerConfig().FilterSubjects; !reflect.DeepEqual(got, wantSubjects) {
		t.Fatalf("FilterSubjects with the review bridge enabled = %v, want %v", got, wantSubjects)
	}
	if committeeEventsMappingRetryDelay != 70*time.Second || committeeEventsMappingRetryDelay <= committeeEventsProcessingTimeout {
		t.Fatal("settings mapping retry must allow the full base-create deadline to finish")
	}
	if time.Duration(gracefulShutdownSeconds)*time.Second <= committeeEventsProcessingTimeout {
		t.Fatal("NATS drain budget must exceed the processing deadline")
	}
}

func TestCommitteeEventsIngestHandler_ProcessingBudget(t *testing.T) {
	for _, subject := range []string{"lfx.committee.created", "lfx.committee_member.created", "lfx.committee_settings.updated", "lfx.committee-api.committee_review.recorded"} {
		for _, timeout := range []bool{false, true} {
			name := subject + "/slow-success"
			if timeout {
				name = subject + "/deadline-exceeded"
			}
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					started := time.Now()
					var processingCtx context.Context
					processor := func(ctx context.Context, _ string, _ []byte) error {
						processingCtx = ctx
						deadline, ok := ctx.Deadline()
						if !ok || deadline.Sub(started) != 65*time.Second {
							t.Fatalf("processing deadline = %v, want 65s", deadline.Sub(started))
						}
						if timeout {
							<-ctx.Done()
							return ctx.Err()
						}
						// Simulate a v1 call taking its full 60-second budget plus
						// overhead, without making the test sleep in real time.
						time.Sleep(61 * time.Second)
						return ctx.Err()
					}
					msg := &fakeMsg{subject: subject, data: []byte(`{}`)}
					newCommitteeEventsIngestHandler(processor, processor, processor)(msg)
					if processingCtx == nil {
						t.Fatal("processor was not called")
					}
					if timeout {
						if time.Since(started) != 65*time.Second || !errors.Is(processingCtx.Err(), context.DeadlineExceeded) {
							t.Fatal("processing must stop at the 65-second deadline")
						}
						if msg.ackCalls != 0 || msg.nakCalls != 1 || msg.nakDelay != jsRetryDelay(0) {
							t.Fatal("deadline failures must NAK once with the standard retry delay, without ACK or mapping-race delay")
						}
					} else {
						if time.Since(started) != 61*time.Second || msg.ackCalls != 1 || msg.nakCalls != 0 {
							t.Fatal("slow successful processing must ACK once without NAK")
						}
						if !errors.Is(processingCtx.Err(), context.Canceled) {
							t.Fatal("handler must release the processing context after success")
						}
					}
				})
			})
		}
	}
}

func TestCommitteeEventsIngestHandler_FutureReviewDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		future := time.Now().Add(2 * time.Minute)
		processor := func(context.Context, string, []byte) error { return &reviewNotYetDue{at: future} }
		msg := &fakeMsg{subject: "lfx.committee-api.committee_review.recorded", data: []byte(`{}`)}
		newCommitteeEventsIngestHandler(processor, processor, processor)(msg)
		if msg.ackCalls != 0 || msg.nakCalls != 1 || msg.nakDelay != 2*time.Minute+time.Second {
			t.Errorf("future review should delay one NAK until after its timestamp: ACK=%d NAK=%d delay=%s", msg.ackCalls, msg.nakCalls, msg.nakDelay)
		}
	})
}

func TestCommitteeEventsIngestHandler_ReviewMappingDelay(t *testing.T) {
	processor := func(context.Context, string, []byte) error { return ErrKeyNotFound }
	msg := &fakeMsg{subject: "lfx.committee-api.committee_review.recorded", data: []byte(`{}`)}
	newCommitteeEventsIngestHandler(processor, processor, processor)(msg)
	if msg.ackCalls != 0 || msg.nakCalls != 1 || msg.nakDelay != committeeEventsMappingRetryDelay {
		t.Errorf("eligible review mapping race: ACK=%d NAK=%d delay=%s", msg.ackCalls, msg.nakCalls, msg.nakDelay)
	}
}

// TestCommitteeEventsIngestHandler_UnknownSubject verifies that an unrecognised
// subject is ACKed (not retried) regardless of the processor outcome.
func TestCommitteeEventsIngestHandler_UnknownSubject(t *testing.T) {
	h := newCommitteeEventsIngestHandler(errProc, errProc, errProc)
	msg := &fakeMsg{subject: "lfx.project.created", data: []byte(`{}`)}
	h(msg)
	if !msg.acked {
		t.Error("expected ACK for unknown subject")
	}
	if msg.nacked {
		t.Error("expected no NAK for unknown subject")
	}
}

// TestCommitteeEventsIngestHandler_CommitteeSubject_TransientError verifies that a
// transient error from the committee processor causes a NAK so JetStream redelivers.
func TestCommitteeEventsIngestHandler_CommitteeSubject_TransientError(t *testing.T) {
	h := newCommitteeEventsIngestHandler(errProc, okProc, okProc)
	msg := &fakeMsg{subject: "lfx.committee.updated", data: []byte(`{}`)}
	h(msg)
	if msg.acked {
		t.Error("expected no ACK on transient error")
	}
	if !msg.nacked {
		t.Error("expected NAK on transient error so JetStream redelivers")
	}
}

// TestCommitteeEventsIngestHandler_CommitteeSubject_Success verifies that a
// successful (nil-error) committee processor result causes an ACK.
func TestCommitteeEventsIngestHandler_CommitteeSubject_Success(t *testing.T) {
	h := newCommitteeEventsIngestHandler(okProc, errProc, okProc)
	msg := &fakeMsg{subject: "lfx.committee.created", data: []byte(`{}`)}
	h(msg)
	if !msg.acked {
		t.Error("expected ACK on success")
	}
	if msg.nacked {
		t.Error("expected no NAK on success")
	}
}

// TestCommitteeEventsIngestHandler_MemberSubject_TransientError verifies that a
// transient error from the member processor causes a NAK.
func TestCommitteeEventsIngestHandler_MemberSubject_TransientError(t *testing.T) {
	h := newCommitteeEventsIngestHandler(okProc, errProc, okProc)
	msg := &fakeMsg{subject: "lfx.committee_member.deleted", data: []byte(`{}`)}
	h(msg)
	if msg.acked {
		t.Error("expected no ACK on transient error")
	}
	if !msg.nacked {
		t.Error("expected NAK on transient error so JetStream redelivers")
	}
}

// TestCommitteeEventsIngestHandler_MemberSubject_Success verifies that a
// successful member processor result causes an ACK.
func TestCommitteeEventsIngestHandler_MemberSubject_Success(t *testing.T) {
	h := newCommitteeEventsIngestHandler(errProc, okProc, okProc)
	msg := &fakeMsg{subject: "lfx.committee_member.created", data: []byte(`{}`)}
	h(msg)
	if !msg.acked {
		t.Error("expected ACK on success")
	}
	if msg.nacked {
		t.Error("expected no NAK on success")
	}
}

// TestCommitteeEventsIngestHandler_InvalidJSON_ACKs verifies that malformed JSON
// payloads are ACKed (permanent failure — retrying won't produce valid JSON).
func TestCommitteeEventsIngestHandler_InvalidEventsAreDeadLettered(t *testing.T) {
	const validUID = "00000000-0000-4000-8000-0000000000c1"
	tests := []struct {
		name    string
		subject string
		data    []byte
		reason  string
	}{
		{"committee invalid JSON", "lfx.committee.created", []byte(`not valid json`), "invalid_event"},
		{"committee_member invalid JSON", "lfx.committee_member.created", []byte(`not valid json`), "invalid_event"},
		{"committee_settings invalid JSON", "lfx.committee_settings.created", []byte(`not valid json`), "invalid_event"},
		{"committee invalid body", "lfx.committee.created", []byte(`{"action":"created","object_id":"` + validUID + `","body":"x"}`), "invalid_event"},
		{"committee_member invalid body", "lfx.committee_member.created", []byte(`{"action":"created","object_id":"` + validUID + `","body":"x"}`), "invalid_event"},
		{"committee_settings invalid body", "lfx.committee_settings.updated", []byte(`{"action":"updated","object_id":"` + validUID + `","body":"x"}`), "invalid_event"},
		{"committee non-UUID object_id", "lfx.committee.created", []byte(`{"action":"created","object_id":"not-a-uuid"}`), "invalid_key"},
		{"committee_member non-UUID object_id", "lfx.committee_member.created", []byte(`{"action":"created","object_id":"not-a-uuid"}`), "invalid_key"},
		{"committee_settings non-UUID object_id", "lfx.committee_settings.updated", []byte(`{"action":"updated","object_id":"not-a-uuid"}`), "invalid_key"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dlq := useFakeDLQ(t)
			setupPendingMarkerTest(t)
			h := newCommitteeEventsIngestHandler(processCommitteeIndexingEvent, processCommitteeMemberIndexingEvent, processCommitteeSettingsIndexingEvent)
			msg := &fakeMsg{subject: tt.subject, data: tt.data, deliveries: 1, streamSeq: 7}
			h(msg)
			if msg.acked || msg.nacked {
				t.Fatalf("acked=%v nacked=%v, want a dead letter (permanent, no retry)", msg.acked, msg.nacked)
			}
			if msg.termReason != tt.reason {
				t.Fatalf("term reason = %q, want %q", msg.termReason, tt.reason)
			}
			if recs := dlq.published(); len(recs) != 1 || recs[0].Subject != "dlq.v1_sync_helper.committee_events" {
				t.Fatalf("dead-letter records = %v", recs)
			}
		})
	}
}

// A settings event without a body is a partial/legacy event: an expected skip.
func TestCommitteeSettingsEventWithoutBodyIsSkipped(t *testing.T) {
	setupPendingMarkerTest(t)
	data := []byte(`{"action":"updated","object_id":"00000000-0000-4000-8000-0000000000c1"}`)
	if err := processCommitteeSettingsIndexingEvent(t.Context(), "lfx.committee_settings.updated", data); err != nil {
		t.Fatalf("processor = %v, want nil", err)
	}
}

// TestCommitteeEventsIngestHandler_Dispatch verifies that committee subjects route
// to committeeProc and committee_member subjects route to memberProc.
func TestCommitteeEventsIngestHandler_Dispatch(t *testing.T) {
	var committeeHit, memberHit bool
	trackCommittee := func(_ context.Context, _ string, _ []byte) error { committeeHit = true; return nil }
	trackMember := func(_ context.Context, _ string, _ []byte) error { memberHit = true; return nil }

	h := newCommitteeEventsIngestHandler(trackCommittee, trackMember, okProc)

	h(&fakeMsg{subject: "lfx.committee.updated", data: []byte(`{}`)})
	if !committeeHit {
		t.Error("lfx.committee.* subject did not route to committeeProc")
	}
	if memberHit {
		t.Error("lfx.committee.* subject should not route to memberProc")
	}

	committeeHit, memberHit = false, false

	h(&fakeMsg{subject: "lfx.committee_member.updated", data: []byte(`{}`)})
	if !memberHit {
		t.Error("lfx.committee_member.* subject did not route to memberProc")
	}
	if committeeHit {
		t.Error("lfx.committee_member.* subject should not route to committeeProc")
	}
}
