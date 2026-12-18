// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// identityTestMsg extends fakeMsg with headers and termination tracking.
type identityTestMsg struct {
	*fakeMsg
	headers    nats.Header
	termed     bool
	termReason string
}

func (m *identityTestMsg) Headers() nats.Header { return m.headers }
func (m *identityTestMsg) Term() error          { m.termed = true; return nil }
func (m *identityTestMsg) TermWithReason(reason string) error {
	m.termed = true
	m.termReason = reason
	return nil
}

func newIdentityTestMsg(subject, data string, deliveries uint64) *identityTestMsg {
	h := nats.Header{}
	h.Set("Nats-Msg-Id", "7d0f9a3e-1111-4c2b-9d7a-000000000001")
	return &identityTestMsg{
		fakeMsg: &fakeMsg{subject: subject, data: []byte(data), deliveries: deliveries},
		headers: h,
	}
}

const testIdentityEnvelope = `{"occurred_at":"2026-12-02T23:10:49Z","user":{"sub":"auth0|identitytest","username":"identitytest"},"data":{"email":"someone@example.test"}}`

func identityProcs(proc identityEventProcessor) map[string]identityEventProcessor {
	return map[string]identityEventProcessor{identitySubjectEmailAdded: proc}
}

func TestIdentityEventHandlerAcksOnSuccess(t *testing.T) {
	var got identityEvent
	handler := newIdentityEventsIngestHandler(identityProcs(func(_ context.Context, evt identityEvent) error {
		got = evt
		return nil
	}), 5)
	msg := newIdentityTestMsg(identitySubjectEmailAdded, testIdentityEnvelope, 1)
	handler(msg)
	if !msg.acked || msg.nacked || msg.termed {
		t.Fatalf("want ACK only, got acked=%v nacked=%v termed=%v", msg.acked, msg.nacked, msg.termed)
	}
	if got.User.Sub != "auth0|identitytest" || got.User.Username != "identitytest" || len(got.Data) == 0 {
		t.Fatalf("processor got %+v", got)
	}
}

func TestIdentityEventHandlerNakDelays(t *testing.T) {
	tests := []struct {
		name       string
		err        error
		deliveries uint64
		want       time.Duration
	}{
		{"retry later, first delivery", errIdentityRetryLater, 1, 2 * time.Second},
		{"transient, second delivery", errors.New("v1 user-service returned 503"), 2, 10 * time.Second},
		{"transient, third delivery", errors.New("timeout"), 3, 30 * time.Second},
		{"retry later, fourth delivery", errIdentityRetryLater, 4, time.Minute},
		{"no metadata", errors.New("timeout"), 0, 2 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := newIdentityEventsIngestHandler(identityProcs(func(context.Context, identityEvent) error { return tt.err }), 5)
			msg := newIdentityTestMsg(identitySubjectEmailAdded, testIdentityEnvelope, tt.deliveries)
			handler(msg)
			if !msg.nacked || msg.acked || msg.termed {
				t.Fatalf("want NAK only, got acked=%v nacked=%v termed=%v", msg.acked, msg.nacked, msg.termed)
			}
			if msg.nakDelay != tt.want {
				t.Fatalf("nak delay = %v, want %v", msg.nakDelay, tt.want)
			}
		})
	}
}

func TestIdentityEventHandlerTermsWhenRetriesExhausted(t *testing.T) {
	handler := newIdentityEventsIngestHandler(identityProcs(func(context.Context, identityEvent) error { return errIdentityRetryLater }), 5)
	msg := newIdentityTestMsg(identitySubjectEmailAdded, testIdentityEnvelope, 5)
	handler(msg)
	if !msg.termed || msg.acked || msg.nacked {
		t.Fatalf("want Term on the last delivery, got acked=%v nacked=%v termed=%v", msg.acked, msg.nacked, msg.termed)
	}
	if msg.termReason != "retries exhausted" {
		t.Fatalf("term reason = %q", msg.termReason)
	}
}

// TestIdentityEventHandlerBoundsEveryRetryableError pins the review decision
// behind #254: nothing is retried without a limit. The consumer is ordered
// (MaxAckPending 1), so an endless retry of one event stops identity sync for
// every user and ages the events behind it out of the stream.
func TestIdentityEventHandlerBoundsEveryRetryableError(t *testing.T) {
	for name, err := range map[string]error{
		"retry later":              errIdentityRetryLater,
		"v1 400 (database error)":  errors.New("get v1 user: user-service returned status 400"),
		"v1 503":                   errors.New("patch v1 emails: user-service returned status 503"),
		"user-service transport":   errors.New("send user-service request: connection refused"),
		"auth service unavailable": errors.New("user_account.read is unavailable"),
		"v1 database error":        errors.New("resolve v1 user: dial tcp: i/o timeout"),
		"handler deadline":         fmt.Errorf("read v1 emails: %w", context.DeadlineExceeded),
		"unclassified":             errors.New("decode v1 user: unexpected end of JSON input"),
	} {
		t.Run(name, func(t *testing.T) {
			// maxDeliver 0: the bound holds even if the chart leaves the
			// consumer unlimited.
			handler := newIdentityEventsIngestHandler(identityProcs(func(context.Context, identityEvent) error { return err }), 0)
			msg := newIdentityTestMsg(identitySubjectEmailAdded, testIdentityEnvelope, identityRetryMaxDeliveries)
			handler(msg)
			if !msg.termed || msg.acked || msg.nacked || msg.termReason != "retries exhausted" {
				t.Fatalf("want Term on delivery %d, got acked=%v nacked=%v termed=%v reason=%q",
					identityRetryMaxDeliveries, msg.acked, msg.nacked, msg.termed, msg.termReason)
			}
		})
	}
}

// TestIdentityEventHandlerRetryScheduleDelaysAtMostFourMinutes checks that the
// four retries of a failing event hold the head of the ordered consumer for
// about four minutes, not longer.
func TestIdentityEventHandlerRetryScheduleDelaysAtMostFourMinutes(t *testing.T) {
	var total time.Duration
	for delivery := uint64(1); delivery < identityRetryMaxDeliveries; delivery++ {
		total += identityRetryDelay(delivery)
	}
	if want := 2*time.Second + 10*time.Second + 30*time.Second + time.Minute; total != want {
		t.Fatalf("retry schedule = %v, want %v", total, want)
	}
	if total > 4*time.Minute {
		t.Fatalf("retry schedule %v exceeds the four minutes the review allows", total)
	}
	if got := identityRetryDelay(99); got != time.Minute {
		t.Fatalf("delay past the schedule = %v, want the last delay %v", got, time.Minute)
	}
}

func TestIdentityEventHandlerConsumerMaxDeliverTerminatesEarlier(t *testing.T) {
	handler := newIdentityEventsIngestHandler(identityProcs(func(context.Context, identityEvent) error {
		return errors.New("send user-service request: connection refused")
	}), 3)
	msg := newIdentityTestMsg(identitySubjectEmailAdded, testIdentityEnvelope, 3)
	handler(msg)
	if !msg.termed || msg.nacked {
		t.Fatalf("want Term at the consumer MaxDeliver, got nacked=%v termed=%v", msg.nacked, msg.termed)
	}
}

func TestIdentityEventHandlerTermsOnPermanentError(t *testing.T) {
	handler := newIdentityEventsIngestHandler(identityProcs(func(context.Context, identityEvent) error {
		return errors.Join(errIdentityPermanent, errors.New("user-service returned 403"))
	}), 5)
	msg := newIdentityTestMsg(identitySubjectEmailAdded, testIdentityEnvelope, 1)
	handler(msg)
	if !msg.termed || msg.acked || msg.nacked {
		t.Fatalf("want Term, got acked=%v nacked=%v termed=%v", msg.acked, msg.nacked, msg.termed)
	}
}

func TestIdentityEventHandlerAcksMalformedEnvelope(t *testing.T) {
	called := false
	handler := newIdentityEventsIngestHandler(identityProcs(func(context.Context, identityEvent) error {
		called = true
		return nil
	}), 5)
	for name, body := range map[string]string{
		"not json":         `{"user":`,
		"missing sub":      `{"user":{"username":"identitytest"},"data":{}}`,
		"missing username": `{"user":{"sub":"auth0|identitytest"},"data":{}}`,
		"data not object":  `{"user":{"sub":"auth0|identitytest","username":"identitytest"},"data":"x"}`,
		"data missing":     `{"user":{"sub":"auth0|identitytest","username":"identitytest"}}`,
	} {
		t.Run(name, func(t *testing.T) {
			msg := newIdentityTestMsg(identitySubjectEmailAdded, body, 1)
			handler(msg)
			if !msg.acked || msg.nacked || msg.termed {
				t.Fatalf("want ACK (permanent, D-13), got acked=%v nacked=%v termed=%v", msg.acked, msg.nacked, msg.termed)
			}
		})
	}
	if called {
		t.Fatal("processor must not run for a malformed envelope")
	}
}

func TestIdentityEventHandlerAcksMalformedData(t *testing.T) {
	handler := newIdentityEventsIngestHandler(identityProcs(func(context.Context, identityEvent) error {
		return errIdentityMalformed
	}), 5)
	msg := newIdentityTestMsg(identitySubjectEmailAdded, testIdentityEnvelope, 1)
	handler(msg)
	if !msg.acked || msg.nacked || msg.termed {
		t.Fatalf("want ACK, got acked=%v nacked=%v termed=%v", msg.acked, msg.nacked, msg.termed)
	}
}

func TestIdentityEventHandlerAcksUnknownSubject(t *testing.T) {
	handler := newIdentityEventsIngestHandler(identityProcs(func(context.Context, identityEvent) error {
		t.Fatal("processor must not run for an unknown subject")
		return nil
	}), 5)
	msg := newIdentityTestMsg("lfx-events.identity.user_deleted", testIdentityEnvelope, 1)
	handler(msg)
	if !msg.acked || msg.nacked || msg.termed {
		t.Fatalf("want ACK, got acked=%v nacked=%v termed=%v", msg.acked, msg.nacked, msg.termed)
	}
}

func TestIdentityEventHandlerSerializesPerUser(t *testing.T) {
	var running, maxRunning atomic.Int32
	proc := func(context.Context, identityEvent) error {
		n := running.Add(1)
		for {
			m := maxRunning.Load()
			if n <= m || maxRunning.CompareAndSwap(m, n) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
		running.Add(-1)
		return nil
	}
	procs := map[string]identityEventProcessor{
		identitySubjectEmailAdded:   proc,
		identitySubjectEmailRemoved: proc,
	}
	handler := newIdentityEventsIngestHandler(procs, 5)

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		subject := identitySubjectEmailAdded
		if i%2 == 1 {
			subject = identitySubjectEmailRemoved
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			handler(newIdentityTestMsg(subject, testIdentityEnvelope, 1))
		}()
	}
	wg.Wait()
	if got := maxRunning.Load(); got != 1 {
		t.Fatalf("events for one user overlapped: max concurrent = %d", got)
	}
}

// heartbeatIdentityMsg counts InProgress calls on an identity test message.
type heartbeatIdentityMsg struct {
	*identityTestMsg
	inProgress atomic.Int32
}

func (m *heartbeatIdentityMsg) InProgress() error {
	m.inProgress.Add(1)
	return nil
}

// TestIdentityEventHandlerHeartbeatsDuringLockWaitAndProcessing checks that a
// delivery blocked on the per-user lock, and then on a slow processor, keeps
// sending InProgress so it does not outlive AckWait, and that the heartbeat
// has stopped by the time the message is ACKed.
func TestIdentityEventHandlerHeartbeatsDuringLockWaitAndProcessing(t *testing.T) {
	origInterval := kvConsumerHeartbeatInterval
	kvConsumerHeartbeatInterval = 5 * time.Millisecond
	t.Cleanup(func() { kvConsumerHeartbeatInterval = origInterval })

	msg := &heartbeatIdentityMsg{identityTestMsg: newIdentityTestMsg(identitySubjectEmailAdded, testIdentityEnvelope, 1)}
	waitForHeartbeats := func(minimum int32) int32 {
		deadline := time.Now().Add(2 * time.Second)
		for msg.inProgress.Load() < minimum && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		return msg.inProgress.Load()
	}

	var duringProc int32
	handler := newIdentityEventsIngestHandler(identityProcs(func(context.Context, identityEvent) error {
		before := msg.inProgress.Load()
		duringProc = waitForHeartbeats(before+2) - before
		return nil
	}), 5)

	unlock := identityUserLocks.Lock("auth0|identitytest")
	done := make(chan struct{})
	go func() {
		defer close(done)
		handler(msg)
	}()
	if got := waitForHeartbeats(2); got < 2 {
		unlock()
		t.Fatalf("InProgress called %d times while waiting for the lock, want at least 2", got)
	}
	unlock()
	<-done

	if duringProc < 2 {
		t.Fatalf("InProgress called %d times during processing, want at least 2", duringProc)
	}
	if !msg.acked || msg.nacked || msg.termed {
		t.Fatalf("want ACK only, got acked=%v nacked=%v termed=%v", msg.acked, msg.nacked, msg.termed)
	}
	atAck := msg.inProgress.Load()
	time.Sleep(50 * time.Millisecond)
	if got := msg.inProgress.Load(); got != atAck {
		t.Fatalf("InProgress called %d times after ACK, want 0", got-atAck)
	}
}

func TestIdentityEventHandlerAllowsDifferentUsersConcurrently(t *testing.T) {
	release := make(chan struct{})
	started := make(chan string, 2)
	proc := func(_ context.Context, evt identityEvent) error {
		started <- evt.User.Sub
		<-release
		return nil
	}
	handler := newIdentityEventsIngestHandler(identityProcs(proc), 5)
	other := `{"user":{"sub":"auth0|someoneelse","username":"someoneelse"},"data":{"email":"x@example.test"}}`
	var wg sync.WaitGroup
	for _, body := range []string{testIdentityEnvelope, other} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			handler(newIdentityTestMsg(identitySubjectEmailAdded, body, 1))
		}()
	}
	for i := 0; i < 2; i++ {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("events for different users must not block each other")
		}
	}
	close(release)
	wg.Wait()
}

func TestIdentityEventRedactSubIsStableAndOpaque(t *testing.T) {
	a := redactIdentitySub("auth0|identitytest")
	if a != redactIdentitySub("auth0|identitytest") || a == redactIdentitySub("auth0|other") {
		t.Fatal("redaction must be stable per sub and differ across subs")
	}
	if len(a) != 12 {
		t.Fatalf("redacted sub length = %d, want 12", len(a))
	}
}

func TestIdentityEventProcessors(t *testing.T) {
	for _, ignoreAdds := range []bool{false, true} {
		procs := identityEventProcessors(&Config{IdentitySyncIgnoreEmailAdds: ignoreAdds})
		if len(procs) != 4 {
			t.Fatalf("got %d processors, want 4", len(procs))
		}
		for _, subject := range []string{identitySubjectEmailAdded, identitySubjectEmailRemoved, identitySubjectPrimaryEmailChanged, identitySubjectMeetingEmailChanged} {
			if procs[subject] == nil {
				t.Fatalf("subject %s has no processor", subject)
			}
		}
		if ignoreAdds {
			// A valid envelope with invalid add data proves no email handler reads
			// or writes. The dispatcher still ACKs this deliberately ignored add.
			msg := newIdentityTestMsg(identitySubjectEmailAdded, `{"user":{"sub":"auth0|test","username":"test"},"data":{}}`, 1)
			newIdentityEventsIngestHandler(procs, 5)(msg)
			if !msg.acked || msg.nacked || msg.termed {
				t.Fatal("ignored add must ACK without invoking the email handler")
			}
		}
	}
}

func TestIdentityEventConsumerFilters(t *testing.T) {
	if got := identityConsumerFilters(nil); got != nil {
		t.Fatalf("nil info: %v", got)
	}
	single := &jetstream.ConsumerInfo{Config: jetstream.ConsumerConfig{FilterSubject: identitySubjectEmailAdded}}
	if got := identityConsumerFilters(single); len(got) != 1 || got[0] != identitySubjectEmailAdded {
		t.Fatalf("single filter: %v", got)
	}
	multi := &jetstream.ConsumerInfo{Config: jetstream.ConsumerConfig{FilterSubjects: []string{"a", "b"}}}
	if got := identityConsumerFilters(multi); len(got) != 2 {
		t.Fatalf("multi filter: %v", got)
	}
}

// Exercise binding against the existing in-process JetStream test broker.
func TestStartIdentityEventConsumers(t *testing.T) {
	for _, scenario := range []string{"paused", "missing", "wrong_filter", "unsafe_pending", "enabled"} {
		t.Run(scenario, func(t *testing.T) {
			url := startCommitteeEventsTestBroker(t)
			js := connectCommitteeEventsTestClient(t, url)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if _, err := js.CreateStream(ctx, jetstream.StreamConfig{
				Name: identityEventsStreamName, Subjects: []string{"lfx-events.identity.>"}, Storage: jetstream.MemoryStorage,
			}); err != nil {
				t.Fatal(err)
			}
			if scenario != "missing" {
				filter, pending := identitySubjectFilter, 1
				if scenario == "wrong_filter" {
					filter = identitySubjectEmailAdded
				}
				if scenario == "unsafe_pending" {
					pending = 2
				}
				if _, err := js.CreateConsumer(ctx, identityEventsStreamName, jetstream.ConsumerConfig{
					Durable: identityConsumerName, FilterSubject: filter, DeliverPolicy: jetstream.DeliverNewPolicy, AckPolicy: jetstream.AckExplicitPolicy,
					AckWait: 30 * time.Second, MaxDeliver: 1, MaxAckPending: pending,
				}); err != nil {
					t.Fatal(err)
				}
			}
			var calls atomic.Int32
			orig := resolveV1UserSFIDByUsernameFn
			t.Cleanup(func() { resolveV1UserSFIDByUsernameFn = orig })
			resolveV1UserSFIDByUsernameFn = func(context.Context, string) (string, error) {
				calls.Add(1)
				return "", errors.New("v1 unavailable")
			}
			if _, err := js.Publish(ctx, identitySubjectEmailAdded, []byte(testIdentityEnvelope)); err != nil {
				t.Fatal(err)
			}
			started := startIdentityEventConsumers(ctx, js, &Config{IdentitySyncEnabled: scenario != "paused"})
			t.Cleanup(func() {
				for _, c := range started {
					c.Stop()
				}
			})
			if scenario != "enabled" {
				if len(started) != 0 || calls.Load() != 0 {
					t.Fatal("consumer must not start")
				}
				if scenario != "missing" {
					c, err := js.Consumer(ctx, identityEventsStreamName, identityConsumerName)
					if err != nil {
						t.Fatal(err)
					}
					i, err := c.Info(ctx)
					if err != nil {
						t.Fatal(err)
					}
					if i.Delivered.Consumer != 0 || i.NumPending != 1 {
						t.Fatalf("paused/invalid consumer moved: %+v", i)
					}
				}
				return
			}
			if len(started) != 1 {
				t.Fatalf("started %d consumers, want 1", len(started))
			}
			c, err := js.Consumer(ctx, identityEventsStreamName, identityConsumerName)
			if err != nil {
				t.Fatal(err)
			}
			for {
				i, err := c.Info(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if i.Delivered.Consumer == 1 && i.NumAckPending == 0 && i.AckFloor.Consumer == 1 {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal("message not terminated at durable MaxDeliver 1")
				case <-time.After(20 * time.Millisecond):
				}
			}
			if calls.Load() != 1 {
				t.Fatalf("processor calls %d, want 1", calls.Load())
			}
		})
	}
}

func TestIdentityWildcardConsumerKeepsCrossSubjectOrderThroughRetry(t *testing.T) {
	url := startCommitteeEventsTestBroker(t)
	js := connectCommitteeEventsTestClient(t, url)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: identityEventsStreamName, Subjects: []string{"lfx-events.identity.>"}, Storage: jetstream.MemoryStorage}); err != nil {
		t.Fatal(err)
	}
	c, err := js.CreateConsumer(ctx, identityEventsStreamName, jetstream.ConsumerConfig{Durable: identityConsumerName, FilterSubject: identitySubjectFilter, AckPolicy: jetstream.AckExplicitPolicy, MaxAckPending: 1, MaxDeliver: 5})
	if err != nil {
		t.Fatal(err)
	}
	for _, subject := range []string{identitySubjectEmailAdded, identitySubjectMeetingEmailChanged} {
		if _, err := js.Publish(ctx, subject, []byte(testIdentityEnvelope)); err != nil {
			t.Fatal(err)
		}
	}
	order := make(chan string, 3)
	var addCalls int
	procs := map[string]identityEventProcessor{
		identitySubjectEmailAdded: func(context.Context, identityEvent) error {
			order <- "add"
			addCalls++
			if addCalls == 1 {
				return errIdentityRetryLater
			}
			return nil
		},
		identitySubjectMeetingEmailChanged: func(context.Context, identityEvent) error { order <- "meeting"; return nil },
	}
	cc, err := c.Consume(newIdentityEventsIngestHandler(procs, 5), jetstream.PullMaxMessages(1))
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Stop()
	for _, want := range []string{"add", "add", "meeting"} {
		select {
		case got := <-order:
			if got != want {
				t.Fatalf("got %s, want %s", got, want)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}
