// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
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
		{"retry later, fourth delivery", errIdentityRetryLater, 4, 30 * time.Second},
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

func TestIdentityEventConsumerSpecsFollowFlags(t *testing.T) {
	specs := identityConsumerSpecs(&Config{IdentityPrimaryEmailSyncEnabled: true})
	want := map[string]string{
		identitySubjectEmailAdded:          "v1-sync-helper-identity-email-added",
		identitySubjectEmailRemoved:        "v1-sync-helper-identity-email-removed",
		identitySubjectPrimaryEmailChanged: "v1-sync-helper-identity-primary-email-changed",
		identitySubjectMeetingEmailChanged: "v1-sync-helper-identity-meeting-email-changed",
	}
	if len(specs) != len(want) {
		t.Fatalf("got %d specs, want %d", len(specs), len(want))
	}
	for _, s := range specs {
		if want[s.subject] != s.consumer {
			t.Fatalf("subject %s bound to %q", s.subject, s.consumer)
		}
		if s.enabled != (s.subject == identitySubjectPrimaryEmailChanged) {
			t.Fatalf("subject %s enabled = %v", s.subject, s.enabled)
		}
		if s.proc == nil {
			t.Fatalf("subject %s has no processor", s.subject)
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

// startIdentityEventConsumers against a real broker: a paused handler's
// durable is not bound and keeps its events, a durable filtered to another
// subject or missing is skipped, and an enabled handler's retries are bounded
// by its durable's MaxDeliver.
func TestStartIdentityEventConsumersBindsOnlyEnabledMatchingDurables(t *testing.T) {
	url := startCommitteeEventsTestBroker(t)
	js := connectCommitteeEventsTestClient(t, url)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: identityEventsStreamName, Subjects: []string{"lfx-events.identity.>"}, Storage: jetstream.MemoryStorage,
	}); err != nil {
		t.Fatal(err)
	}
	durable := func(name, filter string, maxDeliver int) {
		t.Helper()
		if _, err := js.CreateConsumer(ctx, identityEventsStreamName, jetstream.ConsumerConfig{
			Durable: name, FilterSubject: filter, DeliverPolicy: jetstream.DeliverNewPolicy, AckPolicy: jetstream.AckExplicitPolicy,
			AckWait: 30 * time.Second, MaxDeliver: maxDeliver, MaxAckPending: 1,
		}); err != nil {
			t.Fatal(err)
		}
	}
	// MaxDeliver 1: a failed first delivery is terminated at once, where the
	// chart's 5 would NAK it for a retry in 2s.
	durable(identityConsumerEmailAdded, identitySubjectEmailAdded, 1)
	durable(identityConsumerEmailRemoved, identitySubjectEmailRemoved, 5)
	durable(identityConsumerPrimaryEmailChanged, identitySubjectEmailAdded, 5) // wrong filter
	// The meeting durable is never created, so binding it fails.

	var resolveCalls atomic.Int32
	origResolve := resolveV1UserSFIDByUsernameFn
	t.Cleanup(func() { resolveV1UserSFIDByUsernameFn = origResolve })
	resolveV1UserSFIDByUsernameFn = func(context.Context, string) (string, error) {
		resolveCalls.Add(1)
		return "", errors.New("v1 database unavailable")
	}

	for _, subject := range []string{identitySubjectEmailAdded, identitySubjectEmailRemoved, identitySubjectPrimaryEmailChanged} {
		if _, err := js.Publish(ctx, subject, []byte(testIdentityEnvelope)); err != nil {
			t.Fatal(err)
		}
	}

	started := startIdentityEventConsumers(ctx, js, &Config{
		IdentityEmailAddedSyncEnabled:   true,
		IdentityEmailRemovedSyncEnabled: false,
		IdentityPrimaryEmailSyncEnabled: true,
		IdentityMeetingEmailSyncEnabled: true,
	})
	t.Cleanup(func() {
		for _, c := range started {
			c.Stop()
		}
	})
	if len(started) != 1 {
		t.Fatalf("started %d consumers, want only the email_added one", len(started))
	}

	info := func(name string) *jetstream.ConsumerInfo {
		t.Helper()
		c, err := js.Consumer(ctx, identityEventsStreamName, name)
		if err != nil {
			t.Fatal(err)
		}
		i, err := c.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return i
	}

	deadline := time.Now().Add(1500 * time.Millisecond)
	for {
		added := info(identityConsumerEmailAdded)
		if added.Delivered.Consumer == 1 && added.NumAckPending == 0 && added.AckFloor.Consumer == 1 {
			if added.NumRedelivered != 0 {
				t.Fatalf("email_added redelivered %d times, want termination on delivery 1", added.NumRedelivered)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("email_added was not terminated on its first delivery: delivered=%d ack_pending=%d ack_floor=%d",
				added.Delivered.Consumer, added.NumAckPending, added.AckFloor.Consumer)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if n := resolveCalls.Load(); n != 1 {
		t.Fatalf("processor ran %d times, want 1", n)
	}

	for _, name := range []string{identityConsumerEmailRemoved, identityConsumerPrimaryEmailChanged} {
		if i := info(name); i.Delivered.Consumer != 0 || i.NumPending != 1 {
			t.Fatalf("%s: delivered=%d pending=%d, want its event left in the stream", name, i.Delivered.Consumer, i.NumPending)
		}
	}
}
