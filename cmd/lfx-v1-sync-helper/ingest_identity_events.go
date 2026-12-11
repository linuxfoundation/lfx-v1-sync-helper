// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// Identity events (lfx-self-serve-ops#2073). The auth service publishes
// durable user-change events to the identity_events stream; this service
// applies the email ones to the v1 user-service. The contract is
// lfx-v2-auth-service docs/events/identity.md.
const (
	identityEventsStreamName = "identity_events"

	identitySubjectEmailAdded          = "lfx-events.identity.email_added"
	identitySubjectEmailRemoved        = "lfx-events.identity.email_removed"
	identitySubjectPrimaryEmailChanged = "lfx-events.identity.primary_email_changed"
	identitySubjectMeetingEmailChanged = "lfx-events.identity.meeting_email_changed"

	// The NACK Consumer resources (charts natsResources.identity_events_consumers)
	// own these durables; the binary only binds to them.
	identityConsumerEmailAdded          = "v1-sync-helper-identity-email-added"
	identityConsumerEmailRemoved        = "v1-sync-helper-identity-email-removed"
	identityConsumerPrimaryEmailChanged = "v1-sync-helper-identity-primary-email-changed"
	identityConsumerMeetingEmailChanged = "v1-sync-helper-identity-meeting-email-changed"

	// identityEventsProcessingTimeout stays below the consumers' 30s AckWait,
	// so JetStream does not redeliver while a handler is still running. It
	// covers the wait for the per-user lock as well as the handler.
	identityEventsProcessingTimeout = 25 * time.Second
)

// identityRetryDelays are the NakWithDelay delays for the first, second and
// later failed deliveries of an event.
var identityRetryDelays = []time.Duration{2 * time.Second, 10 * time.Second, 30 * time.Second}

var (
	// errIdentityRetryLater asks for a delayed redelivery because the event
	// cannot be applied yet (for example a primary change is still pending).
	errIdentityRetryLater = errors.New("identity event cannot be applied yet")
	// errIdentityPermanent marks a failure that a redelivery cannot fix (for
	// example a 403 from the v1 user-service). The message is terminated.
	errIdentityPermanent = errors.New("identity event failed permanently")
	// errIdentityMalformed marks an event whose envelope or data does not
	// follow the contract. The message is ACKed with an ERROR log.
	errIdentityMalformed = errors.New("malformed identity event")
)

// identityEventUser is the envelope's user: the account the event is about.
type identityEventUser struct {
	Sub      string `json:"sub"`
	Username string `json:"username"`
}

// identityEvent is the envelope every identity event shares. Data holds the
// event-specific fields.
type identityEvent struct {
	OccurredAt string            `json:"occurred_at"`
	User       identityEventUser `json:"user"`
	Data       json.RawMessage   `json:"data"`
}

// identityEventProcessor applies one identity event. nil means applied, already
// applied or stale (ACK). errIdentityRetryLater and other errors request a
// delayed redelivery; errIdentityPermanent terminates the message and
// errIdentityMalformed ACKs it.
type identityEventProcessor func(ctx context.Context, evt identityEvent) error

// identityUserLocks serializes the identity handlers per user (keyed by
// user.sub), so the four consumers never write the same v1 user at once.
// It is process-wide: with more than one app replica, events for one user can
// be applied concurrently on different pods. The chart runs a single replica
// (app.replicas); scaling out needs cross-replica serialization first.
var identityUserLocks keyedMutex

// decodeIdentityEvent parses and checks the envelope. The required fields
// are user.sub, user.username and a JSON object in data.
func decodeIdentityEvent(raw []byte) (identityEvent, error) {
	var evt identityEvent
	if err := json.Unmarshal(raw, &evt); err != nil {
		return identityEvent{}, fmt.Errorf("%w: %v", errIdentityMalformed, err)
	}
	evt.User.Sub = strings.TrimSpace(evt.User.Sub)
	evt.User.Username = strings.TrimSpace(evt.User.Username)
	if evt.User.Sub == "" || evt.User.Username == "" {
		return identityEvent{}, fmt.Errorf("%w: user.sub and user.username are required", errIdentityMalformed)
	}
	data := strings.TrimSpace(string(evt.Data))
	if !strings.HasPrefix(data, "{") {
		return identityEvent{}, fmt.Errorf("%w: data must be an object", errIdentityMalformed)
	}
	return evt, nil
}

// redactIdentitySub returns a short, stable hash of a user sub for logs, so
// log lines can be correlated without carrying the identifier itself.
func redactIdentitySub(sub string) string {
	sum := sha256.Sum256([]byte(sub))
	return hex.EncodeToString(sum[:6])
}

// identityMsgID returns the event's Nats-Msg-Id header, its idempotency key.
func identityMsgID(msg jetstream.Msg) string {
	headers := msg.Headers()
	if headers == nil {
		return ""
	}
	return headers.Get("Nats-Msg-Id")
}

// identityRetryDelay picks the NAK delay from the delivery count.
func identityRetryDelay(numDelivered uint64) time.Duration {
	if numDelivered == 0 {
		return identityRetryDelays[0]
	}
	if idx := numDelivered - 1; idx < uint64(len(identityRetryDelays)) {
		return identityRetryDelays[idx]
	}
	return identityRetryDelays[len(identityRetryDelays)-1]
}

// newIdentityEventsIngestHandler returns the JetStream handler for identity
// events. procs maps a subject to its processor; maxDeliver is the bound
// consumer's MaxDeliver (0 or less means unlimited). Outcomes:
//   - success, stale or no v1 user: ACK;
//   - malformed envelope or data: ERROR log and ACK (permanent);
//   - errIdentityPermanent: ERROR log and TermWithReason;
//   - errIdentityRetryLater or any other error: NakWithDelay (2s, 10s, then
//     30s); on the last allowed delivery, ERROR log and TermWithReason.
//
// The event stays in the stream (7-day retention) after a termination, for
// inspection. Every outcome is logged with the subject, the Nats-Msg-Id and
// a hash of user.sub; addresses are never logged.
func newIdentityEventsIngestHandler(procs map[string]identityEventProcessor, maxDeliver int) func(jetstream.Msg) {
	return func(msg jetstream.Msg) {
		subject := msg.Subject()
		eventLog := logger.With("subject", subject, "msg_id", identityMsgID(msg))

		// The deadline starts before the lock wait. It cannot interrupt the
		// lock wait itself or an Auth0 token fetch (bounded separately by
		// v1TokenFetchTimeout), so an InProgress heartbeat below keeps the
		// delivery from outliving AckWait and being redelivered mid-flight.
		ctx, cancel := context.WithTimeout(context.Background(), identityEventsProcessingTimeout)
		defer cancel()

		proc, ok := procs[subject]
		if !ok {
			eventLog.WarnContext(ctx, "identity events consumer received unexpected subject, skipping")
			ackIdentityMsg(ctx, msg, eventLog)
			return
		}

		evt, err := decodeIdentityEvent(msg.Data())
		if err != nil {
			eventLog.With(errKey, err).ErrorContext(ctx, "malformed identity event, skipping")
			ackIdentityMsg(ctx, msg, eventLog)
			return
		}
		eventLog = eventLog.With("user", redactIdentitySub(evt.User.Sub))

		// The per-user lock is held until the ACK/NAK/Term below.
		unlock := func() {}
		defer func() { unlock() }()

		// The heartbeat covers the lock wait and the processor, and has
		// stopped (stopHeartbeat waits for its goroutine) before the
		// ACK/NAK/Term below, as in kvMessageHandler.
		var procErr error
		stopHeartbeat := startInProgressHeartbeat(msg, subject)
		func() {
			defer stopHeartbeat()
			unlock = identityUserLocks.Lock(evt.User.Sub)
			if ctx.Err() != nil {
				// The lock wait used the whole deadline; try again later.
				procErr = fmt.Errorf("waiting for the per-user lock: %w", ctx.Err())
				return
			}
			procErr = proc(ctx, evt)
		}()

		switch {
		case procErr == nil:
			ackIdentityMsg(ctx, msg, eventLog)
		case errors.Is(procErr, errIdentityMalformed):
			eventLog.With(errKey, procErr).ErrorContext(ctx, "malformed identity event data, skipping")
			ackIdentityMsg(ctx, msg, eventLog)
		case errors.Is(procErr, errIdentityPermanent):
			eventLog.With(errKey, procErr).ErrorContext(ctx, "identity event failed permanently; terminating message")
			termIdentityMsg(ctx, msg, eventLog, "permanent failure")
		default:
			var delivered uint64
			if metadata, mdErr := msg.Metadata(); mdErr == nil && metadata != nil {
				delivered = metadata.NumDelivered
			}
			if maxDeliver > 0 && delivered >= uint64(maxDeliver) {
				eventLog.With(errKey, procErr, "deliveries", delivered).
					ErrorContext(ctx, "identity event retries exhausted; terminating message")
				termIdentityMsg(ctx, msg, eventLog, "retries exhausted")
				return
			}
			delay := identityRetryDelay(delivered)
			eventLog.With(errKey, procErr, "deliveries", delivered, "retry_in", delay.String()).
				WarnContext(ctx, "identity event not applied, NAKing for retry")
			if nakErr := msg.NakWithDelay(delay); nakErr != nil {
				eventLog.With(errKey, nakErr).ErrorContext(ctx, "failed to NAK identity event")
			}
		}
	}
}

func ackIdentityMsg(ctx context.Context, msg jetstream.Msg, eventLog *slog.Logger) {
	if err := msg.Ack(); err != nil {
		eventLog.With(errKey, err).ErrorContext(ctx, "failed to ACK identity event")
	}
}

// termIdentityMsg terminates the message. The final-failure path routes here;
// it can move to a dead-letter stream once lfx-v1-sync-helper#247 lands.
func termIdentityMsg(ctx context.Context, msg jetstream.Msg, eventLog *slog.Logger, reason string) {
	if err := msg.TermWithReason(reason); err != nil {
		eventLog.With(errKey, err).ErrorContext(ctx, "failed to terminate identity event")
	}
}

// identityConsumerSpec ties one identity subject to its durable consumer,
// enable flag and processor.
type identityConsumerSpec struct {
	subject  string
	consumer string
	envVar   string
	enabled  bool
	proc     identityEventProcessor
}

// identityConsumerSpecs lists the identity handlers with their enable flags.
func identityConsumerSpecs(c *Config) []identityConsumerSpec {
	return []identityConsumerSpec{
		{identitySubjectEmailAdded, identityConsumerEmailAdded, "IDENTITY_EMAIL_ADDED_SYNC_ENABLED", c.IdentityEmailAddedSyncEnabled, processEmailAdded},
		{identitySubjectEmailRemoved, identityConsumerEmailRemoved, "IDENTITY_EMAIL_REMOVED_SYNC_ENABLED", c.IdentityEmailRemovedSyncEnabled, processEmailRemoved},
		{identitySubjectPrimaryEmailChanged, identityConsumerPrimaryEmailChanged, "IDENTITY_PRIMARY_EMAIL_SYNC_ENABLED", c.IdentityPrimaryEmailSyncEnabled, processPrimaryEmailChanged},
		{identitySubjectMeetingEmailChanged, identityConsumerMeetingEmailChanged, "IDENTITY_MEETING_EMAIL_SYNC_ENABLED", c.IdentityMeetingEmailSyncEnabled, processMeetingEmailChanged},
	}
}

// identityConsumerFilters returns the subjects a consumer is filtered to.
func identityConsumerFilters(info *jetstream.ConsumerInfo) []string {
	if info == nil {
		return nil
	}
	if info.Config.FilterSubject != "" {
		return []string{info.Config.FilterSubject}
	}
	return info.Config.FilterSubjects
}

// startIdentityEventConsumers binds and starts the consumer of every enabled
// identity handler and returns their consume contexts for draining. A paused
// handler's consumer is not bound, so its events stay in the stream. A
// consumer that cannot be bound, or whose filter is not its one subject, is
// logged at ERROR and skipped; the service and the other handlers keep running.
func startIdentityEventConsumers(ctx context.Context, js jetstream.JetStream, c *Config) []jetstream.ConsumeContext {
	var started []jetstream.ConsumeContext
	for _, spec := range identityConsumerSpecs(c) {
		specLog := logger.With("stream", identityEventsStreamName, "consumer", spec.consumer, "subject", spec.subject, "flag", spec.envVar)
		if !spec.enabled {
			specLog.Info("identity event handler paused; consumer not bound, events wait in the stream")
			continue
		}
		consumer, err := js.Consumer(ctx, identityEventsStreamName, spec.consumer)
		if err != nil {
			specLog.With(errKey, err).Error("cannot bind identity event consumer; handler not started")
			continue
		}
		info := consumer.CachedInfo()
		if filters := identityConsumerFilters(info); len(filters) != 1 || filters[0] != spec.subject {
			specLog.With("filters", filters).Error("identity event consumer is not filtered to its subject; handler not started")
			continue
		}
		// identityConsumerFilters returns no filter for a nil info, so info is
		// set here. Retries are bounded by the durable's own MaxDeliver.
		handler := newIdentityEventsIngestHandler(map[string]identityEventProcessor{spec.subject: spec.proc}, info.Config.MaxDeliver)
		consumerName := spec.consumer
		consumeCtx, err := consumer.Consume(handler, jetstream.PullMaxMessages(1), jetstream.ConsumeErrHandler(func(_ jetstream.ConsumeContext, err error) {
			logger.With(errKey, err, "consumer", consumerName).Error("identity event consumer error encountered")
		}))
		if err != nil {
			specLog.With(errKey, err).Error("cannot start identity event consumer; handler not started")
			continue
		}
		specLog.Info("identity event handler enabled")
		started = append(started, consumeCtx)
	}
	return started
}
