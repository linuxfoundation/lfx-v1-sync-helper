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

// Identity events. The auth service publishes durable user-change events to
// the identity_events stream; this service applies the email ones to the v1
// user-service. The contract is lfx-v2-auth-service docs/events/identity.md.
const (
	identityEventsStreamName = "identity_events"

	identitySubjectEmailAdded          = "lfx-events.identity.email_added"
	identitySubjectEmailRemoved        = "lfx-events.identity.email_removed"
	identitySubjectPrimaryEmailChanged = "lfx-events.identity.primary_email_changed"
	identitySubjectMeetingEmailChanged = "lfx-events.identity.meeting_email_changed"

	// The chart owns this durable; the binary only binds to it.
	identityConsumerName  = "v1-sync-helper-identity"
	identitySubjectFilter = "lfx-events.identity.*"

	// identityEventsProcessingTimeout stays below the consumer's 30s AckWait,
	// so JetStream does not redeliver while a handler is still running. It
	// covers the wait for the per-user lock as well as the handler.
	identityEventsProcessingTimeout = 25 * time.Second
)

// identityRetryDelays are the NakWithDelay delays for the first, second and
// later failed deliveries of an event that cannot be applied yet or failed for
// an unclassified reason. Such an event is terminated after
// identityRetryLaterMaxDeliveries deliveries.
var identityRetryDelays = []time.Duration{2 * time.Second, 10 * time.Second, 30 * time.Second}

// identityUnavailableRetryDelays are the NakWithDelay delays while a
// dependency (the v1 user-service, the API gateway, the auth service or the v1
// database) is unavailable. These retries have no limit: the consumer is
// ordered (MaxAckPending 1), so it waits at the head of the stream until the
// dependency recovers instead of terminating every queued event in turn.
var identityUnavailableRetryDelays = []time.Duration{
	2 * time.Second, 10 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute, 5 * time.Minute,
}

const (
	// identityRetryLaterMaxDeliveries bounds the deliveries of an event that
	// is not failing because a dependency is unavailable (for example
	// errIdentityRetryLater or a v1 400). Its last delivery is terminated.
	identityRetryLaterMaxDeliveries = 5
	// identityUnavailableAlertDeliveries is the delivery count from which an
	// unavailable dependency is logged at ERROR ("identity sync blocked"), so
	// a log monitor can alert on a stalled stream.
	identityUnavailableAlertDeliveries = 5
)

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
	// errIdentityUnavailable marks a failure caused by an unavailable
	// dependency (a transport error, a v1 401/408/429/5xx, an auth service
	// "unavailable" reply or request failure, or a v1 database error). The
	// event is retried without a limit.
	errIdentityUnavailable = errors.New("identity sync dependency unavailable")
)

// isIdentityUnavailable reports whether a processing error means a dependency
// is unavailable, including a handler or lock wait that ran out of time.
func isIdentityUnavailable(err error) bool {
	return errors.Is(err, errIdentityUnavailable) || errors.Is(err, context.DeadlineExceeded)
}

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

// identityUserLocks serializes identity handlers per user (keyed by user.sub).
// It is process-wide; keep a single app replica to avoid concurrent writes
// from another pod or consumer during a rollout.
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

// identityRetryDelay picks the NAK delay from the delivery count, using the
// longer, capped schedule while a dependency is unavailable.
func identityRetryDelay(numDelivered uint64, unavailable bool) time.Duration {
	delays := identityRetryDelays
	if unavailable {
		delays = identityUnavailableRetryDelays
	}
	if numDelivered == 0 {
		return delays[0]
	}
	if idx := numDelivered - 1; idx < uint64(len(delays)) {
		return delays[idx]
	}
	return delays[len(delays)-1]
}

// newIdentityEventsIngestHandler returns the JetStream handler for identity
// events. procs maps a subject to its processor; maxDeliver is the bound
// consumer's MaxDeliver (0 or less means unlimited; the chart leaves it
// unlimited). Outcomes:
//   - success, stale or no v1 user: ACK;
//   - malformed envelope or data: ERROR log and ACK (permanent);
//   - errIdentityPermanent: ERROR log and TermWithReason;
//   - an unavailable dependency (isIdentityUnavailable): NakWithDelay (2s,
//     10s, 30s, 1m, 2m, then 5m) with no handler limit, logged at ERROR from
//     delivery identityUnavailableAlertDeliveries on;
//   - errIdentityRetryLater or any other error: NakWithDelay (2s, 10s, then
//     30s); on delivery identityRetryLaterMaxDeliveries, ERROR log and
//     TermWithReason.
//
// A consumer MaxDeliver above zero still terminates any error class on its
// last delivery, because the server would not redeliver it again.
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
			eventLog.DebugContext(ctx, "identity event has no handler, skipping")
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
			unavailable := isIdentityUnavailable(procErr)
			if (maxDeliver > 0 && delivered >= uint64(maxDeliver)) ||
				(!unavailable && delivered >= identityRetryLaterMaxDeliveries) {
				eventLog.With(errKey, procErr, "deliveries", delivered).
					ErrorContext(ctx, "identity event retries exhausted; terminating message")
				termIdentityMsg(ctx, msg, eventLog, "retries exhausted")
				return
			}
			delay := identityRetryDelay(delivered, unavailable)
			retryLog := eventLog.With(errKey, procErr, "deliveries", delivered, "retry_in", delay.String())
			if unavailable && delivered >= identityUnavailableAlertDeliveries {
				retryLog.ErrorContext(ctx, "identity sync blocked: dependency unavailable, retrying without limit")
			} else {
				retryLog.WarnContext(ctx, "identity event not applied, NAKing for retry")
			}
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
// a future dead-letter stream can retain failed events separately.
func termIdentityMsg(ctx context.Context, msg jetstream.Msg, eventLog *slog.Logger, reason string) {
	if err := msg.TermWithReason(reason); err != nil {
		eventLog.With(errKey, err).ErrorContext(ctx, "failed to terminate identity event")
	}
}

// identityEventProcessors returns the handlers for the wildcard consumer.
// Ignored additions are ACKed without reads or writes while Self Serve owns
// that write-back. They are not replayed when the ignore flag is cleared.
func identityEventProcessors(c *Config) map[string]identityEventProcessor {
	procs := map[string]identityEventProcessor{
		identitySubjectEmailAdded:          processEmailAdded,
		identitySubjectEmailRemoved:        processEmailRemoved,
		identitySubjectPrimaryEmailChanged: processPrimaryEmailChanged,
		identitySubjectMeetingEmailChanged: processMeetingEmailChanged,
	}
	if c.IdentitySyncIgnoreEmailAdds {
		procs[identitySubjectEmailAdded] = func(ctx context.Context, _ identityEvent) error {
			logger.DebugContext(ctx, "identity email addition ignored during Self Serve cutover")
			return nil
		}
	}
	return procs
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

// startIdentityEventConsumers binds the chart-owned wildcard durable when
// identity sync is enabled. A disabled consumer retains its position. Bind or
// filter failures are logged and leave the other subscriptions running.
func startIdentityEventConsumers(ctx context.Context, js jetstream.JetStream, c *Config) []jetstream.ConsumeContext {
	specLog := logger.With("stream", identityEventsStreamName, "consumer", identityConsumerName, "subject", identitySubjectFilter)
	if !c.IdentitySyncEnabled {
		specLog.Info("identity sync paused; consumer not bound, events wait in the stream")
		return nil
	}
	consumer, err := js.Consumer(ctx, identityEventsStreamName, identityConsumerName)
	if err != nil {
		specLog.With(errKey, err).Error("cannot bind identity event consumer; sync not started")
		return nil
	}
	info := consumer.CachedInfo()
	if filters := identityConsumerFilters(info); len(filters) != 1 || filters[0] != identitySubjectFilter {
		specLog.With("filters", filters).Error("identity event consumer is not filtered to the identity wildcard; sync not started")
		return nil
	}
	// MaxAckPending 1 keeps failed deliveries ahead of later event types.
	if info.Config.MaxAckPending != 1 {
		specLog.Error("identity event consumer must have maxAckPending 1; sync not started")
		return nil
	}
	handler := newIdentityEventsIngestHandler(identityEventProcessors(c), info.Config.MaxDeliver)
	consumeCtx, err := consumer.Consume(handler, jetstream.PullMaxMessages(1), jetstream.ConsumeErrHandler(func(_ jetstream.ConsumeContext, err error) {
		logger.With(errKey, err, "consumer", identityConsumerName).Error("identity event consumer error encountered")
	}))
	if err != nil {
		specLog.With(errKey, err).Error("cannot start identity event consumer; sync not started")
		return nil
	}
	specLog.Info("identity sync enabled")
	return []jetstream.ConsumeContext{consumeCtx}
}
