// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	committeeEventsStreamName   = "committee_events"
	committeeEventsConsumerName = "v1-sync-helper-committee-events-consumer"
	// Allow the v1 API's 60-second timeout plus five seconds of processing overhead.
	committeeEventsProcessingTimeout = 65 * time.Second
	// Leave headroom for ACK/NAK delivery after processing times out.
	committeeEventsAckWait = 90 * time.Second
	// A settings retry must allow an in-flight base create to finish first.
	committeeEventsMappingRetryDelay = committeeEventsProcessingTimeout + 5*time.Second
)

func committeeEventsConsumerConfig() jetstream.ConsumerConfig {
	subjects := []string{
		"lfx.committee.>",
		"lfx.committee_member.>",
		"lfx.committee_settings.>",
	}
	if cfg != nil && cfg.CommitteeReviewSyncEnabled {
		subjects = append(subjects, "lfx.committee-api.committee_review.recorded")
	}
	return jetstream.ConsumerConfig{
		Name:    committeeEventsConsumerName,
		Durable: committeeEventsConsumerName,
		// Only deliver new messages on first creation; the durable resumes its
		// existing checkpoint on restarts, including AckWait reconciliation.
		DeliverPolicy:  jetstream.DeliverNewPolicy,
		AckPolicy:      jetstream.AckExplicitPolicy,
		FilterSubjects: subjects,
		MaxDeliver:     3,
		AckWait:        committeeEventsAckWait,
		MaxAckPending:  100,
		Description:    "Indexer committee/committee-member/settings event consumer for v1-sync-helper",
	}
}

func consumeCommitteeEvents(consumer jetstream.Consumer, handler jetstream.MessageHandler) (jetstream.ConsumeContext, error) {
	// AckWait starts at server delivery, not when the serial callback begins.
	// Leave queued work on the server until this replica can process it.
	return consumer.Consume(handler, jetstream.PullMaxMessages(1), jetstream.ConsumeErrHandler(func(_ jetstream.ConsumeContext, err error) {
		logger.With(errKey, err).Error("committee-events consumer error encountered")
	}))
}

// committeeEventProcessor is a function that processes a single committee-stream event.
// Nil means success/permanent skip. errCommitteeCreateManual surfaces a permanent
// rejection before ACK; other errors request redelivery, with a delayed retry for
// tracked creates, failed org creates and org search errors, and eligible
// settings mapping races. On a message's final delivery the context carries
// withFinalCommitteeEventDelivery.
type committeeEventProcessor func(ctx context.Context, subject string, data []byte) error

// newCommitteeEventsIngestHandler returns a JetStream message handler for the
// committee-events stream. committeeProc handles lfx.committee.* subjects;
// memberProc handles lfx.committee_member.* and settingsProc handles indexer
// settings plus the committee-service old/new settings subject. On a transient error the
// message is NAKed so JetStream redelivers up to MaxDeliver times; on success or
// a permanent failure the message is ACKed.
func newCommitteeEventsIngestHandler(committeeProc, memberProc, settingsProc committeeEventProcessor) func(jetstream.Msg) {
	return func(msg jetstream.Msg) {
		subject := msg.Subject()
		data := msg.Data()

		// Keep the processing deadline below AckWait so JetStream does not
		// redeliver while a slow v1 API call is still in flight.
		ctx, cancel := context.WithTimeout(context.Background(), committeeEventsProcessingTimeout)
		defer cancel()
		metadata, metadataErr := msg.Metadata()
		finalDelivery := metadataErr == nil && metadata != nil &&
			metadata.NumDelivered >= uint64(committeeEventsConsumerConfig().MaxDeliver)
		if finalDelivery {
			ctx = withFinalCommitteeEventDelivery(ctx)
		}
		if finalDelivery || (metadataErr == nil && metadata != nil && metadata.NumDelivered > 1) {
			ctx = withCommitteeEventRedelivery(ctx)
		}

		var procErr error
		switch {
		case subject == "lfx.committee-api.committee_review.recorded":
			procErr = settingsProc(ctx, subject, data)
		case strings.HasPrefix(subject, "lfx.committee_settings."):
			procErr = settingsProc(ctx, subject, data)
		case strings.HasPrefix(subject, "lfx.committee_member."):
			procErr = memberProc(ctx, subject, data)
		case strings.HasPrefix(subject, "lfx.committee."):
			procErr = committeeProc(ctx, subject, data)
		default:
			logger.With("subject", subject).WarnContext(ctx, "committee-events consumer received unexpected subject, skipping")
		}

		if procErr != nil {
			eventLog := logger.With("subject", subject)
			var identity struct {
				ObjectID string `json:"object_id"`
			}
			if json.Unmarshal(data, &identity) == nil && identity.ObjectID != "" {
				eventLog = eventLog.With("object_id", identity.ObjectID)
			}
			// An invalid key is permanent: the key guard rejected it before any
			// NATS operation, and a redelivery would fail the same way
			// (lfx-self-serve-ops#1933).
			if errors.Is(procErr, ErrInvalidKey) {
				eventLog.With(errKey, procErr).ErrorContext(ctx, "committee-events message needs an invalid KV key, skipping")
				if err := msg.Ack(); err != nil {
					logger.With(errKey, err, "subject", subject).ErrorContext(ctx, "failed to ACK invalid-key event")
				}
				return
			}
			if errors.Is(procErr, errCommitteeCreateManual) {
				eventLog.With(errKey, procErr).ErrorContext(ctx, "committee create rejected for manual reconciliation")
				if err := msg.Ack(); err != nil {
					logger.With(errKey, err, "subject", subject).ErrorContext(ctx, "failed to ACK manual-reconciliation event")
				}
				return
			}
			if finalDelivery {
				eventLog.With("stream_sequence", metadata.Sequence.Stream, "deliveries", metadata.NumDelivered).
					ErrorContext(ctx, "committee-events retries exhausted; manual reconciliation required")
			}
			// Log before NAKing so the failure is visible even after MaxDeliver exhausts.
			eventLog.With(errKey, procErr).WarnContext(ctx, "transient processing error, NAKing committee-events message for retry")
			// Transient failure: NAK so JetStream redelivers up to MaxDeliver times.
			var nakErr error
			var future *reviewNotYetDue
			if errors.As(procErr, &future) {
				delay := time.Until(future.at) + time.Second
				if delay < time.Second {
					delay = time.Second
				}
				nakErr = msg.NakWithDelay(delay)
			} else if errors.Is(procErr, errCommitteeCreatePending) ||
				errors.Is(procErr, errV1OrgCreateFailed) || errors.Is(procErr, errV1OrgSearchFailed) ||
				errors.Is(procErr, errCommitteeMemberRefreshFailed) ||
				((strings.HasPrefix(subject, "lfx.committee_settings.") || subject == "lfx.committee-api.committee_review.recorded") && errors.Is(procErr, ErrKeyNotFound)) {
				// Settings can be indexed before a v2-originated committee has been
				// created in v1. Don't burn all three deliveries while that HTTP
				// request is in flight (it may use the full processing deadline).
				// Likewise, an org created by an earlier delivery may not be
				// visible in the v1 platform database yet, and a v1 database
				// outage during org resolution, or a committee-service outage
				// during a redelivered member update's re-read, needs time to
				// clear.
				nakErr = msg.NakWithDelay(committeeEventsMappingRetryDelay)
			} else {
				nakErr = msg.Nak()
			}
			if nakErr != nil {
				logger.With(errKey, nakErr, "subject", subject).ErrorContext(ctx, "failed to NAK committee-events message after processing error")
			}
			return
		}

		if err := msg.Ack(); err != nil {
			logger.With(errKey, err, "subject", subject).ErrorContext(ctx, "failed to ACK committee-events message")
		}
	}
}

type finalCommitteeEventDeliveryKey struct{}

// withFinalCommitteeEventDelivery marks ctx as processing a committee-events
// message on its last delivery (NumDelivered >= MaxDeliver): an error now
// exhausts its retries. Processors use it to degrade instead of dropping the
// event; see resolveOrgIDFromEventData.
func withFinalCommitteeEventDelivery(ctx context.Context) context.Context {
	return context.WithValue(ctx, finalCommitteeEventDeliveryKey{}, true)
}

// isFinalCommitteeEventDelivery reports whether ctx came from
// withFinalCommitteeEventDelivery.
func isFinalCommitteeEventDelivery(ctx context.Context) bool {
	final, _ := ctx.Value(finalCommitteeEventDeliveryKey{}).(bool)
	return final
}

type committeeEventRedeliveryKey struct{}

// withCommitteeEventRedelivery marks ctx as processing a committee-events
// message that was delivered before (NumDelivered > 1), or that is on its
// final delivery. A NAK, delayed or not, lets later messages run first, so
// the message's body may be older than the resource's current state; see
// refreshCommitteeMemberUpdateData.
func withCommitteeEventRedelivery(ctx context.Context) context.Context {
	return context.WithValue(ctx, committeeEventRedeliveryKey{}, true)
}

// isCommitteeEventRedelivery reports whether ctx came from
// withCommitteeEventRedelivery.
func isCommitteeEventRedelivery(ctx context.Context) bool {
	redelivery, _ := ctx.Value(committeeEventRedeliveryKey{}).(bool)
	return redelivery
}

// committeeEventsIngestHandler is the production JetStream handler for the committee-events stream.
var committeeEventsIngestHandler = newCommitteeEventsIngestHandler(processCommitteeIndexingEvent, processCommitteeMemberIndexingEvent, processCommitteeSettingsIndexingEvent)
