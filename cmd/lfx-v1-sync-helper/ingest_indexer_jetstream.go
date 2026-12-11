// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linuxfoundation/lfx-v1-sync-helper/internal/deadletter"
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
		MaxDeliver:     jsMaxDeliver,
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

// errInvalidIndexingEvent marks a committee-stream event (or its body) that
// cannot be decoded. It is permanent and dead-lettered (reason invalid_event).
var errInvalidIndexingEvent = errors.New("invalid indexing event")

// errInvalidIndexingEventID is returned when an event id or uid field that
// becomes a KV key is not a canonical UUID (lfx-self-serve-ops#1933). It wraps
// ErrInvalidKey, so it is dead-lettered with reason invalid_key.
var errInvalidIndexingEventID = fmt.Errorf("%w: indexing event id is not a UUID", ErrInvalidKey)

// invalidIndexingEvent wraps a decode error as errInvalidIndexingEvent.
func invalidIndexingEvent(err error) error {
	return fmt.Errorf("%w: %v", errInvalidIndexingEvent, err)
}

// committeeEventProcessor is a function that processes a single committee-stream event.
// Nil means success or an expected skip. errInvalidIndexingEvent, ErrInvalidKey and
// errCommitteeCreateManual are permanent and dead-lettered; other errors request redelivery, with a delayed retry
// for tracked creates and eligible settings mapping races, and are dead-lettered
// once the last delivery fails.
type committeeEventProcessor func(ctx context.Context, subject string, data []byte) error

// newCommitteeEventsIngestHandler returns a JetStream message handler for the
// committee-events stream. committeeProc handles lfx.committee.* subjects;
// memberProc handles lfx.committee_member.* and settingsProc handles indexer
// settings plus the committee-service old/new settings subject. On success the
// message is ACKed; on a transient error it is NAKed so JetStream redelivers
// it, up to MaxDeliver times; a permanent failure, or a transient one on the
// last delivery, is dead-lettered and terminated (see finishMsg).
func newCommitteeEventsIngestHandler(committeeProc, memberProc, settingsProc committeeEventProcessor) func(jetstream.Msg) {
	return func(msg jetstream.Msg) {
		subject := msg.Subject()
		data := msg.Data()

		// Keep the processing deadline below AckWait so JetStream does not
		// redeliver while a slow v1 API call is still in flight.
		ctx, cancel := context.WithTimeout(context.Background(), committeeEventsProcessingTimeout)
		defer cancel()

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

		if procErr == nil {
			finishMsg(ctx, msg, deadletter.SourceCommitteeEvents, ackOutcome())
			return
		}

		var attrs []any
		var identity struct {
			ObjectID string `json:"object_id"`
		}
		if json.Unmarshal(data, &identity) == nil && identity.ObjectID != "" {
			attrs = append(attrs, "object_id", truncateForLog(identity.ObjectID))
		}
		var outcome msgOutcome
		var future *reviewNotYetDue
		switch {
		case errors.Is(procErr, errInvalidIndexingEvent):
			// An undecodable event or body: a redelivery would fail the same way.
			outcome = permanentOutcome("invalid_event", procErr)
		case errors.Is(procErr, ErrInvalidKey):
			// An invalid key is permanent: the key guard rejected it before any
			// NATS operation, and a redelivery would fail the same way
			// (lfx-self-serve-ops#1933).
			outcome = permanentOutcome("invalid_key", procErr)
		case errors.Is(procErr, errCommitteeCreateManual):
			// Rejected for manual reconciliation: dead-letter it so the
			// decision is recorded and alerted on, not only logged.
			outcome = permanentOutcome("manual_reconciliation", procErr)
		case errors.As(procErr, &future):
			// A review stamped ahead of the server clock is retried once it is due.
			delay := time.Until(future.at) + time.Second
			if delay < time.Second {
				delay = time.Second
			}
			logger.With(errKey, procErr, "subject", subject).With(attrs...).WarnContext(ctx, "committee review not yet due, NAKing for a delayed retry")
			outcome = retryAfterOutcome(delay, procErr)
		case errors.Is(procErr, errCommitteeCreatePending) ||
			((strings.HasPrefix(subject, "lfx.committee_settings.") || subject == "lfx.committee-api.committee_review.recorded") && errors.Is(procErr, ErrKeyNotFound)):
			// Settings can be indexed before a v2-originated committee has been
			// created in v1. Don't burn all three deliveries while that HTTP
			// request is in flight (it may use the full processing deadline).
			logger.With(errKey, procErr, "subject", subject).With(attrs...).WarnContext(ctx, "committee-events mapping not ready, NAKing for a delayed retry")
			outcome = retryAfterOutcome(committeeEventsMappingRetryDelay, procErr)
		default:
			// Log before NAKing so each failed attempt is visible.
			logger.With(errKey, procErr, "subject", subject).With(attrs...).WarnContext(ctx, "transient processing error, NAKing committee-events message for retry")
			outcome = retryOutcome(procErr)
		}
		// On the last delivery a retry outcome is dead-lettered (class
		// "exhausted") instead of being dropped by MaxDeliver.
		finishMsg(ctx, msg, deadletter.SourceCommitteeEvents, outcome, attrs...)
	}
}

// committeeEventsIngestHandler is the production JetStream handler for the committee-events stream.
var committeeEventsIngestHandler = newCommitteeEventsIngestHandler(processCommitteeIndexingEvent, processCommitteeMemberIndexingEvent, processCommitteeSettingsIndexingEvent)
