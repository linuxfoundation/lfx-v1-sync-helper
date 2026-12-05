// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/linuxfoundation/lfx-v1-sync-helper/internal/deadletter"
)

// Dead-letter handling for the JetStream consumers (lfx-self-serve-ops#2019).
//
// Every consumer handler ends in finishMsg, which applies one policy:
//
//   - success or an expected skip: ACK;
//   - a transient failure with deliveries left: NAK with jsRetryDelay;
//   - a permanent failure, or a transient failure on the last delivery:
//     publish a dead-letter record, then TermWithReason.
//
// If the dead-letter publish fails while deliveries remain, the message is
// NAKed so the next delivery tries again. On the last delivery the failure is
// ERROR-logged with every identifier and the message is terminated. A crash
// or an AckWait expiry on the last delivery is not captured, because the
// handler never regains control; see docs/dead-letter-runbook.md.

// jsMaxDeliver is the MaxDeliver of every durable consumer this service
// creates. The exhaustion check in finishMsg depends on it.
const jsMaxDeliver = 3

// deadLetterPublishTimeout bounds one dead-letter publish. It is detached from
// the handler's context, which may already be past its deadline.
const deadLetterPublishTimeout = 10 * time.Second

// jsRetryDelays are the NAK delays after the first and every later failed
// delivery. A var so tests can shrink them.
var jsRetryDelays = [2]time.Duration{2 * time.Second, 10 * time.Second}

// jsRetryDelay is the NAK delay before redelivery numDelivered+1.
func jsRetryDelay(numDelivered uint64) time.Duration {
	if numDelivered <= 1 {
		return jsRetryDelays[0]
	}
	return jsRetryDelays[1]
}

// dlqPublisher is the subset of jetstream.JetStream used to write
// dead-letter records.
type dlqPublisher interface {
	PublishMsg(ctx context.Context, msg *nats.Msg, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error)
}

// deadLetterPublisher is set to jsContext in main. While it is nil every
// dead-letter publish fails, so messages are NAKed (or, on the last delivery,
// terminated with an ERROR log) rather than silently ACKed.
var deadLetterPublisher dlqPublisher

var errDeadLetterUnconfigured = errors.New("dead-letter publisher is not configured")

type msgOutcomeKind int

const (
	outcomeAck msgOutcomeKind = iota
	outcomeRetry
	outcomePermanent
)

// msgOutcome is a handler's verdict on one delivery.
type msgOutcome struct {
	kind msgOutcomeKind
	// reason is a short, stable code (snake_case) recorded in the
	// dead-letter record and the TermWithReason reason. It must not carry
	// identifiers or PII.
	reason string
	cause  error
	// delay overrides jsRetryDelay for a retry.
	delay time.Duration
}

func ackOutcome() msgOutcome { return msgOutcome{kind: outcomeAck} }

func retryOutcome(cause error) msgOutcome {
	return msgOutcome{kind: outcomeRetry, cause: cause}
}

func retryAfterOutcome(delay time.Duration, cause error) msgOutcome {
	return msgOutcome{kind: outcomeRetry, cause: cause, delay: delay}
}

func permanentOutcome(reason string, cause error) msgOutcome {
	return msgOutcome{kind: outcomePermanent, reason: reason, cause: cause}
}

// finishMsg settles msg according to out. logAttrs are extra key/value pairs
// for the log lines (they must not include PII).
func finishMsg(ctx context.Context, msg jetstream.Msg, source deadletter.Source, out msgOutcome, logAttrs ...any) {
	log := logger.With("subject", truncateForLog(msg.Subject()), "dlq_source", string(source)).With(logAttrs...)

	md, mdErr := msg.Metadata()
	if mdErr != nil || md == nil {
		md = nil
		if out.kind != outcomeAck {
			log.With(errKey, mdErr).WarnContext(ctx, "JetStream message has no metadata; treating it as the last delivery")
		}
	}
	var deliveries uint64
	if md != nil {
		deliveries = md.NumDelivered
	}
	// Without metadata the delivery count is unknown. Treat it as the last
	// delivery so a failure is dead-lettered rather than NAKed until the server
	// drops it at MaxDeliver with no record.
	lastDelivery := md == nil || deliveries >= jsMaxDeliver

	var class deadletter.Class
	reason := out.reason
	switch out.kind {
	case outcomeAck:
		if err := msg.Ack(); err != nil {
			log.With(errKey, err).ErrorContext(ctx, "failed to ACK JetStream message")
		}
		return
	case outcomeRetry:
		if !lastDelivery {
			delay := out.delay
			if delay <= 0 {
				delay = jsRetryDelay(deliveries)
			}
			if err := msg.NakWithDelay(delay); err != nil {
				log.With(errKey, err).ErrorContext(ctx, "failed to NAK JetStream message for retry")
			} else {
				log.With("attempt", deliveries, "delay_seconds", delay.Seconds()).DebugContext(ctx, "NAKed JetStream message for retry")
			}
			return
		}
		class = deadletter.ClassExhausted
		if reason == "" {
			reason = "retries_exhausted"
		}
	case outcomePermanent:
		class = deadletter.ClassPermanent
		if reason == "" {
			reason = "permanent_error"
		}
	}

	if md != nil {
		log = log.With("stream", md.Stream, "consumer", md.Consumer, "stream_sequence", md.Sequence.Stream, "deliveries", deliveries)
	}
	log = log.With("dlq_class", string(class), "dlq_reason", reason)
	if out.cause != nil {
		log = log.With(errKey, out.cause)
	}

	if err := publishDeadLetter(ctx, msg, md, source, class, reason, out.cause); err != nil {
		if !lastDelivery {
			log.With("dlq_error", err).WarnContext(ctx, "dead-letter publish failed; NAKing for another attempt")
			if nakErr := msg.NakWithDelay(jsRetryDelay(deliveries)); nakErr != nil {
				log.With("nak_error", nakErr).ErrorContext(ctx, "failed to NAK JetStream message after dead-letter publish failure")
			}
			return
		}
		log.With("dlq_error", err).ErrorContext(ctx, "dead-letter publish failed; message dropped and must be reconciled manually")
	} else {
		log.ErrorContext(ctx, "JetStream message dead-lettered")
	}

	if err := msg.TermWithReason(reason); err != nil {
		log.With("term_error", err).ErrorContext(ctx, "failed to terminate dead-lettered JetStream message")
	}
}

// maxLoggedSubjectLen bounds the subject in log lines: an invalid-key message
// can carry a subject several KB long (lfx-self-serve-ops#1933).
const maxLoggedSubjectLen = 256

func truncateForLog(s string) string {
	if len(s) > maxLoggedSubjectLen {
		return s[:maxLoggedSubjectLen] + "...(truncated)"
	}
	return s
}

// publishDeadLetter writes msg to the dead-letter stream. A payload too large
// for the dead-letter stream is dropped (HeaderPayloadOmitted) so the record
// is still written; replay then fetches it from the source stream.
func publishDeadLetter(ctx context.Context, msg jetstream.Msg, md *jetstream.MsgMetadata, source deadletter.Source, class deadletter.Class, reason string, cause error) error {
	pub := deadLetterPublisher
	if pub == nil {
		return errDeadLetterUnconfigured
	}
	pubCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), deadLetterPublishTimeout)
	defer cancel()

	record := buildDeadLetterMsg(msg, md, source, class, reason, cause)
	_, err := pub.PublishMsg(pubCtx, record)
	if err != nil && deadletter.IsMessageTooLarge(err) && len(record.Data) > 0 {
		record.Data = nil
		record.Header.Set(deadletter.HeaderPayloadOmitted, "true")
		_, err = pub.PublishMsg(pubCtx, record)
	}
	return err
}

// buildDeadLetterMsg copies msg's payload and headers into a dead-letter
// record. JetStream directive headers (Nats-*) are dropped: an
// expected-sequence, rollup or TTL header meant for the source stream would
// make the dead-letter publish fail or misbehave.
func buildDeadLetterMsg(msg jetstream.Msg, md *jetstream.MsgMetadata, source deadletter.Source, class deadletter.Class, reason string, cause error) *nats.Msg {
	record := nats.NewMsg(deadletter.Subject(source))
	for k, v := range msg.Headers() {
		if strings.HasPrefix(strings.ToLower(k), "nats-") {
			continue
		}
		record.Header[k] = append([]string(nil), v...)
	}
	record.Data = msg.Data()

	record.Header.Set(deadletter.HeaderSubject, msg.Subject())
	record.Header.Set(deadletter.HeaderClass, string(class))
	record.Header.Set(deadletter.HeaderReason, reason)
	record.Header.Set(deadletter.HeaderTime, time.Now().UTC().Format(time.RFC3339Nano))
	if e := deadletter.TruncateError(cause); e != "" {
		record.Header.Set(deadletter.HeaderError, e)
	}
	if md != nil {
		record.Header.Set(deadletter.HeaderStream, md.Stream)
		record.Header.Set(deadletter.HeaderConsumer, md.Consumer)
		record.Header.Set(deadletter.HeaderStreamSeq, strconv.FormatUint(md.Sequence.Stream, 10))
		record.Header.Set(deadletter.HeaderDeliveries, strconv.FormatUint(md.NumDelivered, 10))
		if md.Stream != "" && md.Sequence.Stream != 0 {
			// One record per source message, even if a final delivery is
			// redelivered before it was terminated.
			record.Header.Set(nats.MsgIdHdr, md.Stream+":"+strconv.FormatUint(md.Sequence.Stream, 10))
		}
	}
	return record
}

// deadLetterFlag lets a handler deep inside the KV, WAL or DynamoDB paths mark
// the current message as permanently failed without changing its bool "retry"
// return value, and record why it asked for a retry. The message-level handler
// reads it in finishMsg's caller.
type deadLetterFlag struct {
	reason string
	cause  error
	// transientCause is the error behind the latest retry request. It becomes
	// the dead-letter record's error when the retries are exhausted.
	transientCause error
}

type deadLetterFlagKey struct{}

// withDeadLetterFlag returns a context carrying a fresh flag.
func withDeadLetterFlag(ctx context.Context) (context.Context, *deadLetterFlag) {
	flag := &deadLetterFlag{}
	return context.WithValue(ctx, deadLetterFlagKey{}, flag), flag
}

// flagPermanentFailure marks the message being handled by ctx as permanently
// failed, so it is dead-lettered instead of ACKed. reason is a short stable
// code without identifiers. The first flag wins. It is a no-op on a context
// without a flag (one-shot jobs, tests).
func flagPermanentFailure(ctx context.Context, reason string, cause error) {
	flag, ok := ctx.Value(deadLetterFlagKey{}).(*deadLetterFlag)
	if !ok || flag.reason != "" {
		return
	}
	flag.reason = reason
	flag.cause = cause
}

// noteTransientFailure records cause as the reason the message handled by ctx
// asks for a retry, so an exhausted dead letter carries it (Lfx-Dlq-Error). The
// latest cause wins. It is a no-op on a context without a flag.
func noteTransientFailure(ctx context.Context, cause error) {
	if flag, ok := ctx.Value(deadLetterFlagKey{}).(*deadLetterFlag); ok && cause != nil {
		flag.transientCause = cause
	}
}

// retryTransient records cause (see noteTransientFailure) and returns true, the
// bool handlers' "retry" value.
func retryTransient(ctx context.Context, cause error) bool {
	noteTransientFailure(ctx, cause)
	return true
}

// outcome turns a handler's retry decision and the flag into a msgOutcome. A
// retry takes precedence: if it exhausts, the message is dead-lettered anyway.
func (f *deadLetterFlag) outcome(shouldRetry bool) msgOutcome {
	switch {
	case shouldRetry:
		if f != nil {
			return retryOutcome(f.transientCause)
		}
		return retryOutcome(nil)
	case f != nil && f.reason != "":
		return permanentOutcome(f.reason, f.cause)
	default:
		return ackOutcome()
	}
}

// retryOrFlagPermanent returns true (retry) for a transient mapping-store
// error, and otherwise flags err as a permanent failure and returns false.
func retryOrFlagPermanent(ctx context.Context, reason string, err error) bool {
	if isTransientStoreErr(err) {
		return retryTransient(ctx, err)
	}
	flagPermanentFailure(ctx, reason, err)
	return false
}
