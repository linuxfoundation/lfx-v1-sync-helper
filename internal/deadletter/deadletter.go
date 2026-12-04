// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// Package deadletter holds the dead-letter stream contract shared by the
// lfx-v1-sync-helper service and the dynamodb-stream-consumer
// (lfx-self-serve-ops#2019).
//
// A message that a JetStream consumer cannot process, either because it is
// permanently bad or because its deliveries ran out, is published to the
// dead-letter stream before the source message is terminated. The record keeps
// the original payload and headers and adds the Header* fields below, so it
// can be inspected and replayed by following docs/dead-letter-runbook.md.
package deadletter

import (
	"context"
	"errors"
	"time"

	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	// StreamName is the JetStream stream that holds dead-letter records.
	StreamName = "dlq_v1_sync_helper"
	// SubjectPrefix is the subject namespace of this service's dead-letter
	// records. Other services use dlq.<service>.> so their dead-letter streams
	// never overlap.
	SubjectPrefix = "dlq.v1_sync_helper"
	// StreamMaxAge bounds how long a dead-letter record is kept. It is longer
	// than the source streams' 14 days so a record can still be inspected after
	// its source message has aged out.
	StreamMaxAge = 30 * 24 * time.Hour
	// DuplicateWindow lets a redelivered final attempt reuse the same
	// Nats-Msg-Id without writing a second record.
	DuplicateWindow = 2 * time.Minute
)

// Source identifies the consumer (or publisher) that produced a record. It is
// the last token of the record's subject.
type Source string

// Dead-letter sources.
const (
	SourceKV              Source = "kv"
	SourceWAL             Source = "wal"
	SourceDynamoDB        Source = "dynamodb"
	SourceCommitteeEvents Source = "committee_events"
	// SourceDynamoDBPublish is a DynamoDB stream record the
	// dynamodb-stream-consumer could not publish at all (lfx-self-serve-ops#1936).
	// The record carries a PublishFailure JSON body, not the original event.
	SourceDynamoDBPublish Source = "dynamodb_publish"
)

// Subject returns the dead-letter subject for source.
func Subject(source Source) string {
	return SubjectPrefix + "." + string(source)
}

// Class says why a message was dead-lettered.
type Class string

// Dead-letter classes.
const (
	// ClassPermanent is a message that can never succeed as sent (undecodable,
	// invalid, rejected for manual reconciliation). It was not retried.
	ClassPermanent Class = "permanent"
	// ClassExhausted is a message whose transient failure lasted through every
	// delivery the consumer allows.
	ClassExhausted Class = "exhausted"
)

// Headers added to every dead-letter record. The source message's own headers
// are copied over unchanged.
const (
	HeaderSubject        = "Lfx-Dlq-Subject"
	HeaderStream         = "Lfx-Dlq-Stream"
	HeaderConsumer       = "Lfx-Dlq-Consumer"
	HeaderStreamSeq      = "Lfx-Dlq-Stream-Seq"
	HeaderDeliveries     = "Lfx-Dlq-Deliveries"
	HeaderClass          = "Lfx-Dlq-Class"
	HeaderReason         = "Lfx-Dlq-Reason"
	HeaderError          = "Lfx-Dlq-Error"
	HeaderTime           = "Lfx-Dlq-Time"
	HeaderPayloadOmitted = "Lfx-Dlq-Payload-Omitted"
)

// MaxErrorLen bounds the HeaderError value so a long upstream error body
// cannot make the record itself unpublishable.
const MaxErrorLen = 1024

// TruncateError returns err's text cut to MaxErrorLen bytes ("" for nil).
func TruncateError(err error) string {
	if err == nil {
		return ""
	}
	s := err.Error()
	if len(s) > MaxErrorLen {
		s = s[:MaxErrorLen]
	}
	return s
}

// jsErrCodeMessageExceedsMaximum is the JetStream API error returned when a
// message is larger than the stream's MaxMsgSize.
const jsErrCodeMessageExceedsMaximum jetstream.ErrorCode = 10054

// IsMessageTooLarge reports whether a publish failed because the message is
// larger than the connection's max payload or the stream's MaxMsgSize.
func IsMessageTooLarge(err error) bool {
	if errors.Is(err, nats.ErrMaxPayload) {
		return true
	}
	var apiErr *jetstream.APIError
	return errors.As(err, &apiErr) && apiErr.ErrorCode == jsErrCodeMessageExceedsMaximum
}

// StreamConfig is the dead-letter stream definition. The Helm chart's
// natsResources.stream_dead_letter must match it.
func StreamConfig() jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:        StreamName,
		Description: "dead-lettered messages from lfx-v1-sync-helper (lfx-self-serve-ops#2019)",
		Subjects:    []string{SubjectPrefix + ".>"},
		Retention:   jetstream.LimitsPolicy,
		Storage:     jetstream.FileStorage,
		MaxAge:      StreamMaxAge,
		Duplicates:  DuplicateWindow,
		Compression: jetstream.S2Compression,
	}
}

// streamManager is the subset of jetstream.JetStream EnsureStream uses.
type streamManager interface {
	Stream(ctx context.Context, name string) (jetstream.Stream, error)
	CreateStream(ctx context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error)
}

// EnsureStream creates the dead-letter stream when it does not exist. An
// existing stream is left as it is, since the chart (through NACK) owns its
// configuration in deployed environments.
func EnsureStream(ctx context.Context, js streamManager) error {
	if _, err := js.Stream(ctx, StreamName); err == nil {
		return nil
	} else if !errors.Is(err, jetstream.ErrStreamNotFound) {
		return err
	}
	_, err := js.CreateStream(ctx, StreamConfig())
	if errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
		return nil
	}
	return err
}

// PublishFailure is the JSON body of a SourceDynamoDBPublish record: a
// DynamoDB stream record the dynamodb-stream-consumer could not publish. The
// event itself did not fit, so only identifiers and sizes are kept; replay
// re-reads the item from DynamoDB (see the runbook).
type PublishFailure struct {
	TableName      string         `json:"table_name"`
	ShardID        string         `json:"shard_id,omitempty"`
	SequenceNumber string         `json:"sequence_number,omitempty"`
	EventID        string         `json:"event_id,omitempty"`
	EventName      string         `json:"event_name,omitempty"`
	Keys           map[string]any `json:"keys,omitempty"`
	// KeysOmitted means the keys made this record too large and were dropped.
	KeysOmitted   bool      `json:"keys_omitted,omitempty"`
	ImagesOmitted []string  `json:"images_omitted,omitempty"`
	EncodedSize   int       `json:"encoded_size,omitempty"`
	MaxPayload    int64     `json:"max_payload,omitempty"`
	Reason        string    `json:"reason"`
	Error         string    `json:"error,omitempty"`
	Time          time.Time `json:"time"`
}
