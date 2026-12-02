// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The dynamodb-stream-consumer service.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	dynamostypes "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// publishHeaderHeadroom is reserved out of the connection's max payload for the
// message headers (Nats-Msg-Id) and protocol framing, which the NATS client
// counts against the same limit as the body.
const publishHeaderHeadroom = 512

// jsErrCodeMessageExceedsMaximum is the JetStream API error returned when a
// message is larger than the stream's MaxMsgSize.
const jsErrCodeMessageExceedsMaximum jetstream.ErrorCode = 10054

// Event image names, as reported in DynamoDBStreamEvent.ImagesOmitted.
const (
	imageNew = "new_image"
	imageOld = "old_image"
)

var (
	// errRecordTooLarge means the record cannot fit in one NATS message, even
	// after dropping the images the sync-helper does not need. Retrying cannot
	// succeed.
	errRecordTooLarge = errors.New("record exceeds the maximum publishable message size")
	// errRecordUnencodable means the record cannot be turned into an event.
	// Retrying cannot succeed.
	errRecordUnencodable = errors.New("record cannot be encoded")
)

// DynamoDBStreamEvent is the event payload published to NATS for each DynamoDB stream record.
type DynamoDBStreamEvent struct {
	EventID                 string    `json:"event_id"`
	EventName               string    `json:"event_name"` // INSERT, MODIFY, REMOVE
	TableName               string    `json:"table_name"`
	SequenceNumber          string    `json:"sequence_number"`
	ApproximateCreationTime time.Time `json:"approximate_creation_time"`
	// Keys contains only the primary key attribute(s) of the item (partition key +
	// optional sort key). Consumers can use this to construct a stable record
	// identifier without needing to know the full item schema.
	Keys     map[string]interface{} `json:"keys,omitempty"`
	NewImage map[string]interface{} `json:"new_image,omitempty"`
	OldImage map[string]interface{} `json:"old_image,omitempty"`
	// ImagesOmitted lists the images ("new_image", "old_image") that the record
	// carried but that were dropped so the event fits in one NATS message.
	ImagesOmitted []string `json:"images_omitted,omitempty"`
}

// publishRecord converts a DynamoDB stream record to a DynamoDBStreamEvent and
// publishes it to NATS. It returns the event as published and its encoded size.
// Errors for which isPermanentPublishError is true will fail the same way on
// every retry.
func (c *TableConsumer) publishRecord(ctx context.Context, record dynamostypes.Record) (DynamoDBStreamEvent, int, error) {
	event, err := buildEvent(c.tableName, record)
	if err != nil {
		return event, 0, err
	}

	data, err := encodeForPublish(&event, c.maxPayload)
	if err != nil {
		return event, len(data), err
	}

	subject := subjectForTable(c.config.NATSSubjectPrefix, c.tableName)

	msg := &nats.Msg{
		Subject: subject,
		Data:    data,
		Header:  nats.Header{},
	}
	// Use the sequence number as the deduplication ID so NATS won't re-deliver
	// if we restart and re-read records we already published.
	msg.Header.Set("Nats-Msg-Id", event.SequenceNumber)

	if _, err := c.js.PublishMsg(ctx, msg); err != nil {
		return event, len(data), fmt.Errorf("failed to publish to NATS subject %s: %w", subject, err)
	}

	c.logger.With("subject", subject, "event_name", event.EventName, "sequence_number", event.SequenceNumber).
		DebugContext(ctx, "published DynamoDB stream event")

	return event, len(data), nil
}

// buildEvent converts a DynamoDB stream record to a DynamoDBStreamEvent.
func buildEvent(tableName string, record dynamostypes.Record) (DynamoDBStreamEvent, error) {
	event := DynamoDBStreamEvent{
		EventName: string(record.EventName),
		TableName: tableName,
	}
	if record.EventID != nil {
		event.EventID = *record.EventID
	}
	if record.Dynamodb == nil {
		return event, fmt.Errorf("%w: record has nil Dynamodb field", errRecordUnencodable)
	}
	if record.Dynamodb.SequenceNumber != nil {
		event.SequenceNumber = *record.Dynamodb.SequenceNumber
	}
	event.Keys = convertImage(record.Dynamodb.Keys)
	event.NewImage = convertImage(record.Dynamodb.NewImage)
	event.OldImage = convertImage(record.Dynamodb.OldImage)
	if record.Dynamodb.ApproximateCreationDateTime != nil {
		event.ApproximateCreationTime = *record.Dynamodb.ApproximateCreationDateTime
	}
	return event, nil
}

// encodeForPublish JSON-encodes the event so that it fits within limit bytes
// (headers included). When the full event is too large it drops, in order, the
// images the sync-helper does not read: OldImage for INSERT/MODIFY (only
// NewImage is applied), then NewImage for REMOVE (only OldImage is used), and
// finally OldImage for REMOVE (the sync-helper soft-deletes the stored entry
// from Keys alone). Dropped images are listed in event.ImagesOmitted. If the
// event is still too large, it returns errRecordTooLarge with the smallest
// encoding it tried. A limit of zero or less disables the size check.
func encodeForPublish(event *DynamoDBStreamEvent, limit int64) ([]byte, error) {
	encode := func() ([]byte, error) {
		data, err := json.Marshal(event)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", errRecordUnencodable, err)
		}
		return data, nil
	}
	fits := func(data []byte) bool {
		return limit <= 0 || int64(len(data))+publishHeaderHeadroom <= limit
	}

	data, err := encode()
	if err != nil || fits(data) {
		return data, err
	}

	var drops []string
	if strings.EqualFold(event.EventName, string(dynamostypes.OperationTypeRemove)) {
		drops = []string{imageNew, imageOld}
	} else {
		drops = []string{imageOld}
	}

	for _, image := range drops {
		switch image {
		case imageNew:
			if event.NewImage == nil {
				continue
			}
			event.NewImage = nil
		case imageOld:
			if event.OldImage == nil {
				continue
			}
			event.OldImage = nil
		}
		event.ImagesOmitted = append(event.ImagesOmitted, image)

		if data, err = encode(); err != nil || fits(data) {
			return data, err
		}
	}

	return data, fmt.Errorf("%w: %d bytes encoded, limit %d", errRecordTooLarge, len(data), limit)
}

// publishLimit returns the largest message the consumer can publish: the
// connection's max payload, or the stream's MaxMsgSize when that is smaller.
// A MaxMsgSize of zero or less means the stream sets no limit.
func publishLimit(maxPayload int64, streamMaxMsgSize int32) int64 {
	if streamMaxMsgSize > 0 && (maxPayload <= 0 || int64(streamMaxMsgSize) < maxPayload) {
		return int64(streamMaxMsgSize)
	}
	return maxPayload
}

// isPermanentPublishError reports whether a publishRecord error is specific to
// the record, so that retrying it can never succeed.
func isPermanentPublishError(err error) bool {
	if errors.Is(err, errRecordTooLarge) || errors.Is(err, errRecordUnencodable) || errors.Is(err, nats.ErrMaxPayload) {
		return true
	}
	var apiErr *jetstream.APIError
	return errors.As(err, &apiErr) && apiErr.ErrorCode == jsErrCodeMessageExceedsMaximum
}

// subjectForTable constructs a NATS subject for the given table name, sanitizing
// any characters that have special meaning in NATS subjects (dots become underscores).
func subjectForTable(prefix, tableName string) string {
	safe := strings.NewReplacer(".", "_", " ", "_").Replace(tableName)
	return prefix + "." + safe
}

// convertImage converts a map of DynamoDB stream AttributeValue types to
// a plain map[string]interface{} suitable for JSON serialization.
func convertImage(image map[string]dynamostypes.AttributeValue) map[string]interface{} {
	if len(image) == 0 {
		return nil
	}
	result := make(map[string]interface{}, len(image))
	for k, v := range image {
		result[k] = convertAttributeValue(v)
	}
	return result
}

// convertAttributeValue recursively converts a DynamoDB stream AttributeValue to a Go native value.
func convertAttributeValue(av dynamostypes.AttributeValue) interface{} {
	switch v := av.(type) {
	case *dynamostypes.AttributeValueMemberS:
		return v.Value
	case *dynamostypes.AttributeValueMemberN:
		// Use json.Number to preserve the exact string representation from DynamoDB.
		// This avoids float64 formatting issues (e.g. 93543926373 becoming 9.35e+10)
		// which would corrupt KV keys built from numeric primary keys.
		// json.Number marshals to JSON as a bare number, not a quoted string.
		return json.Number(v.Value)
	case *dynamostypes.AttributeValueMemberBOOL:
		return v.Value
	case *dynamostypes.AttributeValueMemberNULL:
		return nil
	case *dynamostypes.AttributeValueMemberM:
		m := make(map[string]interface{}, len(v.Value))
		for k, mv := range v.Value {
			m[k] = convertAttributeValue(mv)
		}
		return m
	case *dynamostypes.AttributeValueMemberL:
		l := make([]interface{}, len(v.Value))
		for i, lv := range v.Value {
			l[i] = convertAttributeValue(lv)
		}
		return l
	case *dynamostypes.AttributeValueMemberSS:
		return v.Value
	case *dynamostypes.AttributeValueMemberNS:
		nums := make([]float64, 0, len(v.Value))
		for _, n := range v.Value {
			f, err := strconv.ParseFloat(n, 64)
			if err == nil {
				nums = append(nums, f)
			}
		}
		return nums
	case *dynamostypes.AttributeValueMemberB:
		return v.Value
	case *dynamostypes.AttributeValueMemberBS:
		return v.Value
	default:
		return nil
	}
}
