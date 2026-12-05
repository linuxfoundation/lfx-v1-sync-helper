// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The dynamodb-stream-consumer service.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	dynamostypes "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/linuxfoundation/lfx-v1-sync-helper/internal/deadletter"
)

// maxPublishBackoff caps the delay between retries of a record whose publish
// failed with a transient error.
const maxPublishBackoff = 60 * time.Second

// streamsAPI is the subset of the DynamoDB Streams client the consumer uses.
type streamsAPI interface {
	DescribeStream(ctx context.Context, params *dynamodbstreams.DescribeStreamInput, optFns ...func(*dynamodbstreams.Options)) (*dynamodbstreams.DescribeStreamOutput, error)
	GetShardIterator(ctx context.Context, params *dynamodbstreams.GetShardIteratorInput, optFns ...func(*dynamodbstreams.Options)) (*dynamodbstreams.GetShardIteratorOutput, error)
	GetRecords(ctx context.Context, params *dynamodbstreams.GetRecordsInput, optFns ...func(*dynamodbstreams.Options)) (*dynamodbstreams.GetRecordsOutput, error)
}

// msgPublisher is the subset of jetstream.JetStream the consumer uses to publish.
type msgPublisher interface {
	PublishMsg(ctx context.Context, msg *nats.Msg, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error)
}

// TableConsumer polls the DynamoDB stream for one table and publishes events to NATS.
type TableConsumer struct {
	tableName     string
	config        *Config
	dynClient     *dynamodb.Client
	streamsClient streamsAPI
	js            msgPublisher
	checkpointKV  jetstream.KeyValue
	logger        *slog.Logger
	// maxPayload is the largest message the consumer can publish (see
	// publishLimit). Records whose event cannot be encoded within it are
	// skipped rather than retried.
	maxPayload int64

	activeShards sync.Map // shardID -> struct{}, tracks goroutines already started
}

// Run starts the consumer loop: it discovers shards and periodically refreshes
// the list to catch new shards that appear when DynamoDB splits an existing shard.
func (c *TableConsumer) Run(ctx context.Context) error {
	streamARN, err := c.getStreamARN(ctx)
	if err != nil {
		return fmt.Errorf("failed to get stream ARN for table %q: %w", c.tableName, err)
	}

	c.logger.With("stream_arn", streamARN).Info("starting DynamoDB stream consumer")

	// Initial shard discovery.
	c.discoverShards(ctx, streamARN)

	ticker := time.NewTicker(c.config.ShardRefreshInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			c.discoverShards(ctx, streamARN)
		}
	}
}

// getStreamARN calls DescribeTable and returns the LatestStreamArn.
func (c *TableConsumer) getStreamARN(ctx context.Context) (string, error) {
	out, err := c.dynClient.DescribeTable(ctx, &dynamodb.DescribeTableInput{
		TableName: aws.String(c.tableName),
	})
	if err != nil {
		return "", fmt.Errorf("DescribeTable failed: %w", err)
	}
	if out.Table.LatestStreamArn == nil {
		return "", fmt.Errorf("table %q does not have DynamoDB Streams enabled", c.tableName)
	}
	return *out.Table.LatestStreamArn, nil
}

// discoverShards calls DescribeStream (with pagination) and starts a goroutine for
// each shard that doesn't already have an active consumer goroutine.
//
// Note: DynamoDB Streams preserves item-level order within a shard, but there is no
// ordering guarantee across shards. When a shard splits, child shards contain newer
// records than the parent. For strict ordering, you would need to finish parent shards
// before starting children. For this use case (eventual-consistency sync), we accept
// that concurrent shard consumers may deliver events slightly out of order across splits.
func (c *TableConsumer) discoverShards(ctx context.Context, streamARN string) {
	var lastShardID *string

	for {
		input := &dynamodbstreams.DescribeStreamInput{
			StreamArn: aws.String(streamARN),
		}
		if lastShardID != nil {
			input.ExclusiveStartShardId = lastShardID
		}

		out, err := c.streamsClient.DescribeStream(ctx, input)
		if err != nil {
			c.logger.With(errKey, err).Error("failed to describe DynamoDB stream")
			return
		}

		for _, shard := range out.StreamDescription.Shards {
			shardID := *shard.ShardId
			// LoadOrStore returns loaded=true if the key already existed.
			if _, loaded := c.activeShards.LoadOrStore(shardID, struct{}{}); !loaded {
				c.logger.With("shard_id", shardID).Debug("discovered shard, starting consumer")
				go c.runShardConsumer(ctx, streamARN, shard)
			}
		}

		if out.StreamDescription.LastEvaluatedShardId == nil {
			break
		}
		lastShardID = out.StreamDescription.LastEvaluatedShardId
	}
}

// runShardConsumer polls one DynamoDB stream shard until it is exhausted or the
// context is cancelled. Checkpoints are stored in the NATS KV bucket keyed as
// "{tableName}.{shardID}" and hold the last-successfully-published sequence number.
func (c *TableConsumer) runShardConsumer(ctx context.Context, streamARN string, shard dynamostypes.Shard) {
	shardID := *shard.ShardId
	defer c.activeShards.Delete(shardID)

	log := c.logger.With("shard_id", shardID)
	log.Info("shard consumer started")

	iterator, err := c.getInitialIterator(ctx, streamARN, shardID)
	if err != nil {
		log.With(errKey, err).Error("failed to get initial shard iterator")
		return
	}

	checkpointKey := fmt.Sprintf("%s.%s", c.tableName, shardID)

	for iterator != nil {
		if ctx.Err() != nil {
			return
		}

		out, err := c.streamsClient.GetRecords(ctx, &dynamodbstreams.GetRecordsInput{
			ShardIterator: iterator,
		})
		if err != nil {
			// If the iterator expired, try to resume from the last checkpoint.
			var expiredErr *dynamostypes.ExpiredIteratorException
			if errors.As(err, &expiredErr) {
				log.Warn("shard iterator expired, resuming from checkpoint")
				iterator, err = c.getInitialIterator(ctx, streamARN, shardID)
				if err != nil {
					log.With(errKey, err).Error("failed to resume shard iterator after expiry")
					return
				}
				continue
			}
			// The iterator points at records that have aged out of the stream:
			// continue from the oldest record still available.
			var trimmedErr *dynamostypes.TrimmedDataAccessException
			if errors.As(err, &trimmedErr) {
				gapLog := log.With(errKey, err)
				if entry, getErr := c.checkpointKV.Get(ctx, checkpointKey); getErr == nil {
					gapLog = gapLog.With("stale_checkpoint", string(entry.Value()))
				}
				gapLog.Error("shard iterator points past stream retention; resuming from TRIM_HORIZON, records were lost")
				iterator, err = c.getIterator(ctx, streamARN, shardID, dynamostypes.ShardIteratorTypeTrimHorizon, nil)
				if err != nil {
					log.With(errKey, err).Error("failed to get TRIM_HORIZON shard iterator")
					return
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(c.config.PollInterval):
				}
				continue
			}
			log.With(errKey, err).Error("GetRecords failed")
			// Back off before retrying to avoid hammering the API on persistent errors.
			select {
			case <-ctx.Done():
				return
			case <-time.After(c.config.PollInterval * 5):
			}
			continue
		}

		for _, record := range out.Records {
			if !c.handleRecord(ctx, log, checkpointKey, record) {
				return
			}
		}

		iterator = out.NextShardIterator

		if len(out.Records) == 0 {
			// Caught up; wait before polling again.
			select {
			case <-ctx.Done():
				return
			case <-time.After(c.config.PollInterval):
			}
		}
	}

	// NextShardIterator being nil means the shard has been closed (no more records).
	log.Info("shard exhausted")
}

// handleRecord publishes one record and advances the shard checkpoint past it.
// Transient publish errors are retried in place with exponential backoff, so
// records behind it wait rather than being skipped. A record that can never be
// published (see isPermanentPublishError) is written to the dead-letter stream
// (lfx-self-serve-ops#2019) and then skipped, so it cannot stall the shard; the
// checkpoint only advances once the dead-letter record is stored. It returns
// false only when ctx is cancelled before the record is handled.
func (c *TableConsumer) handleRecord(ctx context.Context, log *slog.Logger, checkpointKey string, record dynamostypes.Record) bool {
	shardID := strings.TrimPrefix(checkpointKey, c.tableName+".")
	if record.Dynamodb == nil || record.Dynamodb.SequenceNumber == nil {
		log.With("event_id", aws.ToString(record.EventID), "event_name", string(record.EventName)).
			Error("skipping DynamoDB stream record without a sequence number")
		failure := deadletter.PublishFailure{
			TableName: c.tableName, ShardID: shardID,
			EventID: aws.ToString(record.EventID), EventName: string(record.EventName),
			Reason: "missing_sequence_number",
		}
		if record.Dynamodb != nil {
			failure.Keys = convertImage(record.Dynamodb.Keys)
		}
		return c.deadLetter(ctx, log, failure)
	}
	seqNum := *record.Dynamodb.SequenceNumber
	backoff := c.config.PollInterval

	for {
		event, size, err := c.publishRecord(ctx, record)
		switch {
		case err == nil:
			if len(event.ImagesOmitted) > 0 {
				log.With("sequence_number", seqNum, "event_id", event.EventID, "event_name", event.EventName,
					"keys", event.Keys, "images_omitted", event.ImagesOmitted, "encoded_size", size, "max_payload", c.maxPayload).
					Warn("published DynamoDB stream record without images that exceed the NATS max payload")
			}
		case isPermanentPublishError(err):
			// Deliberately not retried: this record would block every later
			// record in the shard, including REMOVE events, until it ages out.
			log.With(errKey, err, "sequence_number", seqNum, "event_id", event.EventID, "event_name", event.EventName,
				"keys", event.Keys, "images_omitted", event.ImagesOmitted, "encoded_size", size, "max_payload", c.maxPayload).
				Error("skipping unpublishable DynamoDB stream record; dead-lettering it for manual reconciliation")
			if !c.deadLetter(ctx, log, deadletter.PublishFailure{
				TableName: c.tableName, ShardID: shardID, SequenceNumber: seqNum,
				EventID: event.EventID, EventName: event.EventName, Keys: event.Keys,
				ImagesOmitted: event.ImagesOmitted, EncodedSize: size, MaxPayload: c.maxPayload,
				Reason: "unpublishable_record", Error: deadletter.TruncateError(err),
			}) {
				return false
			}
		default:
			if ctx.Err() != nil {
				return false
			}
			log.With(errKey, err, "sequence_number", seqNum, "retry_in", backoff.String()).
				Error("failed to publish record; retrying")
			if !sleepCtx(ctx, backoff) {
				return false
			}
			backoff = min(backoff*2, maxPublishBackoff)
			continue
		}

		if _, putErr := c.checkpointKV.Put(ctx, checkpointKey, []byte(seqNum)); putErr != nil {
			log.With(errKey, putErr, "sequence_number", seqNum).Warn("failed to update checkpoint")
		}
		return true
	}
}

// deadLetter publishes failure to the dead-letter subject, retrying transient
// errors with the same backoff as handleRecord, so a record is never skipped
// without a durable trace. A record whose keys make the dead-letter message
// itself too large is retried once without them. It returns false only when
// ctx is cancelled first.
func (c *TableConsumer) deadLetter(ctx context.Context, log *slog.Logger, failure deadletter.PublishFailure) bool {
	failure.Time = time.Now().UTC()
	backoff := c.config.PollInterval
	for {
		msg, err := c.deadLetterMsg(failure)
		if err == nil {
			_, err = c.js.PublishMsg(ctx, msg)
		}
		if err != nil && deadletter.IsMessageTooLarge(err) && len(failure.Keys) > 0 {
			failure.Keys = nil
			failure.KeysOmitted = true
			continue
		}
		if err == nil {
			log.With("sequence_number", failure.SequenceNumber, "event_id", failure.EventID,
				"dlq_reason", failure.Reason, "dlq_subject", c.config.DLQSubject).
				Error("DynamoDB stream record dead-lettered")
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		log.With(errKey, err, "sequence_number", failure.SequenceNumber, "retry_in", backoff.String()).
			Error("failed to dead-letter DynamoDB stream record; retrying")
		if !sleepCtx(ctx, backoff) {
			return false
		}
		backoff = min(backoff*2, maxPublishBackoff)
	}
}

// deadLetterMsg builds the dead-letter message for failure.
func (c *TableConsumer) deadLetterMsg(failure deadletter.PublishFailure) (*nats.Msg, error) {
	data, err := json.Marshal(failure)
	if err != nil {
		return nil, err
	}
	msg := nats.NewMsg(c.config.DLQSubject)
	msg.Data = data
	msg.Header.Set(deadletter.HeaderClass, string(deadletter.ClassPermanent))
	msg.Header.Set(deadletter.HeaderReason, failure.Reason)
	msg.Header.Set(deadletter.HeaderTime, failure.Time.Format(time.RFC3339Nano))
	if failure.Error != "" {
		msg.Header.Set(deadletter.HeaderError, failure.Error)
	}
	// DynamoDB scopes sequence numbers to a shard, so the shard is part of the
	// id: two shards' failures must never be deduplicated into one record.
	var id string
	switch {
	case failure.SequenceNumber != "":
		id = failure.ShardID + ":" + failure.SequenceNumber
	case failure.EventID != "":
		id = "event:" + failure.EventID
	}
	if id != "" {
		msg.Header.Set(nats.MsgIdHdr, string(deadletter.SourceDynamoDBPublish)+":"+failure.TableName+":"+id)
	}
	return msg, nil
}

// sleepCtx waits for d, returning false if ctx is cancelled first.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// getInitialIterator returns a shard iterator, resuming from the last checkpoint
// if one exists, or from TRIM_HORIZON / LATEST depending on config.
func (c *TableConsumer) getInitialIterator(ctx context.Context, streamARN, shardID string) (*string, error) {
	checkpointKey := fmt.Sprintf("%s.%s", c.tableName, shardID)

	var iteratorType dynamostypes.ShardIteratorType
	var sequenceNumber *string

	entry, err := c.checkpointKV.Get(ctx, checkpointKey)
	switch {
	case err == nil:
		seq := string(entry.Value())
		sequenceNumber = &seq
		iteratorType = dynamostypes.ShardIteratorTypeAfterSequenceNumber
	case errors.Is(err, jetstream.ErrKeyNotFound):
		if c.config.StartFromLatest {
			iteratorType = dynamostypes.ShardIteratorTypeLatest
		} else {
			iteratorType = dynamostypes.ShardIteratorTypeTrimHorizon
		}
	default:
		c.logger.With(errKey, err, "shard_id", shardID).Warn("failed to read checkpoint; falling back to TRIM_HORIZON")
		iteratorType = dynamostypes.ShardIteratorTypeTrimHorizon
	}

	iterator, err := c.getIterator(ctx, streamARN, shardID, iteratorType, sequenceNumber)
	var trimmedErr *dynamostypes.TrimmedDataAccessException
	if sequenceNumber != nil && errors.As(err, &trimmedErr) {
		// The checkpoint is older than the stream's retention (24 hours), so the
		// records after it are gone. Resume from the oldest available record
		// rather than failing on every restart, and report the gap so that
		// missed changes (deletions especially) can be reconciled.
		c.logger.With(errKey, err, "shard_id", shardID, "stale_checkpoint", *sequenceNumber).
			Error("checkpoint is older than stream retention; resuming from TRIM_HORIZON, records were lost")
		return c.getIterator(ctx, streamARN, shardID, dynamostypes.ShardIteratorTypeTrimHorizon, nil)
	}
	return iterator, err
}

// getIterator calls GetShardIterator for the given position.
func (c *TableConsumer) getIterator(ctx context.Context, streamARN, shardID string, iteratorType dynamostypes.ShardIteratorType, sequenceNumber *string) (*string, error) {
	input := &dynamodbstreams.GetShardIteratorInput{
		StreamArn:         aws.String(streamARN),
		ShardId:           aws.String(shardID),
		ShardIteratorType: iteratorType,
		SequenceNumber:    sequenceNumber,
	}

	out, err := c.streamsClient.GetShardIterator(ctx, input)
	if err != nil {
		return nil, fmt.Errorf("GetShardIterator failed: %w", err)
	}
	return out.ShardIterator, nil
}
