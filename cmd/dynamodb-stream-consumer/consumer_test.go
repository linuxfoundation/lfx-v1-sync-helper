// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	dynamostypes "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
	"github.com/nats-io/nats-server/v2/server"
	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/linuxfoundation/lfx-v1-sync-helper/internal/deadletter"
)

const (
	testMaxPayload = 4096
	testTable      = "itx-test"
	testShard      = "shardId-0001"
	testStreamARN  = "arn:aws:dynamodb:us-west-2:000000000000:table/itx-test/stream/x"
)

// escapeHeavy returns a string whose JSON encoding is six times its length:
// '<' is escaped as < by encoding/json.
func escapeHeavy(n int) string { return strings.Repeat("<", n) }

func strAttr(v string) dynamostypes.AttributeValue {
	return &dynamostypes.AttributeValueMemberS{Value: v}
}

func testRecord(seq string, op dynamostypes.OperationType, newBody, oldBody string) dynamostypes.Record {
	sr := &dynamostypes.StreamRecord{
		SequenceNumber: aws.String(seq),
		Keys:           map[string]dynamostypes.AttributeValue{"id": strAttr("item-" + seq)},
	}
	if newBody != "" {
		sr.NewImage = map[string]dynamostypes.AttributeValue{"id": strAttr("item-" + seq), "body": strAttr(newBody)}
	}
	if oldBody != "" {
		sr.OldImage = map[string]dynamostypes.AttributeValue{"id": strAttr("item-" + seq), "body": strAttr(oldBody)}
	}
	return dynamostypes.Record{EventID: aws.String("evt-" + seq), EventName: op, Dynamodb: sr}
}

func TestEncodeForPublish(t *testing.T) {
	big := escapeHeavy(testMaxPayload) // encodes to ~6x the limit
	tests := []struct {
		name        string
		record      dynamostypes.Record
		wantErr     error
		wantOmitted []string
		wantNew     bool
		wantOld     bool
	}{
		{
			name:    "small event is unchanged",
			record:  testRecord("1", dynamostypes.OperationTypeModify, "new", "old"),
			wantNew: true, wantOld: true,
		},
		{
			name:        "MODIFY drops an oversized old image",
			record:      testRecord("2", dynamostypes.OperationTypeModify, "new", big),
			wantOmitted: []string{imageOld},
			wantNew:     true,
		},
		{
			name:        "REMOVE with an oversized old image is keys-only",
			record:      testRecord("3", dynamostypes.OperationTypeRemove, "", big),
			wantOmitted: []string{imageOld},
		},
		{
			name:    "INSERT with an oversized new image is too large",
			record:  testRecord("4", dynamostypes.OperationTypeInsert, big, ""),
			wantErr: errRecordTooLarge,
		},
		{
			name:    "MODIFY with an oversized new image is too large",
			record:  testRecord("5", dynamostypes.OperationTypeModify, big, "old"),
			wantErr: errRecordTooLarge,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event, err := buildEvent(testTable, tt.record)
			if err != nil {
				t.Fatal(err)
			}
			data, err := encodeForPublish(&event, testMaxPayload)
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) || !isPermanentPublishError(err) {
					t.Fatalf("err = %v, want permanent %v", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if int64(len(data))+publishHeaderHeadroom > testMaxPayload {
				t.Fatalf("encoded %d bytes, over the limit", len(data))
			}
			var got DynamoDBStreamEvent
			if err := json.Unmarshal(data, &got); err != nil {
				t.Fatal(err)
			}
			if fmt.Sprint(got.ImagesOmitted) != fmt.Sprint(tt.wantOmitted) {
				t.Errorf("images_omitted = %v, want %v", got.ImagesOmitted, tt.wantOmitted)
			}
			if (got.NewImage != nil) != tt.wantNew || (got.OldImage != nil) != tt.wantOld {
				t.Errorf("new_image present = %v, old_image present = %v", got.NewImage != nil, got.OldImage != nil)
			}
			if len(got.Keys) == 0 {
				t.Error("keys must always be published")
			}
		})
	}
}

func TestIsPermanentPublishError(t *testing.T) {
	permanent := []error{
		fmt.Errorf("wrap: %w", errRecordTooLarge),
		fmt.Errorf("wrap: %w", errRecordUnencodable),
		fmt.Errorf("wrap: %w", nats.ErrMaxPayload),
		&jetstream.APIError{ErrorCode: jsErrCodeMessageExceedsMaximum},
	}
	for _, err := range permanent {
		if !isPermanentPublishError(err) {
			t.Errorf("%v should be permanent", err)
		}
	}
	transient := []error{nats.ErrTimeout, jetstream.ErrNoStreamResponse, &jetstream.APIError{ErrorCode: jetstream.JSErrCodeStreamNotFound}}
	for _, err := range transient {
		if isPermanentPublishError(err) {
			t.Errorf("%v should be transient", err)
		}
	}
}

// fakeStreams serves one batch of records for a shard, then closes it.
type fakeStreams struct {
	mu        sync.Mutex
	records   []dynamostypes.Record
	trimAfter bool // AFTER_SEQUENCE_NUMBER iterators fail as trimmed
	// trimRecords is how many GetRecords calls fail as trimmed before records
	// are served.
	trimRecords int
	requests    []dynamostypes.ShardIteratorType
}

func (f *fakeStreams) DescribeStream(context.Context, *dynamodbstreams.DescribeStreamInput, ...func(*dynamodbstreams.Options)) (*dynamodbstreams.DescribeStreamOutput, error) {
	return nil, errors.New("not implemented")
}

func (f *fakeStreams) GetShardIterator(_ context.Context, in *dynamodbstreams.GetShardIteratorInput, _ ...func(*dynamodbstreams.Options)) (*dynamodbstreams.GetShardIteratorOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, in.ShardIteratorType)
	if f.trimAfter && in.ShardIteratorType == dynamostypes.ShardIteratorTypeAfterSequenceNumber {
		return nil, &dynamostypes.TrimmedDataAccessException{Message: aws.String("trimmed")}
	}
	return &dynamodbstreams.GetShardIteratorOutput{ShardIterator: aws.String("it-0")}, nil
}

func (f *fakeStreams) GetRecords(_ context.Context, in *dynamodbstreams.GetRecordsInput, _ ...func(*dynamodbstreams.Options)) (*dynamodbstreams.GetRecordsOutput, error) {
	f.mu.Lock()
	if f.trimRecords > 0 {
		f.trimRecords--
		f.mu.Unlock()
		return nil, &dynamostypes.TrimmedDataAccessException{Message: aws.String("trimmed")}
	}
	f.mu.Unlock()
	if aws.ToString(in.ShardIterator) != "it-0" {
		return nil, fmt.Errorf("unexpected iterator %q", aws.ToString(in.ShardIterator))
	}
	// A nil NextShardIterator closes the shard, so runShardConsumer returns.
	return &dynamodbstreams.GetRecordsOutput{Records: f.records}, nil
}

// flakyPublisher fails the first `failures` publishes with a transient error.
type flakyPublisher struct {
	msgPublisher
	failures int
	calls    int
}

func (p *flakyPublisher) PublishMsg(ctx context.Context, msg *nats.Msg, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	p.calls++
	if p.calls <= p.failures {
		return nil, nats.ErrTimeout
	}
	return p.msgPublisher.PublishMsg(ctx, msg, opts...)
}

type testEnv struct {
	js       jetstream.JetStream
	stream   jetstream.Stream
	dlq      jetstream.Stream
	kv       jetstream.KeyValue
	maxBytes int64
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	return newTestEnvWithStreamLimit(t, 0)
}

// newTestEnvWithStreamLimit sets the stream's MaxMsgSize (0 for no limit) and
// derives the consumer's limit from it the way main does.
func newTestEnvWithStreamLimit(t *testing.T, streamMaxMsgSize int32) *testEnv {
	t.Helper()
	ns, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true,
		JetStream: true, StoreDir: t.TempDir(), MaxPayload: testMaxPayload,
	})
	if err != nil {
		t.Fatal(err)
	}
	ns.Start()
	t.Cleanup(ns.Shutdown)
	if !ns.ReadyForConnections(5 * time.Second) {
		t.Fatal("NATS did not start")
	}
	nc, err := nats.Connect(ns.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: "dynamodb_streams", Subjects: []string{"dynamodb_streams.>"}, MaxMsgSize: streamMaxMsgSize,
	})
	if err != nil {
		t.Fatal(err)
	}
	kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "dynamodb-stream-checkpoints", History: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := deadletter.EnsureStream(ctx, js); err != nil {
		t.Fatal(err)
	}
	dlq, err := js.Stream(ctx, deadletter.StreamName)
	if err != nil {
		t.Fatal(err)
	}
	return &testEnv{js: js, stream: stream, kv: kv, dlq: dlq, maxBytes: publishLimit(nc.MaxPayload(), stream.CachedInfo().Config.MaxMsgSize)}
}

func (e *testEnv) consumer(streams streamsAPI, pub msgPublisher, logOut io.Writer) *TableConsumer {
	return &TableConsumer{
		tableName: testTable,
		config: &Config{
			NATSSubjectPrefix: "dynamodb_streams", PollInterval: time.Millisecond,
			DLQSubject: deadletter.Subject(deadletter.SourceDynamoDBPublish),
		},
		streamsClient: streams,
		js:            pub,
		checkpointKV:  e.kv,
		logger:        slog.New(slog.NewJSONHandler(logOut, nil)),
		maxPayload:    e.maxBytes,
	}
}

// publishedSequences returns the sequence numbers of the events in the stream.
func (e *testEnv) publishedSequences(t *testing.T) []string {
	t.Helper()
	ctx := context.Background()
	info, err := e.stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var seqs []string
	for i := uint64(1); i <= info.State.LastSeq; i++ {
		msg, err := e.stream.GetMsg(ctx, i)
		if err != nil {
			t.Fatal(err)
		}
		var ev DynamoDBStreamEvent
		if err := json.Unmarshal(msg.Data, &ev); err != nil {
			t.Fatal(err)
		}
		seqs = append(seqs, ev.SequenceNumber)
	}
	return seqs
}

// deadLetters returns the dead-letter records, oldest first.
func (e *testEnv) deadLetters(t *testing.T) []deadletter.PublishFailure {
	t.Helper()
	ctx := context.Background()
	info, err := e.dlq.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var out []deadletter.PublishFailure
	for i := info.State.FirstSeq; i <= info.State.LastSeq && info.State.Msgs > 0; i++ {
		msg, err := e.dlq.GetMsg(ctx, i)
		if err != nil {
			t.Fatal(err)
		}
		if msg.Subject != "dlq.v1_sync_helper.dynamodb_publish" || msg.Header.Get(deadletter.HeaderClass) != "permanent" {
			t.Fatalf("unexpected dead-letter message %s %v", msg.Subject, msg.Header)
		}
		var f deadletter.PublishFailure
		if err := json.Unmarshal(msg.Data, &f); err != nil {
			t.Fatal(err)
		}
		out = append(out, f)
	}
	return out
}

func (e *testEnv) checkpoint(t *testing.T) string {
	t.Helper()
	entry, err := e.kv.Get(context.Background(), testTable+"."+testShard)
	if err != nil {
		t.Fatal(err)
	}
	return string(entry.Value())
}

func runShard(t *testing.T, c *TableConsumer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c.runShardConsumer(ctx, testStreamARN, dynamostypes.Shard{ShardId: aws.String(testShard)})
	if ctx.Err() != nil {
		t.Fatal("shard consumer did not finish")
	}
}

// An oversized record must not stall the shard: later records, including a
// REMOVE with an oversized old image, are still published, and the checkpoint
// advances past all of them.
func TestShardConsumerSkipsUnpublishableRecord(t *testing.T) {
	env := newTestEnv(t)
	big := escapeHeavy(testMaxPayload)
	streams := &fakeStreams{records: []dynamostypes.Record{
		testRecord("100", dynamostypes.OperationTypeInsert, "small", ""),
		testRecord("200", dynamostypes.OperationTypeInsert, big, ""),
		testRecord("300", dynamostypes.OperationTypeRemove, "", big),
		testRecord("400", dynamostypes.OperationTypeModify, "small", "small"),
	}}
	var logs bytes.Buffer
	runShard(t, env.consumer(streams, env.js, &logs))

	if got := fmt.Sprint(env.publishedSequences(t)); got != "[100 300 400]" {
		t.Errorf("published sequences = %s, want [100 300 400]", got)
	}
	if got := env.checkpoint(t); got != "400" {
		t.Errorf("checkpoint = %s, want 400", got)
	}
	if !strings.Contains(logs.String(), "skipping unpublishable DynamoDB stream record") ||
		!strings.Contains(logs.String(), `"sequence_number":"200"`) {
		t.Errorf("expected an ERROR log naming the skipped record, got:\n%s", logs.String())
	}
	dl := env.deadLetters(t)
	if len(dl) != 1 {
		t.Fatalf("dead-letter records = %d, want 1", len(dl))
	}
	if f := dl[0]; f.SequenceNumber != "200" || f.TableName != testTable || f.ShardID != testShard ||
		f.Reason != "unpublishable_record" || f.Keys["id"] != "item-200" || f.MaxPayload != env.maxBytes || f.EncodedSize == 0 {
		t.Errorf("dead-letter record = %+v", f)
	}
}

// dlqFailingPublisher fails every dead-letter publish with a transient error,
// after the first `failures`; failures < 0 fails forever.
type dlqFailingPublisher struct {
	msgPublisher
	failures int
	dlqCalls int
}

func (p *dlqFailingPublisher) PublishMsg(ctx context.Context, msg *nats.Msg, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	if strings.HasPrefix(msg.Subject, deadletter.SubjectPrefix+".") {
		p.dlqCalls++
		if p.failures < 0 || p.dlqCalls <= p.failures {
			return nil, nats.ErrTimeout
		}
	}
	return p.msgPublisher.PublishMsg(ctx, msg, opts...)
}

// A transient dead-letter failure is retried; the checkpoint only advances
// once the record is dead-lettered.
func TestShardConsumerRetriesDeadLetterPublish(t *testing.T) {
	env := newTestEnv(t)
	streams := &fakeStreams{records: []dynamostypes.Record{
		testRecord("100", dynamostypes.OperationTypeInsert, escapeHeavy(testMaxPayload), ""),
	}}
	pub := &dlqFailingPublisher{msgPublisher: env.js, failures: 2}
	runShard(t, env.consumer(streams, pub, io.Discard))
	if pub.dlqCalls != 3 {
		t.Errorf("dead-letter publish calls = %d, want 3", pub.dlqCalls)
	}
	if got := len(env.deadLetters(t)); got != 1 {
		t.Errorf("dead-letter records = %d, want 1", got)
	}
	if got := env.checkpoint(t); got != "100" {
		t.Errorf("checkpoint = %s, want 100", got)
	}
}

// While the dead-letter publish keeps failing, the record is not skipped:
// the checkpoint stays behind it.
func TestShardConsumerHoldsCheckpointUntilDeadLettered(t *testing.T) {
	env := newTestEnv(t)
	pub := &dlqFailingPublisher{msgPublisher: env.js, failures: -1}
	c := env.consumer(&fakeStreams{}, pub, io.Discard)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if c.handleRecord(ctx, c.logger, testTable+"."+testShard, testRecord("100", dynamostypes.OperationTypeInsert, escapeHeavy(testMaxPayload), "")) {
		t.Fatal("handleRecord reported the record handled while it could not be dead-lettered")
	}
	if pub.dlqCalls < 2 {
		t.Errorf("dead-letter publish calls = %d, want retries", pub.dlqCalls)
	}
	if _, err := env.kv.Get(context.Background(), testTable+"."+testShard); !errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Errorf("checkpoint was written: err = %v", err)
	}
}

// A record with no sequence number is dead-lettered and not checkpointed.
func TestHandleRecordDeadLettersMissingSequenceNumber(t *testing.T) {
	env := newTestEnv(t)
	c := env.consumer(&fakeStreams{}, env.js, io.Discard)
	rec := testRecord("100", dynamostypes.OperationTypeInsert, "a", "")
	rec.Dynamodb.SequenceNumber = nil
	if !c.handleRecord(context.Background(), c.logger, testTable+"."+testShard, rec) {
		t.Fatal("handleRecord did not handle the record")
	}
	dl := env.deadLetters(t)
	if len(dl) != 1 || dl[0].Reason != "missing_sequence_number" || dl[0].EventID != "evt-100" || dl[0].Keys["id"] != "item-100" {
		t.Fatalf("dead-letter records = %+v", dl)
	}
	if _, err := env.kv.Get(context.Background(), testTable+"."+testShard); !errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Errorf("checkpoint was written: err = %v", err)
	}
}

// A transient failure is retried in place rather than skipping the record.
func TestShardConsumerRetriesTransientFailure(t *testing.T) {
	env := newTestEnv(t)
	streams := &fakeStreams{records: []dynamostypes.Record{
		testRecord("100", dynamostypes.OperationTypeInsert, "a", ""),
		testRecord("200", dynamostypes.OperationTypeInsert, "b", ""),
	}}
	pub := &flakyPublisher{msgPublisher: env.js, failures: 3}
	runShard(t, env.consumer(streams, pub, io.Discard))

	if got := fmt.Sprint(env.publishedSequences(t)); got != "[100 200]" {
		t.Errorf("published sequences = %s, want [100 200]", got)
	}
	if got := env.checkpoint(t); got != "200" {
		t.Errorf("checkpoint = %s, want 200", got)
	}
	if pub.calls != 5 {
		t.Errorf("publish calls = %d, want 5 (3 failures + 2 successes)", pub.calls)
	}
}

// A checkpoint older than the stream's retention resumes from TRIM_HORIZON and
// reports the gap instead of failing on every restart.
func TestShardConsumerResumesFromStaleCheckpoint(t *testing.T) {
	env := newTestEnv(t)
	if _, err := env.kv.Put(context.Background(), testTable+"."+testShard, []byte("50")); err != nil {
		t.Fatal(err)
	}
	streams := &fakeStreams{
		trimAfter: true,
		records:   []dynamostypes.Record{testRecord("100", dynamostypes.OperationTypeInsert, "a", "")},
	}
	var logs bytes.Buffer
	runShard(t, env.consumer(streams, env.js, &logs))

	want := []dynamostypes.ShardIteratorType{dynamostypes.ShardIteratorTypeAfterSequenceNumber, dynamostypes.ShardIteratorTypeTrimHorizon}
	if fmt.Sprint(streams.requests) != fmt.Sprint(want) {
		t.Errorf("iterator requests = %v, want %v", streams.requests, want)
	}
	if got := fmt.Sprint(env.publishedSequences(t)); got != "[100]" {
		t.Errorf("published sequences = %s, want [100]", got)
	}
	if got := env.checkpoint(t); got != "100" {
		t.Errorf("checkpoint = %s, want 100", got)
	}
	if !strings.Contains(logs.String(), "checkpoint is older than stream retention") ||
		!strings.Contains(logs.String(), `"stale_checkpoint":"50"`) {
		t.Errorf("expected an ERROR log reporting the gap, got:\n%s", logs.String())
	}
}

// If the consumer's size limit is stale (for example the server lowered
// max_payload after a reconnect), the NATS client's own rejection is still
// treated as permanent and does not stall the shard.
func TestShardConsumerSkipsClientRejectedRecord(t *testing.T) {
	env := newTestEnv(t)
	streams := &fakeStreams{records: []dynamostypes.Record{
		testRecord("100", dynamostypes.OperationTypeInsert, escapeHeavy(testMaxPayload), ""),
		testRecord("200", dynamostypes.OperationTypeInsert, "small", ""),
	}}
	c := env.consumer(streams, env.js, io.Discard)
	c.maxPayload = 0 // disables the pre-publish size check
	runShard(t, c)

	if got := fmt.Sprint(env.publishedSequences(t)); got != "[200]" {
		t.Errorf("published sequences = %s, want [200]", got)
	}
	if got := env.checkpoint(t); got != "200" {
		t.Errorf("checkpoint = %s, want 200", got)
	}
}

func TestPublishLimit(t *testing.T) {
	tests := []struct {
		maxPayload int64
		maxMsgSize int32
		want       int64
	}{
		{maxPayload: 1 << 20, maxMsgSize: -1, want: 1 << 20},
		{maxPayload: 1 << 20, maxMsgSize: 0, want: 1 << 20},
		{maxPayload: 1 << 20, maxMsgSize: 1024, want: 1024},
		{maxPayload: 1024, maxMsgSize: 1 << 20, want: 1024},
		{maxPayload: 0, maxMsgSize: 1024, want: 1024},
	}
	for _, tt := range tests {
		if got := publishLimit(tt.maxPayload, tt.maxMsgSize); got != tt.want {
			t.Errorf("publishLimit(%d, %d) = %d, want %d", tt.maxPayload, tt.maxMsgSize, got, tt.want)
		}
	}
}

// A stream MaxMsgSize smaller than the connection's max payload is the limit
// the event is reduced to fit, so a MODIFY whose old image alone pushes it over
// is published without that image instead of being rejected and skipped.
func TestShardConsumerReducesToStreamMaxMsgSize(t *testing.T) {
	const streamLimit = 2048
	env := newTestEnvWithStreamLimit(t, streamLimit)
	if env.maxBytes != streamLimit {
		t.Fatalf("consumer limit = %d, want the stream's %d", env.maxBytes, streamLimit)
	}
	// ~2.4 KB encoded: under max_payload (4 KB), over the stream's MaxMsgSize.
	streams := &fakeStreams{records: []dynamostypes.Record{
		testRecord("100", dynamostypes.OperationTypeModify, "small", escapeHeavy(400)),
	}}
	runShard(t, env.consumer(streams, env.js, io.Discard))

	if got := fmt.Sprint(env.publishedSequences(t)); got != "[100]" {
		t.Fatalf("published sequences = %s, want [100]", got)
	}
	msg, err := env.stream.GetMsg(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	var ev DynamoDBStreamEvent
	if err := json.Unmarshal(msg.Data, &ev); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(ev.ImagesOmitted) != "[old_image]" || ev.NewImage == nil {
		t.Errorf("images_omitted = %v, new_image present = %v", ev.ImagesOmitted, ev.NewImage != nil)
	}
}

// GetRecords reporting trimmed data partway through a shard resumes from
// TRIM_HORIZON and reports the gap with the stale checkpoint.
func TestShardConsumerResumesWhenGetRecordsTrimmed(t *testing.T) {
	env := newTestEnv(t)
	if _, err := env.kv.Put(context.Background(), testTable+"."+testShard, []byte("50")); err != nil {
		t.Fatal(err)
	}
	streams := &fakeStreams{
		trimRecords: 1,
		records:     []dynamostypes.Record{testRecord("100", dynamostypes.OperationTypeInsert, "a", "")},
	}
	var logs bytes.Buffer
	runShard(t, env.consumer(streams, env.js, &logs))

	want := []dynamostypes.ShardIteratorType{dynamostypes.ShardIteratorTypeAfterSequenceNumber, dynamostypes.ShardIteratorTypeTrimHorizon}
	if fmt.Sprint(streams.requests) != fmt.Sprint(want) {
		t.Errorf("iterator requests = %v, want %v", streams.requests, want)
	}
	if got := fmt.Sprint(env.publishedSequences(t)); got != "[100]" {
		t.Errorf("published sequences = %s, want [100]", got)
	}
	if got := env.checkpoint(t); got != "100" {
		t.Errorf("checkpoint = %s, want 100", got)
	}
	if !strings.Contains(logs.String(), "shard iterator points past stream retention") ||
		!strings.Contains(logs.String(), `"stale_checkpoint":"50"`) {
		t.Errorf("expected an ERROR log reporting the gap, got:\n%s", logs.String())
	}
}

// cancellingPublisher always fails transiently and cancels the context on its
// first call, as a shutdown during the backoff wait would.
type cancellingPublisher struct {
	cancel context.CancelFunc
	calls  int
}

func (p *cancellingPublisher) PublishMsg(context.Context, *nats.Msg, ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	p.calls++
	p.cancel()
	return nil, nats.ErrTimeout
}

// Cancelling during the retry backoff stops the shard without advancing the
// checkpoint past the unpublished record.
func TestHandleRecordCancelledDuringBackoff(t *testing.T) {
	env := newTestEnv(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pub := &cancellingPublisher{cancel: cancel}
	c := env.consumer(&fakeStreams{}, pub, io.Discard)
	c.config.PollInterval = time.Minute // the wait must end through ctx, not the timer

	done := make(chan bool, 1)
	go func() {
		done <- c.handleRecord(ctx, c.logger, testTable+"."+testShard, testRecord("100", dynamostypes.OperationTypeInsert, "a", ""))
	}()
	select {
	case handled := <-done:
		if handled {
			t.Error("handleRecord reported the record handled after cancellation")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handleRecord did not return after cancellation")
	}
	if pub.calls != 1 {
		t.Errorf("publish calls = %d, want 1", pub.calls)
	}
	if _, err := env.kv.Get(context.Background(), testTable+"."+testShard); !errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Errorf("checkpoint was written: err = %v", err)
	}
}

func TestDeadLetterMsgIDIncludesShard(t *testing.T) {
	c := &TableConsumer{config: &Config{DLQSubject: deadletter.Subject(deadletter.SourceDynamoDBPublish)}}
	ids := map[string]bool{}
	for _, shard := range []string{"shardId-0001", "shardId-0002"} {
		msg, err := c.deadLetterMsg(deadletter.PublishFailure{TableName: "t", ShardID: shard, SequenceNumber: "100", Reason: "unpublishable_record"})
		if err != nil {
			t.Fatal(err)
		}
		id := msg.Header.Get(nats.MsgIdHdr)
		if want := "dynamodb_publish:t:" + shard + ":100"; id != want {
			t.Fatalf("Nats-Msg-Id = %q, want %q", id, want)
		}
		ids[id] = true
	}
	if len(ids) != 2 {
		t.Fatalf("same sequence number in two shards produced %d distinct ids, want 2", len(ids))
	}

	msg, err := c.deadLetterMsg(deadletter.PublishFailure{TableName: "t", ShardID: "s", EventID: "e1", Reason: "missing_sequence_number"})
	if err != nil {
		t.Fatal(err)
	}
	if id := msg.Header.Get(nats.MsgIdHdr); id != "dynamodb_publish:t:event:e1" {
		t.Fatalf("Nats-Msg-Id without sequence = %q", id)
	}
	msg, err = c.deadLetterMsg(deadletter.PublishFailure{TableName: "t", Reason: "missing_sequence_number"})
	if err != nil {
		t.Fatal(err)
	}
	if id := msg.Header.Get(nats.MsgIdHdr); id != "" {
		t.Fatalf("Nats-Msg-Id without sequence or event id = %q, want none", id)
	}
}
