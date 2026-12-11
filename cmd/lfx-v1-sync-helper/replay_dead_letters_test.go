// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/linuxfoundation/lfx-v1-sync-helper/internal/deadletter"
)

type replayTestEnv struct {
	js         jetstream.JetStream
	dlq        jetstream.Stream
	wal        jetstream.Stream
	dynamodb   jetstream.Stream
	committees jetstream.Stream
	objects    jetstream.KeyValue
}

func newReplayTestEnv(t *testing.T) *replayTestEnv {
	t.Helper()
	js := connectCommitteeEventsTestClient(t, startCommitteeEventsTestBroker(t))
	ctx := t.Context()
	if err := deadletter.EnsureStream(ctx, js); err != nil {
		t.Fatal(err)
	}
	dlq, err := js.Stream(ctx, deadletter.StreamName)
	if err != nil {
		t.Fatal(err)
	}
	wal, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "wal_listener", Subjects: []string{"wal_listener.*"}})
	if err != nil {
		t.Fatal(err)
	}
	dynamodb, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "dynamodb_streams", Subjects: []string{"dynamodb_streams.>"}})
	if err != nil {
		t.Fatal(err)
	}
	committees, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "committee_events", Subjects: []string{"lfx.committee.>"}})
	if err != nil {
		t.Fatal(err)
	}
	objects, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "v1-objects", History: 5})
	if err != nil {
		t.Fatal(err)
	}
	return &replayTestEnv{js: js, dlq: dlq, wal: wal, dynamodb: dynamodb, committees: committees, objects: objects}
}

// deadLetter writes a record the way finishMsg would.
func (e *replayTestEnv) deadLetter(t *testing.T, source deadletter.Source, origSubject string, data []byte, headers map[string]string) uint64 {
	t.Helper()
	msg := nats.NewMsg(deadletter.Subject(source))
	msg.Data = data
	msg.Header.Set(deadletter.HeaderSubject, origSubject)
	msg.Header.Set(deadletter.HeaderClass, string(deadletter.ClassPermanent))
	msg.Header.Set(deadletter.HeaderReason, "synthetic")
	for k, v := range headers {
		msg.Header.Set(k, v)
	}
	ack, err := e.js.PublishMsg(t.Context(), msg)
	if err != nil {
		t.Fatal(err)
	}
	return ack.Sequence
}

func (e *replayTestEnv) dlqCount(t *testing.T) uint64 {
	t.Helper()
	info, err := e.dlq.Info(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return info.State.Msgs
}

const dynInsertPayload = `{"event_name":"INSERT","table_name":"t","keys":{"pk":"b"},"new_image":{"pk":"b","modified_at":"2026-12-01T00:00:00Z"}}`

func TestReplayDeadLetters(t *testing.T) {
	env := newReplayTestEnv(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	const liveKey = "salesforce-project__c.a0A000000000001AAA"
	rev, err := env.objects.Put(ctx, liveKey, []byte(`{"name":"current"}`))
	if err != nil {
		t.Fatal(err)
	}
	const goneKey = "salesforce-project__c.a0A000000000002AAA"
	if _, err := env.objects.Put(ctx, goneKey, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	if err := env.objects.Delete(ctx, goneKey); err != nil {
		t.Fatal(err)
	}
	// A WAL message still in its source stream, for the omitted-payload case.
	srcAck, err := env.js.Publish(ctx, "wal_listener.big", []byte(`{"from":"source"}`))
	if err != nil {
		t.Fatal(err)
	}

	kvSeq := env.deadLetter(t, deadletter.SourceKV, "$KV.v1-objects."+liveKey, []byte(`{"name":"stale"}`), nil)
	goneSeq := env.deadLetter(t, deadletter.SourceKV, "$KV.v1-objects."+goneKey, []byte(`{}`), nil)
	delSeq := env.deadLetter(t, deadletter.SourceKV, "$KV.v1-objects."+liveKey, nil, map[string]string{"KV-Operation": "DEL"})
	walSeq := env.deadLetter(t, deadletter.SourceWAL, "wal_listener.example", []byte(`{"stored":true}`), map[string]string{"X-Custom": "kept"})
	omittedSeq := env.deadLetter(t, deadletter.SourceWAL, "wal_listener.big", nil, map[string]string{
		deadletter.HeaderPayloadOmitted: "true", deadletter.HeaderStream: "wal_listener",
		deadletter.HeaderStreamSeq: "999",
	})
	omittedOKSeq := env.deadLetter(t, deadletter.SourceWAL, "wal_listener.big", nil, map[string]string{
		deadletter.HeaderPayloadOmitted: "true", deadletter.HeaderStream: "wal_listener",
		deadletter.HeaderStreamSeq: jsonNumber(srcAck.Sequence),
	})
	failure, _ := json.Marshal(deadletter.PublishFailure{TableName: "itx-poll", Reason: "unpublishable_record"})
	pubSeq := env.deadLetter(t, deadletter.SourceDynamoDBPublish, "", failure, nil)
	// Records a whole-stream run holds back: deletes and committee events.
	walDelSeq := env.deadLetter(t, deadletter.SourceWAL, "wal_listener.del", []byte(`{"action":"DELETE","schema":"s","table":"t"}`), nil)
	dynRemoveSeq := env.deadLetter(t, deadletter.SourceDynamoDB, "dynamodb_streams.t", []byte(`{"event_name":"REMOVE","table_name":"t","keys":{"pk":"a"}}`), nil)
	dynInsertSeq := env.deadLetter(t, deadletter.SourceDynamoDB, "dynamodb_streams.t", []byte(dynInsertPayload), nil)
	// An upsert without a known timestamp cannot be ordered against the stored entry.
	dynUnorderedSeq := env.deadLetter(t, deadletter.SourceDynamoDB, "dynamodb_streams.u", []byte(`{"event_name":"MODIFY","table_name":"u","keys":{"pk":"c"},"new_image":{"pk":"c"}}`), nil)
	committeeSeq := env.deadLetter(t, deadletter.SourceCommitteeEvents, "lfx.committee.updated", []byte(`{"action":"updated"}`), nil)
	const total, held = 12, 6 // held: omitted x2, WAL delete, DynamoDB REMOVE, unordered DynamoDB MODIFY, committee event

	// A dry run changes nothing and reports the held records.
	res, err := replayDeadLetters(ctx, env.js, env.objects, replayDeadLettersOptions{dryRun: true, emitRate: 1000})
	if err != nil {
		t.Fatal(err)
	}
	if res.selected != total || res.replayed != 0 || res.notReplayable != 1 || res.needsReview != held || env.dlqCount(t) != total {
		t.Fatalf("dry run = %+v, dlq=%d", res, env.dlqCount(t))
	}
	if entry, _ := env.objects.Get(ctx, liveKey); entry.Revision() != rev {
		t.Fatal("dry run wrote v1-objects")
	}

	// --dlq-source narrows the selection.
	res, err = replayDeadLetters(ctx, env.js, env.objects, replayDeadLettersOptions{dryRun: true, emitRate: 1000, source: deadletter.SourceWAL})
	if err != nil || res.selected != 4 || res.scanned != 4 {
		t.Fatalf("wal-only dry run = %+v, err=%v", res, err)
	}

	// --limit bounds the records handled.
	res, err = replayDeadLetters(ctx, env.js, env.objects, replayDeadLettersOptions{dryRun: true, emitRate: 1000, limit: 2})
	if err != nil || res.selected != total || res.skippedLimit != total-2 {
		t.Fatalf("limited dry run = %+v, err=%v", res, err)
	}

	res, err = replayDeadLetters(ctx, env.js, env.objects, replayDeadLettersOptions{emitRate: 1000})
	if err != nil {
		t.Fatal(err)
	}
	if res.replayed != 3 || res.superseded != 1 || res.notReplayable != 2 || res.missingSource != 0 || res.needsReview != held || res.errors != 0 {
		t.Fatalf("live run = %+v", res)
	}
	// A second whole-stream run visits only the records that are left.
	res, err = replayDeadLetters(ctx, env.js, env.objects, replayDeadLettersOptions{dryRun: true, emitRate: 1000})
	if err != nil || res.scanned != total-3 || res.needsReview != held {
		t.Fatalf("second dry run = %+v, err=%v", res, err)
	}

	// Held records are replayed only when listed with --dlq-seq.
	res, err = replayDeadLetters(ctx, env.js, env.objects, replayDeadLettersOptions{emitRate: 1000,
		seqs: []uint64{omittedSeq, omittedOKSeq, walDelSeq, committeeSeq}})
	if err != nil {
		t.Fatal(err)
	}
	if res.replayed != 3 || res.missingSource != 1 || res.needsReview != 0 || res.errors != 0 {
		t.Fatalf("explicit run = %+v", res)
	}
	if _, err := env.committees.GetLastMsgForSubject(ctx, "lfx.committee.updated"); err != nil {
		t.Fatalf("committee event not republished: %v", err)
	}
	if _, err := env.wal.GetLastMsgForSubject(ctx, "wal_listener.del"); err != nil {
		t.Fatalf("WAL delete not republished: %v", err)
	}
	last, err := env.dynamodb.GetLastMsgForSubject(ctx, "dynamodb_streams.t")
	if err != nil || string(last.Data) != dynInsertPayload {
		t.Fatalf("dynamodb republish = %v, %v; want only the INSERT", last, err)
	}
	if _, err := env.dynamodb.GetLastMsgForSubject(ctx, "dynamodb_streams.u"); !errors.Is(err, jetstream.ErrMsgNotFound) {
		t.Fatalf("unordered DynamoDB upsert republished (err %v); want it held back", err)
	}

	// kv: the current value is re-put, not the stale payload.
	entry, err := env.objects.Get(ctx, liveKey)
	if err != nil {
		t.Fatal(err)
	}
	if entry.Revision() == rev || string(entry.Value()) != `{"name":"current"}` {
		t.Fatalf("kv replay wrote revision %d value %s", entry.Revision(), entry.Value())
	}
	// wal: the stored payload, then the source payload, are republished.
	last, err = env.wal.GetLastMsgForSubject(ctx, "wal_listener.example")
	if err != nil {
		t.Fatal(err)
	}
	if string(last.Data) != `{"stored":true}` || last.Header.Get("X-Custom") != "kept" || last.Header.Get(deadletter.HeaderReason) != "" {
		t.Fatalf("republished wal message = %s %v", last.Data, last.Header)
	}
	last, err = env.wal.GetLastMsgForSubject(ctx, "wal_listener.big")
	if err != nil {
		t.Fatal(err)
	}
	if string(last.Data) != `{"from":"source"}` || last.Sequence == srcAck.Sequence {
		t.Fatalf("omitted-payload replay = seq %d %s", last.Sequence, last.Data)
	}

	// Replayed records are deleted; the rest stay for review.
	for seq, wantKept := range map[uint64]bool{
		kvSeq: false, walSeq: false, omittedOKSeq: false, walDelSeq: false, dynInsertSeq: false, committeeSeq: false,
		goneSeq: true, delSeq: true, omittedSeq: true, pubSeq: true, dynRemoveSeq: true, dynUnorderedSeq: true,
	} {
		_, err := env.dlq.GetMsg(ctx, seq)
		if kept := err == nil; kept != wantKept {
			t.Errorf("dlq seq %d kept = %v (err %v), want %v", seq, kept, err, wantKept)
		}
		if err != nil && !errors.Is(err, jetstream.ErrMsgNotFound) {
			t.Errorf("dlq seq %d: %v", seq, err)
		}
	}

	// An explicit sequence that no longer exists is an error.
	if _, err := replayDeadLetters(ctx, env.js, env.objects, replayDeadLettersOptions{emitRate: 1000, seqs: []uint64{kvSeq}}); err == nil {
		t.Fatal("a missing explicit sequence must fail the run")
	}
}

// A record whose earlier replay was published but not deleted is
// deduplicated by the source stream on the next replay, counted as
// already_replayed, and deleted.
func TestReplayDeadLettersAlreadyReplayed(t *testing.T) {
	env := newReplayTestEnv(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	seq := env.deadLetter(t, deadletter.SourceWAL, "wal_listener.example", []byte(`{"stored":true}`), nil)
	earlier := nats.NewMsg("wal_listener.example")
	earlier.Data = []byte(`{"stored":true}`)
	earlier.Header.Set(nats.MsgIdHdr, "dlq-replay:"+jsonNumber(seq))
	if _, err := env.js.PublishMsg(ctx, earlier); err != nil {
		t.Fatal(err)
	}

	res, err := replayDeadLetters(ctx, env.js, env.objects, replayDeadLettersOptions{emitRate: 1000, seqs: []uint64{seq}})
	if err != nil {
		t.Fatal(err)
	}
	if res.replayed != 0 || res.alreadyReplayed != 1 || env.dlqCount(t) != 0 {
		t.Fatalf("result = %+v, dlq=%d; want one already_replayed record, deleted", res, env.dlqCount(t))
	}
	info, err := env.wal.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.State.Msgs != 1 {
		t.Fatalf("wal_listener holds %d messages, want 1 (the replay must be deduplicated)", info.State.Msgs)
	}
}

// A DynamoDB upsert whose image has no parseable known timestamp would be
// written over a newer stored entry by the live handler, so a whole-stream
// replay holds it back; a timestamped one is ordered and replayed.
func TestReplayHoldReasonDynamoDBUpsert(t *testing.T) {
	stored := map[string]interface{}{"pk": "c", "modified_at": "2026-12-05T00:00:00Z", "name": "newer"}
	tests := []struct {
		name  string
		image string
		want  string
	}{
		{"no timestamp", `,"new_image":{"pk":"c","name":"older"}`, "unordered_upsert"},
		{"unparseable timestamp", `,"new_image":{"pk":"c","modified_at":"yesterday"}`, "unordered_upsert"},
		{"timestamped", `,"new_image":{"pk":"c","modified_at":"2026-12-01T00:00:00Z"}`, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := []byte(`{"event_name":"MODIFY","table_name":"u","keys":{"pk":"c"}` + tt.image + `}`)
			raw := &jetstream.RawStreamMsg{Data: data, Header: nats.Header{}}
			if got := replayHoldReason(deadletter.SourceDynamoDB, raw); got != tt.want {
				t.Fatalf("replayHoldReason = %q, want %q", got, tt.want)
			}
			var event DynamoDBStreamEvent
			if err := json.Unmarshal(data, &event); err != nil {
				t.Fatal(err)
			}
			// What the live handler would do against the newer stored entry:
			// only the held images would overwrite it.
			overwrites := shouldDynamoDBUpdate(t.Context(), event.NewImage, stored, "u.c")
			if held := tt.want != ""; overwrites != held {
				t.Fatalf("shouldDynamoDBUpdate = %v over a newer entry; held = %v", overwrites, held)
			}
		})
	}
}

// Numeric keys in a dynamodb_publish record keep their exact value.
func TestDecodePublishFailureKeepsLargeNumbers(t *testing.T) {
	failure, err := decodePublishFailure([]byte(`{"table_name":"t","keys":{"id":9007199254740993}}`))
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := failure.Keys["id"].(json.Number); !ok || got.String() != "9007199254740993" {
		t.Fatalf("keys[id] = %#v, want json.Number 9007199254740993", failure.Keys["id"])
	}
}

func jsonNumber(n uint64) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func TestParseDeadLetterFlags(t *testing.T) {
	seqs, err := parseDeadLetterSeqs(" 3, 7 ,,3")
	if err != nil || len(seqs) != 2 || seqs[0] != 3 || seqs[1] != 7 {
		t.Fatalf("seqs = %v, err = %v", seqs, err)
	}
	for _, bad := range []string{"x", "0", "-1", ", ,", ",", " "} {
		if _, err := parseDeadLetterSeqs(bad); err == nil {
			t.Errorf("parseDeadLetterSeqs(%q) must fail", bad)
		}
	}
	// An omitted --dlq-seq means the whole stream; one passed with an empty
	// value (e.g. an unset shell variable) is rejected.
	if seqs, err := parseDeadLetterSeqFlag(false, ""); err != nil || len(seqs) != 0 {
		t.Fatalf("omitted flag: seqs = %v, err = %v", seqs, err)
	}
	if _, err := parseDeadLetterSeqFlag(true, ""); err == nil {
		t.Fatal(`--dlq-seq "" must fail`)
	}
	if seqs, err := parseDeadLetterSeqFlag(true, "5"); err != nil || len(seqs) != 1 || seqs[0] != 5 {
		t.Fatalf("explicit flag: seqs = %v, err = %v", seqs, err)
	}
	if src, err := parseDeadLetterSource("committee_events"); err != nil || src != deadletter.SourceCommitteeEvents {
		t.Fatalf("source = %q, err = %v", src, err)
	}
	if _, err := parseDeadLetterSource("bogus"); err == nil {
		t.Fatal("an unknown source must fail")
	}
}
