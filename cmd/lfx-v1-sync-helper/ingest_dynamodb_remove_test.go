// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/vmihailenco/msgpack/v5"
)

func withFakeV1KV(t *testing.T, useMsgpack bool) *fakeKV {
	t.Helper()
	origCfg, origKV := cfg, v1KV
	cfg = &Config{UseMsgpack: useMsgpack}
	fake := newFakeKV()
	v1KV = fake
	t.Cleanup(func() {
		cfg = origCfg
		v1KV = origKV
	})
	return fake
}

func keysOnlyRemove() *DynamoDBStreamEvent {
	return &DynamoDBStreamEvent{
		EventName:               "REMOVE",
		TableName:               "itx-zoom-past-meetings-summaries",
		ApproximateCreationTime: time.Date(2026, 11, 19, 12, 0, 0, 0, time.UTC),
		Keys:                    map[string]interface{}{"id": "sum-1"},
		ImagesOmitted:           []string{"old_image"},
	}
}

// A REMOVE whose old image was dropped by the consumer (too large for one NATS
// message) marks the stored entry deleted, keeping its fields.
func TestHandleDynamoDBRemove_NoOldImageMarksStoredEntry(t *testing.T) {
	for _, useMsgpack := range []bool{false, true} {
		fake := withFakeV1KV(t, useMsgpack)
		key := "itx-zoom-past-meetings-summaries.sum-1"
		stored := map[string]interface{}{"id": "sum-1", "meeting_id": "m-9"}
		var raw []byte
		var err error
		if useMsgpack {
			raw, err = msgpack.Marshal(stored)
		} else {
			raw, err = json.Marshal(stored)
		}
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fake.Create(context.Background(), key, raw); err != nil {
			t.Fatal(err)
		}

		if retry := handleDynamoDBRemove(context.Background(), keysOnlyRemove()); retry {
			t.Fatal("unexpected retry")
		}

		var got map[string]interface{}
		if useMsgpack {
			err = msgpack.Unmarshal(fake.data[key], &got)
		} else {
			err = json.Unmarshal(fake.data[key], &got)
		}
		if err != nil {
			t.Fatal(err)
		}
		if got["_sdc_deleted_at"] != "2026-11-19T12:00:00Z" {
			t.Errorf("msgpack=%v: _sdc_deleted_at = %v", useMsgpack, got["_sdc_deleted_at"])
		}
		if got["meeting_id"] != "m-9" {
			t.Errorf("msgpack=%v: stored fields not kept: %v", useMsgpack, got)
		}
		if fake.rev[key] != 2 {
			t.Errorf("msgpack=%v: revision = %d, want 2", useMsgpack, fake.rev[key])
		}
	}
}

// Without an old image or a stored entry there is nothing to delete.
func TestHandleDynamoDBRemove_NoOldImageNoStoredEntry(t *testing.T) {
	fake := withFakeV1KV(t, false)
	if retry := handleDynamoDBRemove(context.Background(), keysOnlyRemove()); retry {
		t.Fatal("unexpected retry")
	}
	if len(fake.data) != 0 {
		t.Errorf("unexpected write: %v", fake.data)
	}
}

// An entry that is already marked deleted is left as it is.
func TestHandleDynamoDBRemove_NoOldImageAlreadyDeleted(t *testing.T) {
	fake := withFakeV1KV(t, false)
	key := "itx-zoom-past-meetings-summaries.sum-1"
	raw, _ := json.Marshal(map[string]interface{}{"id": "sum-1", "_sdc_deleted_at": "2026-11-01T00:00:00Z"})
	if _, err := fake.Create(context.Background(), key, raw); err != nil {
		t.Fatal(err)
	}
	if retry := handleDynamoDBRemove(context.Background(), keysOnlyRemove()); retry {
		t.Fatal("unexpected retry")
	}
	if fake.rev[key] != 1 || string(fake.data[key]) != string(raw) {
		t.Errorf("entry was rewritten: %s", fake.data[key])
	}
}

// A REMOVE with an old image keeps the existing behaviour.
func TestHandleDynamoDBRemove_WithOldImage(t *testing.T) {
	fake := withFakeV1KV(t, false)
	event := keysOnlyRemove()
	event.ImagesOmitted = nil
	event.OldImage = map[string]interface{}{"id": "sum-1", "meeting_id": "m-9"}
	if retry := handleDynamoDBRemove(context.Background(), event); retry {
		t.Fatal("unexpected retry")
	}
	var got map[string]interface{}
	if err := json.Unmarshal(fake.data["itx-zoom-past-meetings-summaries.sum-1"], &got); err != nil {
		t.Fatal(err)
	}
	if got["_sdc_deleted_at"] != "2026-11-19T12:00:00Z" || got["meeting_id"] != "m-9" {
		t.Errorf("unexpected tombstone: %v", got)
	}
}

// getErrKV fails every Get with a transient error.
type getErrKV struct{ *fakeKV }

func (f getErrKV) Get(context.Context, string) (jetstream.KeyValueEntry, error) {
	return nil, errors.New("nats: timeout")
}

// A failed read of the stored entry is retried rather than ACKed, since the
// deletion cannot be applied without it.
func TestHandleDynamoDBRemove_GetErrorRetries(t *testing.T) {
	fake := withFakeV1KV(t, false)
	v1KV = getErrKV{fake}
	if retry := handleDynamoDBRemove(context.Background(), keysOnlyRemove()); !retry {
		t.Fatal("expected a retry")
	}
	if len(fake.data) != 0 {
		t.Errorf("unexpected write: %v", fake.data)
	}
}
