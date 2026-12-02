// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linuxfoundation/lfx-v1-sync-helper/internal/sfid"
)

// KV key bounds (lfx-self-serve-ops#1933).
//
// Identifiers taken from NATS messages (lookup payloads, indexer event ids,
// WAL/DynamoDB rows, v1 record reference fields) are concatenated into KV
// keys. A key of a few kilobytes makes the helper emit a subject longer than
// the server's max_control_line, the server closes the connection, and the
// ClosedHandler exits the process. Every key is therefore checked before any
// NATS operation, so that no message can make the helper emit a subject longer
// than maxKVSubjectLen.

// maxKVSubjectLen is the upper bound on any subject the helper derives from a
// KV key. It is far below the NATS server's default max_control_line (4096).
const maxKVSubjectLen = 256

const (
	v1ObjectsBucket  = "v1-objects"
	v1MappingsBucket = "v1-mappings"
)

// ErrInvalidKey is returned, before any NATS or database operation, for a key
// that is empty, too long or not a legal NATS KV key. It is a permanent
// failure: callers must not retry the message that produced it.
var ErrInvalidKey = errors.New("v1 kv: invalid key")

// kvDirectGetPrefix returns the prefix of the longest subject a KV operation
// derives from a key: the direct-get request subject
// "$JS.API.DIRECT.GET.KV_<bucket>.$KV.<bucket>.<key>". The "$KV.<bucket>.<key>"
// publish subject and the STREAM.MSG.GET request subject are both shorter.
func kvDirectGetPrefix(bucket string) string {
	return "$JS.API.DIRECT.GET.KV_" + bucket + ".$KV." + bucket + "."
}

// maxKVKeyLen returns the longest key whose derived subjects in bucket stay
// within maxKVSubjectLen.
func maxKVKeyLen(bucket string) int {
	return maxKVSubjectLen - len(kvDirectGetPrefix(bucket))
}

// validateKVKey reports whether key is a legal NATS KV key of at most maxLen
// bytes. The error never contains the key itself, so an attacker-sized value
// is not copied into logs or replies.
func validateKVKey(key string, maxLen int) error {
	if key == "" {
		return fmt.Errorf("%w: empty", ErrInvalidKey)
	}
	if len(key) > maxLen {
		return fmt.Errorf("%w: length %d exceeds %d", ErrInvalidKey, len(key), maxLen)
	}
	if key[0] == '.' || key[len(key)-1] == '.' || strings.Contains(key, "..") {
		return fmt.Errorf("%w: empty token", ErrInvalidKey)
	}
	for i := 0; i < len(key); i++ {
		if !isKVKeyChar(key[i]) {
			return fmt.Errorf("%w: illegal character at position %d", ErrInvalidKey, i)
		}
	}
	return nil
}

// isKVKeyChar matches the nats.go KV key character set [-/_=.a-zA-Z0-9].
func isKVKeyChar(c byte) bool {
	switch {
	case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		return true
	case c == '-', c == '/', c == '_', c == '=', c == '.':
		return true
	}
	return false
}

// validateMappingKey checks a v1-mappings key, in every store mode.
func validateMappingKey(key string) error {
	return validateKVKey(key, maxKVKeyLen(v1MappingsBucket))
}

// validateObjectKey checks a v1-objects key.
func validateObjectKey(key string) error {
	return validateKVKey(key, maxKVKeyLen(v1ObjectsBucket))
}

// boundedKeyValue wraps a jetstream.KeyValue and rejects, before any NATS
// operation, every key-taking call whose key would produce a subject longer
// than maxKVSubjectLen. Methods that take no key pass through.
type boundedKeyValue struct {
	jetstream.KeyValue
	maxKeyLen int
}

// newBoundedKV wraps kv. The key limit is derived from the bucket name.
func newBoundedKV(kv jetstream.KeyValue) jetstream.KeyValue {
	return &boundedKeyValue{KeyValue: kv, maxKeyLen: maxKVKeyLen(kv.Bucket())}
}

func (b *boundedKeyValue) check(key string) error {
	return validateKVKey(key, b.maxKeyLen)
}

// Get validates key before delegating.
func (b *boundedKeyValue) Get(ctx context.Context, key string) (jetstream.KeyValueEntry, error) {
	if err := b.check(key); err != nil {
		return nil, err
	}
	return b.KeyValue.Get(ctx, key)
}

// GetRevision validates key before delegating.
func (b *boundedKeyValue) GetRevision(ctx context.Context, key string, revision uint64) (jetstream.KeyValueEntry, error) {
	if err := b.check(key); err != nil {
		return nil, err
	}
	return b.KeyValue.GetRevision(ctx, key, revision)
}

// Put validates key before delegating.
func (b *boundedKeyValue) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	if err := b.check(key); err != nil {
		return 0, err
	}
	return b.KeyValue.Put(ctx, key, value)
}

// PutString validates key before delegating.
func (b *boundedKeyValue) PutString(ctx context.Context, key string, value string) (uint64, error) {
	if err := b.check(key); err != nil {
		return 0, err
	}
	return b.KeyValue.PutString(ctx, key, value)
}

// Create validates key before delegating.
func (b *boundedKeyValue) Create(ctx context.Context, key string, value []byte, opts ...jetstream.KVCreateOpt) (uint64, error) {
	if err := b.check(key); err != nil {
		return 0, err
	}
	return b.KeyValue.Create(ctx, key, value, opts...)
}

// Update validates key before delegating.
func (b *boundedKeyValue) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	if err := b.check(key); err != nil {
		return 0, err
	}
	return b.KeyValue.Update(ctx, key, value, revision)
}

// Delete validates key before delegating.
func (b *boundedKeyValue) Delete(ctx context.Context, key string, opts ...jetstream.KVDeleteOpt) error {
	if err := b.check(key); err != nil {
		return err
	}
	return b.KeyValue.Delete(ctx, key, opts...)
}

// Purge validates key before delegating.
func (b *boundedKeyValue) Purge(ctx context.Context, key string, opts ...jetstream.KVDeleteOpt) error {
	if err := b.check(key); err != nil {
		return err
	}
	return b.KeyValue.Purge(ctx, key, opts...)
}

// History validates key before delegating.
func (b *boundedKeyValue) History(ctx context.Context, key string, opts ...jetstream.WatchOpt) ([]jetstream.KeyValueEntry, error) {
	if err := b.check(key); err != nil {
		return nil, err
	}
	return b.KeyValue.History(ctx, key, opts...)
}

// invalidSFIDField returns the name of the first field in fields whose value
// in data is a non-blank string that is not a 15- or 18-character Salesforce
// ID, or "" when every present field is well formed. Blank and non-string
// values are ignored here; the handlers already treat them as absent.
func invalidSFIDField(data map[string]any, fields ...string) string {
	for _, field := range fields {
		value, ok := data[field].(string)
		value = strings.TrimSpace(value)
		if !ok || value == "" {
			continue
		}
		if !sfid.IsValid(value) {
			return field
		}
	}
	return ""
}

// invalidUIDField returns the name of the first field in data whose value is a
// non-blank string that is not a canonical UUID, or "" when every present
// field is well formed. A blank value keeps its existing meaning (for example
// "no parent").
func invalidUIDField(data map[string]any, fields ...string) string {
	for _, field := range fields {
		value, ok := data[field].(string)
		value = strings.TrimSpace(value)
		if !ok || value == "" {
			continue
		}
		if !isUUID(value) {
			return field
		}
	}
	return ""
}

// rejectIndexingEventIDs reports whether an indexer event carries an object id
// or a body uid that is not a canonical UUID, logging the rejection. Such an
// event is a permanent skip: its ids would become KV keys.
func rejectIndexingEventIDs(ctx context.Context, subject string, event indexingEvent, data map[string]any, fields ...string) bool {
	if !isUUID(event.ObjectID) {
		logger.With("subject", subject, "object_id_length", len(event.ObjectID)).
			WarnContext(ctx, "indexing event object_id is not a UUID, skipping")
		return true
	}
	if field := invalidUIDField(data, fields...); field != "" {
		value, _ := data[field].(string)
		logger.With("subject", subject, "object_id", event.ObjectID, "field", field, "value_length", len(value)).
			WarnContext(ctx, "indexing event uid field is not a UUID, skipping")
		return true
	}
	return false
}

// v1ReferenceFields lists, per v1-objects key prefix of a record type synced
// to v2, the fields holding Salesforce IDs that become mapping keys.
var v1ReferenceFields = map[string][]string{
	"salesforce-project__c":     {"sfid", "parent_project__c", "parent_entity_relationship__c", "opportunity_owner__c"},
	"platform-collaboration__c": {"sfid", "project_name__c", "committee_id"},
	"platform-community__c":     {"sfid", "project_name__c", "collaboration_name__c", "contact_name__c", "account__c"},
}

// invalidV1ReferenceField returns the first reference field of a synced v1
// record that is not a Salesforce ID, or "" when all are well formed or the
// prefix is not a synced record type.
func invalidV1ReferenceField(prefix string, v1Data map[string]any) string {
	fields, ok := v1ReferenceFields[prefix]
	if !ok {
		return ""
	}
	return invalidSFIDField(v1Data, fields...)
}

// isSalesforceID reports whether s is a 15- or 18-character Salesforce ID. It
// exists for files where a local variable named sfid shadows the package.
func isSalesforceID(s string) bool {
	return sfid.IsValid(s)
}
