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
// ClosedHandler exits the process. Every key, and every pattern passed to the
// watch/list methods, is therefore checked before any NATS operation.
//
// The bound holds exactly for the subjects that Get, GetRevision, Put,
// PutString, Create, Update, Delete and Purge emit (direct get, publish and
// STREAM.MSG.GET): none is longer than maxKVSubjectLen. History, Watch,
// WatchFiltered and ListKeysFiltered create a consumer instead; its
// CONSUMER.CREATE request subject carries the generated consumer name and is
// longer by that fixed amount (a few dozen bytes), still far below the
// server's 4096-byte max_control_line.

// maxKVSubjectLen is the upper bound on the direct-get, publish and
// STREAM.MSG.GET subjects the helper derives from a KV key. Consumer-create
// subjects (History, Watch) exceed it by a fixed amount. Both are far below
// the NATS server's default max_control_line (4096).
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

// validateKVPattern reports whether pattern is a legal NATS KV watch/list
// filter of at most maxLen bytes: dot-separated non-empty tokens, each either
// "*", ">" (last token only) or made of the KV key characters [-/_=a-zA-Z0-9].
// Like validateKVKey, the error never contains the pattern itself.
func validateKVPattern(pattern string, maxLen int) error {
	if pattern == "" {
		return fmt.Errorf("%w: empty pattern", ErrInvalidKey)
	}
	if len(pattern) > maxLen {
		return fmt.Errorf("%w: pattern length %d exceeds %d", ErrInvalidKey, len(pattern), maxLen)
	}
	tokens := strings.Split(pattern, ".")
	for i, token := range tokens {
		switch token {
		case "":
			return fmt.Errorf("%w: empty pattern token", ErrInvalidKey)
		case "*":
		case ">":
			if i != len(tokens)-1 {
				return fmt.Errorf("%w: '>' is not the last pattern token", ErrInvalidKey)
			}
		default:
			for j := 0; j < len(token); j++ {
				if !isKVKeyChar(token[j]) {
					return fmt.Errorf("%w: illegal character in pattern token %d", ErrInvalidKey, i)
				}
			}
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
// operation, every key-taking call whose key is not a legal KV key of at most
// maxKeyLen bytes, and every watch/list call whose pattern is not a legal KV
// pattern of at most maxKeyLen bytes. Methods that take no key (Keys,
// ListKeys, WatchAll, ...) pass through.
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

func (b *boundedKeyValue) checkPatterns(patterns []string) error {
	for _, pattern := range patterns {
		if err := validateKVPattern(pattern, b.maxKeyLen); err != nil {
			return err
		}
	}
	return nil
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

// History validates key before delegating. History creates a consumer, whose
// CONSUMER.CREATE subject is longer than maxKVSubjectLen by a fixed amount
// (the API prefix and generated consumer name); see the file comment.
func (b *boundedKeyValue) History(ctx context.Context, key string, opts ...jetstream.WatchOpt) ([]jetstream.KeyValueEntry, error) {
	if err := b.check(key); err != nil {
		return nil, err
	}
	return b.KeyValue.History(ctx, key, opts...)
}

// Watch validates the key pattern before delegating. Like History it creates a
// consumer, whose subject is longer than maxKVSubjectLen by a fixed amount.
func (b *boundedKeyValue) Watch(ctx context.Context, keys string, opts ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	if err := b.checkPatterns([]string{keys}); err != nil {
		return nil, err
	}
	return b.KeyValue.Watch(ctx, keys, opts...)
}

// WatchFiltered validates every key pattern before delegating. No patterns
// means every key, as in WatchAll.
func (b *boundedKeyValue) WatchFiltered(ctx context.Context, keys []string, opts ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	if err := b.checkPatterns(keys); err != nil {
		return nil, err
	}
	return b.KeyValue.WatchFiltered(ctx, keys, opts...)
}

// ListKeysFiltered validates every filter pattern before delegating.
func (b *boundedKeyValue) ListKeysFiltered(ctx context.Context, filters ...string) (jetstream.KeyLister, error) {
	if err := b.checkPatterns(filters); err != nil {
		return nil, err
	}
	return b.KeyValue.ListKeysFiltered(ctx, filters...)
}

// invalidSFIDField returns the name of the first field in fields whose value
// in data is a non-blank string that is not exactly a 15- or 18-character
// Salesforce ID, or "" when every present field is well formed. Blank
// (empty or whitespace-only) and non-string values are ignored here; the
// handlers already treat them as absent. A non-blank value with surrounding
// whitespace is invalid, because some handlers build keys from it untrimmed.
func invalidSFIDField(data map[string]any, fields ...string) string {
	for _, field := range fields {
		value, ok := data[field].(string)
		if !ok || strings.TrimSpace(value) == "" {
			continue
		}
		if !sfid.IsValid(value) {
			return field
		}
	}
	return ""
}

// invalidUIDField returns the name of the first field in data whose value is a
// non-blank string that is not exactly a canonical UUID, or "" when every
// present field is well formed. A blank (empty or whitespace-only) value keeps
// its existing meaning (for example "no parent"). A non-blank value with
// surrounding whitespace is invalid, because some handlers build keys from it
// untrimmed.
func invalidUIDField(data map[string]any, fields ...string) string {
	for _, field := range fields {
		value, ok := data[field].(string)
		if !ok || strings.TrimSpace(value) == "" {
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
