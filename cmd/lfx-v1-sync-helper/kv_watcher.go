// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linuxfoundation/lfx-v1-sync-helper/internal/deadletter"
)

// kvEntry implements a mock jetstream.KeyValueEntry interface for the handler.
type kvEntry struct {
	key       string
	value     []byte
	operation jetstream.KeyValueOp
	revision  uint64
}

func (e *kvEntry) Key() string {
	return e.key
}

func (e *kvEntry) Value() []byte {
	return e.value
}

func (e *kvEntry) Operation() jetstream.KeyValueOp {
	return e.operation
}

func (e *kvEntry) Bucket() string {
	return "v1-objects"
}

func (e *kvEntry) Created() time.Time {
	return time.Now()
}

func (e *kvEntry) Delta() uint64 {
	return 0
}

func (e *kvEntry) Revision() uint64 {
	return e.revision
}

// kvConsumerHeartbeatInterval bounds how often startInProgressHeartbeat pings
// JetStream while a KV entry is being processed. It must stay safely below
// the "v1-sync-helper-kv-consumer" consumer's AckWait (see main.go) so a
// still-processing delivery is never mistaken for an abandoned one.
// handleUserSkillsUpdate is the main reason this matters: it can run two
// sequential v1 DB queries (each up to v1DBQueryTimeout) plus Auth0 calls
// (up to auth0CallTimeout), all while holding the destructive per-lfid
// userSkillsStaleGuard lock, and those bounds don't share a budget - their
// worst-case sum can approach or exceed AckWait. If JetStream redelivers a
// still-in-flight message, it can land on another replica, where the
// in-memory userSkillsStaleGuard cannot serialize the two.
// Set to AckWait/3, not AckWait/2: each successful InProgress() resets the
// AckWait deadline, so a single failed/timed-out heartbeat (a transient
// request hiccup on an otherwise-healthy connection) leaves the next tick
// racing the un-reset deadline if the interval only has one heartbeat's
// worth of margin. AckWait/3 keeps two full ticks of headroom after one
// miss, at negligible extra request cost.
// var, not const, so tests can shrink it rather than waiting on real
// wall-clock time.
var kvConsumerHeartbeatInterval = 10 * time.Second

// startInProgressHeartbeat periodically tells JetStream that msg is still
// being worked on, resetting its AckWait deadline without counting as a
// redelivery. Returns a stop function that must be called once processing
// finishes (successfully or not) to stop the heartbeat goroutine.
//
// The returned stop function blocks until the heartbeat goroutine has
// actually exited, not just until it has been told to. Closing done alone
// only requests a stop: if the ticker case has already been selected when
// done is closed, InProgress() can still run after stop returns, racing the
// caller's subsequent Ack/NAK. Waiting for stopped closes that window.
func startInProgressHeartbeat(msg jetstream.Msg, key string) func() {
	done := make(chan struct{})
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		ticker := time.NewTicker(kvConsumerHeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if err := msg.InProgress(); err != nil {
					logger.With(errKey, err, "key", key).Warn("failed to send InProgress heartbeat for KV JetStream message")
				}
			case <-done:
				return
			}
		}
	}()
	return func() {
		close(done)
		<-stopped
	}
}

// kvMessageHandler processes KV update messages from the consumer.
func kvMessageHandler(msg jetstream.Msg) {
	// Parse the message as a KV entry.
	headers := msg.Headers()
	subject := msg.Subject()

	// Extract key from the subject ($KV.v1-objects.{key}).
	key := ""
	if len(subject) > len("$KV.v1-objects.") {
		key = subject[len("$KV.v1-objects."):]
	}

	// A key that fits the publish subject can still be too long for the
	// direct-get subject the handlers derive from it. Dead-letter it before
	// any KV operation (lfx-self-serve-ops#1933); retrying cannot fix it.
	if err := validateObjectKey(key); err != nil {
		finishMsg(context.Background(), msg, deadletter.SourceKV, permanentOutcome("invalid_key", err))
		return
	}

	// Determine operation from headers.
	operation := jetstream.KeyValuePut // Default to PUT.
	if opHeader := headers.Get("KV-Operation"); opHeader != "" {
		switch opHeader {
		case "DEL":
			operation = jetstream.KeyValueDelete
		case "PURGE":
			operation = jetstream.KeyValuePurge
		}
	}

	// Create a mock KV entry for the handler.
	entry := &kvEntry{
		key:       key,
		value:     msg.Data(),
		operation: operation,
	}
	// KV revisions are stream sequence numbers, not consumer delivery
	// sequence numbers. Preserve them for replication acknowledgements.
	if metadata, err := msg.Metadata(); err == nil {
		entry.revision = metadata.Sequence.Stream
	} else {
		// Unknown revision must never acknowledge an outstanding write.
		logger.With(errKey, err, "key", key).Warn("KV delivery has no stream revision")
	}

	// Process the KV entry and check if retry is needed. A heartbeat keeps
	// JetStream's AckWait from expiring underneath a long-running handler
	// (see kvConsumerHeartbeatInterval). stopHeartbeat is deferred inside
	// this immediately-invoked closure - rather than called inline after
	// kvHandler, or deferred at the top of kvMessageHandler - so it still
	// runs if kvHandler panics or an early return is added later, while
	// still completing before the Ack/NAK below: startInProgressHeartbeat's
	// stop function blocks until the heartbeat goroutine has exited, and
	// that must happen before Ack/NAK, not merely before kvMessageHandler
	// returns, or a still-running heartbeat could race them.
	ctx, flag := withDeadLetterFlag(context.Background())
	stopHeartbeat := startInProgressHeartbeat(msg, key)
	var shouldRetry bool
	func() {
		defer stopHeartbeat()
		shouldRetry = kvHandler(ctx, entry)
	}()

	// ACK, NAK with backoff (giving parent objects time to be stored before
	// child objects retry), or dead-letter; see finishMsg.
	finishMsg(ctx, msg, deadletter.SourceKV, flag.outcome(shouldRetry), "key", key)
}
