// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/time/rate"

	"github.com/linuxfoundation/lfx-v1-sync-helper/internal/deadletter"
)

// --replay-dead-letters inspects and replays the dead-letter stream
// (lfx-self-serve-ops#2019, docs/dead-letter-runbook.md).
//
// Every run logs each selected record. A live run replays it:
//
//   - kv: re-PUTs the key's current v1-objects value with a revision-checked
//     Update, so the live consumer processes the latest data, never the stale
//     dead-lettered payload. A key that is now missing or deleted is reported
//     as superseded and kept; a dead-lettered DEL/PURGE is not replayed (a
//     blind re-delete could remove a newer value).
//   - wal, dynamodb, committee_events: republishes the stored payload (or, when
//     it was omitted, the source message fetched by stream sequence) to the
//     original subject. A committee_events replay also reaches every other
//     consumer of that subject.
//   - dynamodb_publish: never replayed (the event never existed); the record
//     names the table and keys to re-sync from DynamoDB.
//
// A replayed record is deleted from the dead-letter stream, so the stream's
// message count is the number of open items.

type replayDeadLettersOptions struct {
	source   deadletter.Source // "" = every source
	seqs     []uint64          // empty = every record
	dryRun   bool
	emitRate float64
	limit    int // 0 = unlimited
}

type replayDeadLettersResult struct {
	scanned  int
	selected int
	replayed int
	// alreadyReplayed counts records whose republish was deduplicated by the
	// source stream: an earlier run replayed them but failed to delete them.
	alreadyReplayed int
	superseded      int
	notReplayable   int
	missingSource   int
	skippedLimit    int
	errors          int
}

func (r replayDeadLettersResult) logFields(dryRun bool) []any {
	return []any{
		"dry_run", dryRun, "scanned", r.scanned, "selected", r.selected, "replayed", r.replayed,
		"already_replayed", r.alreadyReplayed,
		"superseded", r.superseded, "not_replayable", r.notReplayable, "missing_source", r.missingSource,
		"skipped_limit", r.skippedLimit, "errors", r.errors,
	}
}

// parseDeadLetterSeqs parses a comma-separated list of dead-letter stream
// sequences. A repeated sequence is kept once, so a record is not replayed
// and then reported missing on its second pass.
func parseDeadLetterSeqs(s string) ([]uint64, error) {
	var seqs []uint64
	seen := map[uint64]bool{}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		n, err := strconv.ParseUint(part, 10, 64)
		if err != nil || n == 0 {
			return nil, fmt.Errorf("invalid dead-letter sequence %q", part)
		}
		if seen[n] {
			continue
		}
		seen[n] = true
		seqs = append(seqs, n)
	}
	return seqs, nil
}

// parseDeadLetterSource validates a --dlq-source value.
func parseDeadLetterSource(s string) (deadletter.Source, error) {
	switch src := deadletter.Source(strings.TrimSpace(s)); src {
	case "", deadletter.SourceKV, deadletter.SourceWAL, deadletter.SourceDynamoDB,
		deadletter.SourceCommitteeEvents, deadletter.SourceDynamoDBPublish:
		return src, nil
	default:
		return "", fmt.Errorf("unknown dead-letter source %q", s)
	}
}

// replayStreams is the subset of jetstream.JetStream the replay uses.
type replayStreams interface {
	Stream(ctx context.Context, name string) (jetstream.Stream, error)
	PublishMsg(ctx context.Context, msg *nats.Msg, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error)
}

func replayDeadLetters(ctx context.Context, js replayStreams, objects jetstream.KeyValue, opts replayDeadLettersOptions) (replayDeadLettersResult, error) {
	var res replayDeadLettersResult
	dlq, err := js.Stream(ctx, deadletter.StreamName)
	if err != nil {
		return res, fmt.Errorf("open dead-letter stream: %w", err)
	}
	seqs := opts.seqs
	if len(seqs) == 0 {
		info, err := dlq.Info(ctx)
		if err != nil {
			return res, fmt.Errorf("dead-letter stream info: %w", err)
		}
		if info.State.Msgs > 0 {
			for seq := info.State.FirstSeq; seq <= info.State.LastSeq; seq++ {
				seqs = append(seqs, seq)
			}
		}
	}

	limiter := rate.NewLimiter(rate.Limit(opts.emitRate), 1)
	for _, seq := range seqs {
		if ctx.Err() != nil {
			return res, ctx.Err()
		}
		raw, err := dlq.GetMsg(ctx, seq)
		if err != nil {
			if errors.Is(err, jetstream.ErrMsgNotFound) {
				if len(opts.seqs) > 0 {
					logger.With("dlq_seq", seq).WarnContext(ctx, "dead-letter record not found")
					res.errors++
				}
				continue
			}
			res.errors++
			logger.With(errKey, err, "dlq_seq", seq).ErrorContext(ctx, "failed to read dead-letter record")
			continue
		}
		res.scanned++
		source := deadletter.Source(strings.TrimPrefix(raw.Subject, deadletter.SubjectPrefix+"."))
		if opts.source != "" && source != opts.source {
			continue
		}
		res.selected++
		log := logger.With(deadLetterLogFields(seq, source, raw)...)
		if opts.limit > 0 && res.selected > opts.limit {
			res.skippedLimit++
			continue
		}

		if source == deadletter.SourceDynamoDBPublish {
			var failure deadletter.PublishFailure
			if err := json.Unmarshal(raw.Data, &failure); err == nil {
				log = log.With("table", failure.TableName, "keys", failure.Keys, "sequence_number", failure.SequenceNumber,
					"event_name", failure.EventName, "keys_omitted", failure.KeysOmitted)
			}
			log.InfoContext(ctx, "dead-letter record is not replayable; re-sync the item from DynamoDB (see runbook)")
			res.notReplayable++
			continue
		}

		if opts.dryRun {
			log.InfoContext(ctx, "[dry-run] would replay dead-letter record")
			continue
		}
		if err := limiter.Wait(ctx); err != nil {
			return res, err
		}

		outcome, err := replayDeadLetter(ctx, js, objects, source, raw)
		if err != nil {
			res.errors++
			log.With(errKey, err).ErrorContext(ctx, "failed to replay dead-letter record")
			continue
		}
		switch outcome {
		case "replayed", "already_replayed":
			if outcome == "replayed" {
				res.replayed++
			} else {
				res.alreadyReplayed++
			}
			if err := dlq.DeleteMsg(ctx, seq); err != nil {
				res.errors++
				log.With(errKey, err).ErrorContext(ctx, "replayed dead-letter record but failed to delete it; do not replay it again")
				continue
			}
			if outcome == "replayed" {
				log.InfoContext(ctx, "replayed dead-letter record")
			} else {
				log.WarnContext(ctx, "dead-letter record was already replayed (republish deduplicated); deleted it")
			}
		case "superseded":
			res.superseded++
			log.InfoContext(ctx, "dead-letter record is superseded: its key is missing or deleted; kept for review")
		case "not_replayable":
			res.notReplayable++
			log.InfoContext(ctx, "dead-letter record is not replayable automatically; kept for manual reconciliation")
		case "missing_source":
			res.missingSource++
			log.WarnContext(ctx, "dead-letter record has no payload and its source message is gone; kept for manual reconciliation")
		}
	}

	if res.errors > 0 {
		return res, fmt.Errorf("%d dead-letter records failed", res.errors)
	}
	return res, nil
}

// replayDeadLetter replays one record. It returns "replayed",
// "already_replayed" (the republish was deduplicated: an earlier run published
// it), "superseded", "not_replayable" or "missing_source".
func replayDeadLetter(ctx context.Context, js replayStreams, objects jetstream.KeyValue, source deadletter.Source, raw *jetstream.RawStreamMsg) (string, error) {
	origSubject := raw.Header.Get(deadletter.HeaderSubject)
	if origSubject == "" {
		return "not_replayable", nil
	}

	if source == deadletter.SourceKV {
		if op := raw.Header.Get("KV-Operation"); op == "DEL" || op == "PURGE" {
			return "not_replayable", nil
		}
		key := strings.TrimPrefix(origSubject, "$KV.v1-objects.")
		if key == origSubject || validateObjectKey(key) != nil {
			return "not_replayable", nil
		}
		entry, err := objects.Get(ctx, key)
		if errors.Is(err, jetstream.ErrKeyNotFound) || errors.Is(err, jetstream.ErrKeyDeleted) {
			return "superseded", nil
		}
		if err != nil {
			return "", fmt.Errorf("read current value: %w", err)
		}
		if _, err := objects.Update(ctx, key, entry.Value(), entry.Revision()); err != nil {
			if isRevisionMismatchError(err) {
				// A newer revision was written since the read; the live
				// consumer processes it, which is what a replay would do.
				return "replayed", nil
			}
			return "", fmt.Errorf("re-put current value: %w", err)
		}
		return "replayed", nil
	}

	data := raw.Data
	if raw.Header.Get(deadletter.HeaderPayloadOmitted) == "true" {
		srcStream := raw.Header.Get(deadletter.HeaderStream)
		srcSeq, err := strconv.ParseUint(raw.Header.Get(deadletter.HeaderStreamSeq), 10, 64)
		if srcStream == "" || err != nil || srcSeq == 0 {
			return "missing_source", nil
		}
		stream, err := js.Stream(ctx, srcStream)
		if err != nil {
			return "", fmt.Errorf("open source stream: %w", err)
		}
		orig, err := stream.GetMsg(ctx, srcSeq)
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			return "missing_source", nil
		}
		if err != nil {
			return "", fmt.Errorf("read source message: %w", err)
		}
		data = orig.Data
	}

	msg := nats.NewMsg(origSubject)
	msg.Data = data
	for k, v := range raw.Header {
		if strings.HasPrefix(k, "Lfx-Dlq-") || strings.HasPrefix(strings.ToLower(k), "nats-") {
			continue
		}
		msg.Header[k] = append([]string(nil), v...)
	}
	msg.Header.Set(nats.MsgIdHdr, "dlq-replay:"+strconv.FormatUint(raw.Sequence, 10))
	ack, err := js.PublishMsg(ctx, msg)
	if err != nil {
		return "", fmt.Errorf("republish: %w", err)
	}
	if ack != nil && ack.Duplicate {
		return "already_replayed", nil
	}
	return "replayed", nil
}

// deadLetterLogFields are the log fields for one record. The payload is never
// logged; it can carry PII.
func deadLetterLogFields(seq uint64, source deadletter.Source, raw *jetstream.RawStreamMsg) []any {
	h := raw.Header
	return []any{
		"dlq_seq", seq, "dlq_source", string(source),
		"subject", truncateForLog(h.Get(deadletter.HeaderSubject)),
		"stream", h.Get(deadletter.HeaderStream), "consumer", h.Get(deadletter.HeaderConsumer),
		"stream_sequence", h.Get(deadletter.HeaderStreamSeq), "deliveries", h.Get(deadletter.HeaderDeliveries),
		"dlq_class", h.Get(deadletter.HeaderClass), "dlq_reason", h.Get(deadletter.HeaderReason),
		"dlq_error", h.Get(deadletter.HeaderError), "dlq_time", h.Get(deadletter.HeaderTime),
		"payload_omitted", h.Get(deadletter.HeaderPayloadOmitted) == "true", "payload_bytes", len(raw.Data),
	}
}
