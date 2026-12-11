// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"bytes"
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
// A whole-stream run (no --dlq-seq) holds back the records whose republish
// could overwrite newer state, because the live handlers apply them without an
// age check: every committee_events record (the v1 PATCH is built from the
// event snapshot), and every wal or dynamodb delete (WAL DELETE, DynamoDB
// REMOVE). A wal or dynamodb record whose payload was omitted or cannot be
// decoded is held back too, since it cannot be told apart from a delete, and
// so is a DynamoDB INSERT or MODIFY whose new_image has no parseable known
// timestamp, which the live handler would write over newer state. Held
// records are counted as needs_review, logged and kept; an operator replays
// one by listing it with --dlq-seq after checking the current state.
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
	// needsReview counts records a whole-stream run held back (see above).
	needsReview  int
	skippedLimit int
	errors       int
}

func (r replayDeadLettersResult) logFields(dryRun bool) []any {
	return []any{
		"dry_run", dryRun, "scanned", r.scanned, "selected", r.selected, "replayed", r.replayed,
		"already_replayed", r.alreadyReplayed,
		"superseded", r.superseded, "not_replayable", r.notReplayable, "missing_source", r.missingSource,
		"needs_review", r.needsReview,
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
	// A non-empty value with no sequence (e.g. ", ," or " ") is a mistyped
	// scope, not a request for every record: an empty list means the whole
	// stream.
	if s != "" && len(seqs) == 0 {
		return nil, fmt.Errorf("no dead-letter sequence in %q", s)
	}
	return seqs, nil
}

// parseDeadLetterSeqFlag parses --dlq-seq. set reports whether the flag was
// passed: a passed flag with an empty value (e.g. an unset shell variable)
// is rejected, because an empty list means the whole stream.
func parseDeadLetterSeqFlag(set bool, s string) ([]uint64, error) {
	if set && strings.TrimSpace(s) == "" {
		return nil, errors.New("--dlq-seq names no sequence; omit it to process the whole stream")
	}
	return parseDeadLetterSeqs(s)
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
	r := &deadLetterReplayer{js: js, objects: objects, dlq: dlq, opts: opts, res: &res,
		limiter: rate.NewLimiter(rate.Limit(opts.emitRate), 1)}

	if len(opts.seqs) > 0 {
		for _, seq := range opts.seqs {
			if ctx.Err() != nil {
				return res, ctx.Err()
			}
			raw, err := dlq.GetMsg(ctx, seq)
			if err != nil {
				res.errors++
				if errors.Is(err, jetstream.ErrMsgNotFound) {
					logger.With("dlq_seq", seq).WarnContext(ctx, "dead-letter record not found")
				} else {
					logger.With(errKey, err, "dlq_seq", seq).ErrorContext(ctx, "failed to read dead-letter record")
				}
				continue
			}
			if err := r.process(ctx, seq, raw); err != nil {
				return res, err
			}
		}
	} else {
		info, err := dlq.Info(ctx)
		if err != nil {
			return res, fmt.Errorf("dead-letter stream info: %w", err)
		}
		// Visit only surviving records: ask for the next message matching the
		// filter at or after a sequence, bounded by the last sequence at the
		// start. Replayed records are deleted, so the range is mostly gaps.
		filter := deadletter.SubjectPrefix + ".>"
		if opts.source != "" {
			filter = deadletter.Subject(opts.source)
		}
		last := info.State.LastSeq
		for next := info.State.FirstSeq; info.State.Msgs > 0 && next <= last; {
			if ctx.Err() != nil {
				return res, ctx.Err()
			}
			raw, err := dlq.GetMsg(ctx, next, jetstream.WithGetMsgSubject(filter))
			if errors.Is(err, jetstream.ErrMsgNotFound) {
				break
			}
			if err != nil {
				res.errors++
				logger.With(errKey, err, "dlq_seq", next).ErrorContext(ctx, "failed to read dead-letter record; stopping the scan")
				break
			}
			if raw.Sequence > last {
				break
			}
			next = raw.Sequence + 1
			if err := r.process(ctx, raw.Sequence, raw); err != nil {
				return res, err
			}
		}
	}

	if res.errors > 0 {
		return res, fmt.Errorf("%d dead-letter records failed", res.errors)
	}
	return res, nil
}

// deadLetterReplayer holds the state of one --replay-dead-letters run.
type deadLetterReplayer struct {
	js      replayStreams
	objects jetstream.KeyValue
	dlq     jetstream.Stream
	opts    replayDeadLettersOptions
	res     *replayDeadLettersResult
	limiter *rate.Limiter
}

// process handles one record. It returns an error only when the run must stop
// (context cancelled); per-record failures are counted in res.errors.
func (r *deadLetterReplayer) process(ctx context.Context, seq uint64, raw *jetstream.RawStreamMsg) error {
	res := r.res
	res.scanned++
	source := deadletter.Source(strings.TrimPrefix(raw.Subject, deadletter.SubjectPrefix+"."))
	if r.opts.source != "" && source != r.opts.source {
		return nil
	}
	res.selected++
	log := logger.With(deadLetterLogFields(seq, source, raw)...)
	if r.opts.limit > 0 && res.selected > r.opts.limit {
		res.skippedLimit++
		return nil
	}

	if source == deadletter.SourceDynamoDBPublish {
		if failure, err := decodePublishFailure(raw.Data); err == nil {
			log = log.With("table", failure.TableName, "keys", failure.Keys, "sequence_number", failure.SequenceNumber,
				"event_name", failure.EventName, "keys_omitted", failure.KeysOmitted)
		}
		log.InfoContext(ctx, "dead-letter record is not replayable; re-sync the item from DynamoDB (see runbook)")
		res.notReplayable++
		return nil
	}

	if len(r.opts.seqs) == 0 {
		if why := replayHoldReason(source, raw); why != "" {
			res.needsReview++
			log.With("hold_reason", why).InfoContext(ctx, "dead-letter record held back from a whole-stream replay; check the current state, then replay it with --dlq-seq")
			return nil
		}
	}

	if r.opts.dryRun {
		log.InfoContext(ctx, "[dry-run] would replay dead-letter record")
		return nil
	}
	if err := r.limiter.Wait(ctx); err != nil {
		return err
	}

	outcome, err := replayDeadLetter(ctx, r.js, r.objects, source, raw)
	if err != nil {
		res.errors++
		log.With(errKey, err).ErrorContext(ctx, "failed to replay dead-letter record")
		return nil
	}
	switch outcome {
	case "replayed", "already_replayed":
		if outcome == "replayed" {
			res.replayed++
		} else {
			res.alreadyReplayed++
		}
		if err := r.dlq.DeleteMsg(ctx, seq); err != nil {
			res.errors++
			log.With(errKey, err).ErrorContext(ctx, "replayed dead-letter record but failed to delete it; do not replay it again")
			return nil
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
	return nil
}

// decodePublishFailure decodes a dynamodb_publish record. Numbers stay
// json.Number, as the publisher wrote them, so a key above 2^53 is logged
// exactly.
func decodePublishFailure(data []byte) (deadletter.PublishFailure, error) {
	var failure deadletter.PublishFailure
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	err := dec.Decode(&failure)
	return failure, err
}

// replayHoldReason returns why a whole-stream run must hold raw back, or ""
// when it may be replayed. The live handlers apply these records without an
// age check, so an old one could overwrite newer state.
func replayHoldReason(source deadletter.Source, raw *jetstream.RawStreamMsg) string {
	switch source {
	case deadletter.SourceCommitteeEvents:
		return "committee_event"
	case deadletter.SourceWAL, deadletter.SourceDynamoDB:
	default:
		return ""
	}
	if raw.Header.Get(deadletter.HeaderPayloadOmitted) == "true" || len(raw.Data) == 0 {
		return "payload_omitted"
	}
	if source == deadletter.SourceWAL {
		var event WALEvent
		if err := json.Unmarshal(raw.Data, &event); err != nil {
			return "undecodable_payload"
		}
		if event.ActionKind() == ActionDelete {
			return "delete"
		}
		return ""
	}
	var event DynamoDBStreamEvent
	if err := json.Unmarshal(raw.Data, &event); err != nil {
		return "undecodable_payload"
	}
	if strings.EqualFold(event.EventName, "REMOVE") {
		return "delete"
	}
	// shouldDynamoDBUpdate writes whenever an image lacks a parseable known
	// timestamp, so only a timestamped image is ordered against the stored
	// entry.
	ts := firstTimestamp(event.NewImage, knownTimestampFields...)
	if ts == "" {
		return "unordered_upsert"
	}
	if _, err := parseTimestamp(ts); err != nil {
		return "unordered_upsert"
	}
	return ""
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
