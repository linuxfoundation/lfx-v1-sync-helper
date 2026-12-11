# Dead-letter handling runbook

Applies to lfx-v1-sync-helper and the dynamodb-stream-consumer. Introduced in
[lfx-self-serve-ops#2019](https://github.com/linuxfoundation/lfx-self-serve-ops/issues/2019)
(private repository).

A message that a JetStream consumer cannot process is written to the
`dlq_v1_sync_helper` stream and then terminated. Before this change, such a
message was dropped silently once `MaxDeliver` was reached. This runbook
covers the pattern, the alert, and how to inspect and replay records.

## Pattern

### Retries

Every durable consumer uses the same settings, from `jsMaxDeliver` and
`jsRetryDelay` in `cmd/lfx-v1-sync-helper/dead_letter.go`.

| Consumer | Stream | MaxDeliver | AckWait | NAK delay after delivery 1, 2 | Dead-letter source |
|---|---|---|---|---|---|
| `v1-sync-helper-kv-consumer` | `KV_v1-objects` | 3 | 30s (with an InProgress heartbeat) | 2s, 10s | `kv` |
| `v1-sync-helper-wal-consumer` | `wal_listener` | 3 | 30s | 2s, 10s | `wal` |
| `v1-sync-helper-dynamodb-consumer` | `dynamodb_streams` | 3 | 30s | 2s, 10s | `dynamodb` |
| `v1-sync-helper-committee-events-consumer` | `committee_events` | 3 | 90s (65s processing deadline) | 2s, 10s (70s for a pending create or settings mapping race) | `committee_events` |
| dynamodb-stream-consumer publisher | n/a | n/a | n/a | backoff capped at 60s | `dynamodb_publish` |

### Classification

Each message ends in exactly one of these outcomes (see `finishMsg`):

| Outcome | Action | Examples |
|---|---|---|
| Success or expected skip | ACK | Processed; echo of this service's own write; v2-authored record; unknown object type; empty PUT |
| Transient failure, deliveries left | NAK with delay | Mapping-store outage; v1 or v2 API error marked retryable; KV revision race; `v1-objects` KV read or write failure (WAL, DynamoDB) |
| Transient failure on the last delivery | Dead-letter (`exhausted`), then Term | The same failure, three times |
| Permanent failure | Dead-letter (`permanent`), then Term | Undecodable payload or invalid event (all four consumers, including a committee-events body that cannot be decoded); invalid KV key (#1933), including a committee-events id that is not a UUID; invalid reference id; a stored `v1-objects` value that cannot be decoded or a value that cannot be encoded (WAL, DynamoDB); committee create rejected for manual reconciliation; project create or update that failed for a non-transient reason |
| Unpublishable DynamoDB stream record | Dead-letter (`dynamodb_publish`) before the checkpoint advances | Record larger than the NATS max payload even after dropping images (#1936); record without a sequence number |

To dead-letter a new kind of permanent failure:

- In a committee-events processor, return an error that the handler maps to
  `permanentOutcome` (for example one wrapping `errInvalidIndexingEvent` or
  `ErrInvalidKey`).
- In the KV, WAL or DynamoDB paths, call `flagPermanentFailure(ctx, "<reason>", err)`
  before returning `false`.

A retry in the KV, WAL or DynamoDB paths should return `retryTransient(ctx, err)`
rather than a bare `true`, so an `exhausted` record carries the error in
`Lfx-Dlq-Error`. A bare `false` means success or an expected skip.

Reasons are short snake_case codes. They must not contain identifiers or PII.

### Known gap

A crash or an AckWait expiry on the last delivery is not captured, because the
handler never gets control back to write the record. The KV heartbeat and the
committee processing deadline (shorter than AckWait) make this rare.
`nats.jetstream_consumer_num_redelivered` on the consumers is the signal to
watch for it.

### Failures while writing the dead-letter record

- **JetStream consumers:**
  - If the dead-letter publish fails while deliveries remain, the message is
    NAKed and the next delivery tries again.
  - On the last delivery, the failure is logged at ERROR
    (`dead-letter publish failed; message dropped and must be reconciled manually`)
    with the stream, consumer and stream sequence, and the message is
    terminated.
- **dynamodb-stream-consumer:** retries the dead-letter publish with backoff
  and does not advance the shard checkpoint until it succeeds. A missing
  dead-letter stream therefore stalls the shard rather than losing the record.

## Record format

The subject is `dlq.v1_sync_helper.<source>`. The body is the original payload
and the original headers are copied, except JetStream `Nats-*` directives. The
service adds these headers:

| Header | Meaning |
|---|---|
| `Lfx-Dlq-Subject` | Original subject (for `kv`, `$KV.v1-objects.<key>`) |
| `Lfx-Dlq-Stream`, `Lfx-Dlq-Consumer` | Source stream and consumer |
| `Lfx-Dlq-Stream-Seq` | Source stream sequence (the KV revision for `kv`) |
| `Lfx-Dlq-Deliveries` | Delivery count when the message was dead-lettered |
| `Lfx-Dlq-Class` | `permanent` or `exhausted` |
| `Lfx-Dlq-Reason` | Reason code (also the TermWithReason reason) |
| `Lfx-Dlq-Error` | Error text, truncated to 1 KiB |
| `Lfx-Dlq-Time` | When the record was written (UTC) |
| `Lfx-Dlq-Payload-Omitted` | `true` when the payload was too large for the dead-letter stream. Replay then reads it from the source stream by sequence. |

`dynamodb_publish` records have no source message. Their body is a JSON
`deadletter.PublishFailure` with the table, shard, sequence number, event id
and name, keys, sizes and error.

Retention is 30 days (`maxAge: 720h`). The source streams keep messages for 14
days, so a record with an omitted payload can only be replayed while its source
message is still there.

The records hold the same data as the source streams, which can include PII.
Include `dlq_v1_sync_helper` in any retention or erasure process that covers
those streams.

## Alert

The monitors are defined in
[`lfx-monitoring-terraform`](https://github.com/linuxfoundation/lfx-monitoring-terraform)
(`nats-dlq.tf`, private repository), one per environment. The NATS exporter sends the
JetStream stream metrics, tagged with `stream_name` and `env`. Production
alerts notify `@webhook-LFX-V2-incidentio`.

| Monitor | Query (production) | Priority (prod) |
|---|---|---|
| Dead-lettered messages | `change(max(last_15m),last_15m):max:nats.jetstream_stream_last_seq{env:production,stream_name:dlq_v1_sync_helper} > 0` | P3 |
| Dead-letter backlog not cleared for 24h | `min(last_1d):max:nats.jetstream_stream_total_messages{env:production,stream_name:dlq_v1_sync_helper}.rollup(min) > 0` | P4 |
| Dead-letter publish failed | log alert on `service:lfx-v1-sync-helper status:error "dead-letter publish failed"` | P3 |

The first monitor uses `last_seq`, not the message count: replaying deletes
records, but the sequence only grows. It compares each point with the point
15 minutes earlier, so one new record keeps it in alert for 15 to 30 minutes.

The second monitor fires when the stream has never been empty for 24 hours.
That does not mean any one record is a day old: records arriving and being
replayed in overlapping batches also keep it non-empty. Clear the backlog to
recover it.

**Logs.** Every dead letter is also logged at ERROR, so a log monitor or log
search can back up the metric:

- `JetStream message dead-lettered`, with fields `dlq_source`, `dlq_class`,
  `dlq_reason`, `stream`, `consumer`, `stream_sequence`, `deliveries`.
- `DynamoDB stream record dead-lettered` from the dynamodb-stream-consumer.
- `dead-letter publish failed; message dropped and must be reconciled manually`
  is the message that was lost. The third monitor alerts on it.

## Inspect

**Using the replay Job (preferred).** Apply
`manifests/replay-dead-letters-job.yaml` unchanged; it is a dry run. It logs
every record (sequence, source, subject, class, reason, error, deliveries and
payload size), never the payload:

```bash
kubectl --context lfx-v2-prod -n v1-sync-helper apply -f manifests/replay-dead-letters-job.yaml
kubectl --context lfx-v2-prod -n v1-sync-helper logs -f job/replay-dead-letters
```

**Using the `nats` CLI**, with a context for the cluster's NATS:

```bash
nats stream info dlq_v1_sync_helper
nats stream subjects dlq_v1_sync_helper          # count per source
nats stream view dlq_v1_sync_helper --subject 'dlq.v1_sync_helper.kv'
nats stream get dlq_v1_sync_helper <seq>          # headers and payload of one record
```

Then group the records by `Lfx-Dlq-Reason` and `Lfx-Dlq-Error`. A burst of
`exhausted` records with the same error usually means a downstream outage, such
as the v1 API, a v2 service or the mapping store. Scattered `permanent` records
point to bad source data.

## Fix, then replay

1. **Fix the cause first**, or the replayed messages are dead-lettered again:
   - Downstream outage: wait for recovery.
   - Code bug: deploy the fix.
   - Bad source data: correct it in v1. The correction is a new write that
     syncs by itself, and the record can be purged.
2. **Dry-run the replay** for the records you intend to replay. Edit the Job args:

   ```yaml
   args: ["--replay-dead-letters", "--dlq-seq", "12,13,40", "--dry-run"]
   # or: ["--replay-dead-letters", "--dlq-source", "wal", "--dry-run"]
   ```

   A `--dlq-seq` value that names no sequence (for example `", ,"`, or `""`
   from an unset shell variable) is rejected, so a mistyped list cannot widen
   a run to the whole stream.

3. **Run the replay live** by removing `--dry-run`. Pacing follows `--emit-rate`
   (default 2/s) and `--limit` caps the records processed. The replay depends
   on the source:

   | Source | What replay does | When it is kept for manual review instead |
   |---|---|---|
   | `kv` | Re-PUTs the key's **current** `v1-objects` value with a revision-checked Update, so the consumer processes the latest data, not the stale payload | The key is now missing or deleted (`superseded`); or the record was a DEL/PURGE, which is not replayed because a blind re-delete could remove a newer value |
   | `wal`, `dynamodb` | Republishes the stored payload (or the source message, if the payload was omitted) to the original subject | Payload omitted and the source message has aged out (`missing_source`). **Without `--dlq-seq`:** every delete (WAL `DELETE`, DynamoDB `REMOVE`), every DynamoDB `INSERT` or `MODIFY` whose `new_image` has no parseable `modified_at`, `last_modified_at`, `last_modified_time` or `date_modified`, and every record whose payload was omitted or cannot be decoded (`needs_review`) |
   | `committee_events` | Same as `wal`. **Also reaches every other consumer of that subject**, so check those consumers handle the replay idempotently | Same as `wal`. **Without `--dlq-seq`:** every record (`needs_review`) |
   | `dynamodb_publish` | Never replayed | Always. Re-sync the item from DynamoDB: correct the oversized item at the source, or run the Meltano DynamoDB backfill for the table |

   **Held-back records (`needs_review`).** A run without `--dlq-seq` does not
   replay records that could overwrite newer state, because the live handlers
   apply them without comparing their age: a committee event's v1 PATCH is
   built from the event snapshot (an old rename would revert a newer one), and
   a WAL delete or DynamoDB `REMOVE` would mark a recreated item deleted, and
   the DynamoDB handler writes an upsert over the stored entry whenever the
   image has no timestamp it can compare. Each is logged (`dead-letter record
   held back from a whole-stream replay`, with `hold_reason`
   `committee_event`, `delete`, `unordered_upsert`, `payload_omitted` or
   `undecodable_payload`), counted in `needs_review`, and kept in the stream.
   For each one, check the current state in v1 and v2 (and DynamoDB). If the
   record is still the latest change, replay it by listing it:
   `["--replay-dead-letters", "--dlq-seq", "<seq>"]`. If it is superseded,
   purge it (step 4).

   Each replayed record is deleted from the stream. If an earlier run
   republished a record but could not delete it, the source stream
   deduplicates the second publish (`Nats-Msg-Id = dlq-replay:<seq>`, within
   its duplicate window); the record is counted as `already_replayed` and
   deleted. The Job exits non-zero if any record failed.

4. **Purge records you have resolved by hand:**

   ```bash
   nats stream rmm dlq_v1_sync_helper <seq>
   ```

   Do not purge the whole stream to silence the alert: each record is a change
   that has not been synced.

## Rollout notes

- The chart creates the stream (`natsResources.stream_dead_letter`). The app
  and the dynamodb-stream-consumer also create it at startup if it is missing,
  for local runs. Its definition must match `internal/deadletter.StreamConfig()`.
- The dynamodb-stream-consumer's subject can be overridden with `DLQ_SUBJECT`.
  It must be a literal subject under `dlq.v1_sync_helper.>`; the consumer
  refuses to start otherwise.
- Other services adopt the pattern with their own `dlq.<service>.>` subjects and
  `dlq_<service>` streams.
