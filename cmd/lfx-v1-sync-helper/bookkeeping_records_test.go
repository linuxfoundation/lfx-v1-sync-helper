// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func bookkeepingLegacyFixtures() map[string]string {
	hash := strings.Repeat("a", 64)
	return map[string]string{
		"create_attempt.committee.committee-1":          `{"version":1,"operation_id":"00000000-0000-4000-8000-000000000001","project_sfid":"project-1","started_at":"2026-01-02T03:04:05.123456789Z","fingerprint":"` + hash + `","creator_hash":"` + hash + `"}`,
		"create_attempt.committee_member.member-1":      `{"version":1,"committee_uid":"committee-1","committee_sfid":"c1","project_sfid":"p1"}`,
		committeeScopePrefix + hash:                     `{"version":1,"uid":"committee-1","operation_id":"00000000-0000-4000-8000-000000000001"}`,
		"create_deleted.committee_member.member-1":      "1",
		"cleanup_attempt.committee_member.member-2":     `{"version":1,"phase":"dispatched","fingerprint":"` + hash + `"}`,
		"pending.v2_to_v1.update.committee.committee-1": "1700000000:" + hash,
		"pending.v1_to_v2.delete.committee.committee-1": "1700000001",
		memberCreateClaimPrefix + "committee-1." + hash: `{"holders":[{"record_sfid":"r1","token":"token1","claimed_at":1700000002}]}`,
		memberCreateClaimPrefix + "committee-2." + hash: tombstoneMarker,
		memberBackfillLockKey:                           `{"owner":"job-1","heartbeat_at":"0001-01-01T00:00:00Z"}`,
		committeeSettingsHoldKeyPrefix + "committee-1":  `{"committee_uid":"committee-1","committee_sfid":"c1","project_sfid":"p1","original_enable_voting":true,"original_business_email_required":false,"original_v1_enable_voting":false,"relaxed_fields":["enable_voting"],"state":"relaxed","created_at":"2026-01-02T03:04:05.123456789Z"}`,
		formationReconcilePrefix + "project-1":          `{"project_uid":"project-1","sfid":"p1","source_revision":18446744073709551615,"due":"2026-01-02T03:04:05Z","field_versions":{"lead":42}}`,
		"committee_review_reconcile.c1":                 "committee-1",
		"committee_review_write.c1":                     `{"ID":"review-1","Username":"synthetic-reviewer","ReviewedAt":"2026-01-02T03:04:05.123456789Z"}`,
		"committee_review_write.c2":                     "",
		"workspace.uid.org-1.abc":                       `{"uid":"workspace-1","projects":[{"slug":"project-a","uid":"p1"}]}`,
		"workspace.uid.org-1.fbc":                       "workspace-legacy-1",
	}
}

func TestBookkeepingLegacyRoundTrip(t *testing.T) {
	for key, value := range bookkeepingLegacyFixtures() {
		t.Run(key, func(t *testing.T) {
			record, known, err := bookkeepingRecordForKey(key)
			if !known || err != nil {
				t.Fatalf("classify key: known=%t, err=%v", known, err)
			}
			row, err := record.row([]byte(value))
			if err != nil {
				t.Fatal(err)
			}
			var payload map[string]json.RawMessage
			if err := json.Unmarshal(row, &payload); err != nil {
				t.Fatal(err)
			}
			// Simulate the SQL read's projection: key columns and revisions
			// are not part of the legacy value.
			for i, column := range strings.Split(record.family.keys, ",") {
				if string(payload[column]) != `"`+record.identity[i]+`"` {
					t.Fatalf("row lacks identity column %s", column)
				}
				delete(payload, column)
			}
			projected, err := json.Marshal(payload)
			if err != nil {
				t.Fatal(err)
			}
			got, err := record.family.legacyValue(projected)
			if err != nil {
				t.Fatal(err)
			}
			if canonicalBookkeepingFixture(t, string(got)) != canonicalBookkeepingFixture(t, value) {
				t.Fatalf("round-trip got %s, want %s", got, value)
			}
		})
	}
}

func canonicalBookkeepingFixture(t *testing.T, value string) string {
	t.Helper()
	if !strings.HasPrefix(value, "{") {
		return value
	}
	var data any
	decoder := json.NewDecoder(strings.NewReader(value))
	decoder.UseNumber()
	if err := decoder.Decode(&data); err != nil {
		t.Fatal(err)
	}
	canonical, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	return string(canonical)
}

func TestBookkeepingRejectsInvalidIdentities(t *testing.T) {
	for _, key := range []string{
		"create_attempt.committee.",
		"pending.unknown.update.project.p1",
		"pending.v1_to_v2.unknown.project.p1",
		committeeScopePrefix + strings.Repeat("x", 64),
		memberCreateClaimPrefix + "committee-1." + strings.Repeat("x", 64),
		"workspace.uid.org-1.123456789",
	} {
		t.Run(key, func(t *testing.T) {
			if _, known, err := bookkeepingRecordForKey(key); !known || err == nil {
				t.Fatalf("invalid bookkeeping identity accepted: known=%t, err=%v", known, err)
			}
		})
	}
}
