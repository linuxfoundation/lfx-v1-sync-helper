// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"strings"
	"testing"

	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
)

func withFakeCommitteeBase(t *testing.T, base *committeeservice.CommitteeBaseWithReadonlyAttributes) {
	t.Helper()
	orig := fetchCommitteeBase
	fetchCommitteeBase = func(context.Context, string) (*committeeservice.CommitteeBaseWithReadonlyAttributes, string, error) {
		return base, "1", nil
	}
	t.Cleanup(func() { fetchCommitteeBase = orig })
}

func TestSyncSingleCommittee_AlreadyMappedNoOp(t *testing.T) {
	h := setupSyncTest(t, 201, `{"ID":"a0a000000000002AAA"}`)
	h.seed(t, "committee.uid.00000000-0000-4000-8000-0000000000c1", "project-a:a0a000000000002AAA")

	if err := syncSingleCommittee(t.Context(), "00000000-0000-4000-8000-0000000000c1", false); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if requests := h.recordedRequests(); len(requests) != 0 {
		t.Fatalf("expected no v1 requests, got %+v", requests)
	}
}

func TestSyncSingleCommittee_CreatesMissingMapping(t *testing.T) {
	h := setupSyncTest(t, 201, `{"ID":"a0a000000000002AAA"}`)
	h.seed(t, "project.uid.00000000-0000-4000-8000-0000000000a1", "project-a")
	withFakeCommitteeBase(t, &committeeservice.CommitteeBaseWithReadonlyAttributes{
		UID:        strPtr("00000000-0000-4000-8000-0000000000c1"),
		ProjectUID: strPtr("00000000-0000-4000-8000-0000000000a1"),
		Name:       strPtr("Orphaned Committee"),
		Category:   strPtr("Other"),
		JoinMode:   "open",
	})

	if err := syncSingleCommittee(t.Context(), "00000000-0000-4000-8000-0000000000c1", false); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	requests := h.recordedRequests()
	if len(requests) != 1 {
		t.Fatalf("v1 create requests = %+v, want 1", requests)
	}
	if got := requests[0].Body["Name"]; got != "Orphaned Committee" {
		t.Errorf("Name = %v, want %q", got, "Orphaned Committee")
	}
	h.assertMapping(t, "committee.sfid.a0a000000000002AAA", "00000000-0000-4000-8000-0000000000c1")
	h.assertMapping(t, "committee.uid.00000000-0000-4000-8000-0000000000c1", "project-a:a0a000000000002AAA")
}

func TestSyncSingleCommittee_DryRunDoesNotCallV1(t *testing.T) {
	h := setupSyncTest(t, 201, `{"ID":"a0a000000000002AAA"}`)
	h.seed(t, "project.uid.00000000-0000-4000-8000-0000000000a1", "project-a")
	withFakeCommitteeBase(t, &committeeservice.CommitteeBaseWithReadonlyAttributes{
		UID:        strPtr("00000000-0000-4000-8000-0000000000c1"),
		ProjectUID: strPtr("00000000-0000-4000-8000-0000000000a1"),
		Name:       strPtr("Orphaned Committee"),
		Category:   strPtr("Other"),
		JoinMode:   "open",
	})

	if err := syncSingleCommittee(t.Context(), "00000000-0000-4000-8000-0000000000c1", true); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if requests := h.recordedRequests(); len(requests) != 0 {
		t.Fatalf("expected no v1 requests in dry-run, got %+v", requests)
	}
	if _, err := h.store.Get(t.Context(), "committee.uid.00000000-0000-4000-8000-0000000000c1"); err == nil {
		t.Fatal("expected no mapping to be written in dry-run")
	}
}

func TestSyncSingleCommittee_MissingProjectMappingErrors(t *testing.T) {
	setupSyncTest(t, 201, `{"ID":"a0a000000000002AAA"}`)
	withFakeCommitteeBase(t, &committeeservice.CommitteeBaseWithReadonlyAttributes{
		UID:        strPtr("00000000-0000-4000-8000-0000000000c1"),
		ProjectUID: strPtr("00000000-0000-4000-8000-0000000000a1"),
		Name:       strPtr("Orphaned Committee"),
		Category:   strPtr("Other"),
	})

	err := syncSingleCommittee(t.Context(), "00000000-0000-4000-8000-0000000000c1", false)
	if err == nil {
		t.Fatal("expected an error when the parent project has no v1 mapping")
	}
	if !strings.Contains(err.Error(), "00000000-0000-4000-8000-0000000000a1") {
		t.Errorf("error = %v, want it to mention the project UID", err)
	}
}

func TestSyncSingleCommittee_NoProjectUIDErrors(t *testing.T) {
	setupSyncTest(t, 201, `{"ID":"a0a000000000002AAA"}`)
	withFakeCommitteeBase(t, &committeeservice.CommitteeBaseWithReadonlyAttributes{
		UID:  strPtr("00000000-0000-4000-8000-0000000000c1"),
		Name: strPtr("Orphaned Committee"),
	})

	if err := syncSingleCommittee(t.Context(), "00000000-0000-4000-8000-0000000000c1", false); err == nil {
		t.Fatal("expected an error when the committee has no project UID")
	}
}
