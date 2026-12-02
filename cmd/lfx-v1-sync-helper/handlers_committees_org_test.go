// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
)

// TestMapV1CommitteeMemberOrganizationLookup checks both member mapping paths
// against the current live account lookup. An unresolved row or DB failure
// leaves the organization empty and logs a warning. Not safe for t.Parallel:
// it swaps package globals, restored on Cleanup.
func TestMapV1CommitteeMemberOrganizationLookup(t *testing.T) {
	const accountSFID = "001000000000001AAA"

	tests := []struct {
		name     string
		row      *accountRow
		err      error
		wantOrg  bool
		wantWarn bool
	}{
		{
			name:     "empty name leaves organization empty and warns",
			row:      testAccountRow(accountSFID, "", "example.org", accountLive),
			wantWarn: true,
		},
		{
			name:    "live organization is mapped",
			row:     testAccountRow(accountSFID, "Example Org", "example.org", accountLive),
			wantOrg: true,
		},
		{name: "database failure leaves organization empty and warns", err: errors.New("lookup unavailable"), wantWarn: true},
	}

	for _, tc := range tests {
		for _, op := range []string{"create", "update"} {
			t.Run(tc.name+"/"+op, func(t *testing.T) {
				store := newFakeMappingStore()
				var logs bytes.Buffer
				origStore, origLogger, origLookup := mappingStore, logger, lookupB2CAccountBySFIDFn
				mappingStore = store
				logger = slog.New(slog.NewTextHandler(&logs, nil))
				lookupB2CAccountBySFIDFn = func(_ context.Context, gotSFID string) (*accountRow, error) {
					if gotSFID != accountSFID {
						t.Errorf("lookup SFID = %q, want %q", gotSFID, accountSFID)
					}
					return tc.row, tc.err
				}
				t.Cleanup(func() { mappingStore, logger, lookupB2CAccountBySFIDFn = origStore, origLogger, origLookup })

				v1Data := map[string]any{"account__c": accountSFID}
				var hasOrg bool
				switch op {
				case "create":
					payload, err := mapV1DataToCommitteeMemberCreatePayload(t.Context(), "cmt-uid", v1Data)
					if err != nil {
						t.Fatalf("map create payload: %v", err)
					}
					hasOrg = payload.Organization != nil
				case "update":
					payload, err := mapV1DataToCommitteeMemberUpdatePayload(t.Context(), "cmt-uid", "00000000-0000-4000-8000-0000000000e1", v1Data)
					if err != nil {
						t.Fatalf("map update payload: %v", err)
					}
					hasOrg = payload.Organization != nil
				}

				if hasOrg != tc.wantOrg {
					t.Errorf("Organization set = %v, want %v", hasOrg, tc.wantOrg)
				}
				gotWarn := strings.Contains(logs.String(), "failed to lookup organization")
				if gotWarn != tc.wantWarn {
					t.Errorf("lookup-failure warning logged = %v, want %v; logs: %s", gotWarn, tc.wantWarn, logs.String())
				}
			})
		}
	}
}
