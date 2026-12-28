// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	committeeservice "github.com/linuxfoundation/lfx-v2-committee-service/gen/committee_service"
	committeeclient "github.com/linuxfoundation/lfx-v2-committee-service/gen/http/committee_service/client"
	goahttp "goa.design/goa/v3/http"
)

// v1 has no "Formation Group" type and receives "Other" for it, so "Other"
// coming back from v1 must not overwrite the v2 category.
func TestCommitteeUpdateKeepsFormationGroup(t *testing.T) {
	const uid = "00000000-0000-4000-8000-0000000000c1"
	tests := []struct {
		name    string
		current string
		v1Type  string
		want    string
	}{
		{"v1 Other keeps Formation Group", "Formation Group", "Other", "Formation Group"},
		{"another v1 type replaces Formation Group", "Formation Group", "Board", "Board"},
		{"v1 Other still replaces other categories", "Working Group", "Other", "Other"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			seedSettingsMappings(t, setupSyncTest(t, 200, `{}`))
			setupSettingsClient(t, nil)
			origBase := fetchCommitteeBase
			t.Cleanup(func() { fetchCommitteeBase = origBase })
			fetchCommitteeBase = func(context.Context, string) (*committeeservice.CommitteeBaseWithReadonlyAttributes, string, error) {
				return &committeeservice.CommitteeBaseWithReadonlyAttributes{
					UID: sptr(uid), ProjectUID: sptr("00000000-0000-4000-8000-0000000000a1"),
					Name: sptr("Committee"), Category: sptr(tt.current),
				}, "base-etag", nil
			}
			var got *committeeservice.UpdateCommitteeBasePayload
			committeeClient.UpdateCommitteeBaseEndpoint = func(_ context.Context, input any) (any, error) {
				got = input.(*committeeservice.UpdateCommitteeBasePayload)
				return &committeeservice.CommitteeBaseWithReadonlyAttributes{}, nil
			}

			mutated, err := updateCommittee(t.Context(), uid, map[string]any{
				"sfid": "a0a000000000002AAA", "project_name__c": "a0a000000000001AAA",
				"mailing_list__c": "Committee", "type__c": tt.v1Type, "description__c": "Edited in v1",
			}, "")

			if err != nil || !mutated || got == nil {
				t.Fatalf("updateCommittee() = %v, %v, payload %+v", mutated, err, got)
			}
			if got.Category != tt.want {
				t.Fatalf("category = %q, want %q", got.Category, tt.want)
			}
		})
	}
}

// Reads and writes go through the pinned committee-service client, which
// validates the category enum on both the response and the request.
func TestCommitteeClientReadsAndUpdatesFormationGroup(t *testing.T) {
	const uid = "00000000-0000-4000-8000-0000000000c1"
	seedSettingsMappings(t, setupSyncTest(t, 200, `{}`))
	var sent map[string]any
	setupCommitteeBaseClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("ETag", "base-etag")
		if r.Method == http.MethodPut {
			if err := json.NewDecoder(r.Body).Decode(&sent); err != nil {
				t.Errorf("decode update: %v", err)
			}
		}
		_, _ = w.Write([]byte(`{"uid":"` + uid + `","project_uid":"00000000-0000-4000-8000-0000000000a1",` +
			`"name":"Committee","category":"Formation Group"}`))
	})

	mutated, err := updateCommittee(t.Context(), uid, map[string]any{
		"sfid": "a0a000000000002AAA", "project_name__c": "a0a000000000001AAA",
		"mailing_list__c": "Committee", "type__c": "Other", "description__c": "Edited in v1",
	}, "")

	// Remove this skip when go.mod moves to a committee-service with the category.
	if err != nil && strings.Contains(err.Error(), "value of body.category must be one of") {
		t.Skip("pinned committee-service client does not accept Formation Group yet (lfx-self-serve#7795)")
	}
	if err != nil || !mutated {
		t.Fatalf("updateCommittee() = %v, %v", mutated, err)
	}
	if sent["category"] != "Formation Group" {
		t.Fatalf("sent category = %v, want Formation Group", sent["category"])
	}
}

func setupCommitteeBaseClient(t *testing.T, handler http.HandlerFunc) {
	t.Helper()
	setupSettingsClient(t, nil)
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	client := committeeclient.NewClient(u.Scheme, u.Host, srv.Client(), goahttp.RequestEncoder, goahttp.ResponseDecoder, false)
	committeeClient.GetCommitteeBaseEndpoint = client.GetCommitteeBase()
	committeeClient.UpdateCommitteeBaseEndpoint = client.UpdateCommitteeBase()
}
