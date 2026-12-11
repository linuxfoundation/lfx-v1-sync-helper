// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"
)

const identityTestPrefID = "b65504ad-52a2-402c-af77-8f95ad62dc60"

func TestV1EmailPreferenceList(t *testing.T) {
	requests := newIdentityV1Server(t, func(identityV1Request) (int, string) {
		return http.StatusOK, `{"Data":[
			{"ID":"b65504ad-52a2-402c-af77-8f95ad62dc60","EmailID":"a2g1","Type":"Meeting","IsDefault":false,"CreatedDate":"2026-12-02T10:00:00Z"},
			{"ID":"c65504ad-52a2-402c-af77-8f95ad62dc60","EmailID":"a2g2","ProjectID":"a0941000002wByaAAE","Type":"Project","IsDefault":null}],
			"Metadata":{"Offset":0,"PageSize":100,"TotalSize":2}}`
	})
	prefs, err := fetchV1EmailPreferences(context.Background(), identityTestUserSFID)
	if err != nil {
		t.Fatal(err)
	}
	if len(prefs) != 2 || prefs[0].Type != "Meeting" || prefs[0].EmailID != "a2g1" || prefs[1].IsDefault != nil {
		t.Fatalf("prefs = %+v", prefs)
	}
	got := requests()
	if len(got) != 1 || got[0].method != http.MethodGet || got[0].path != "/user-service/v1/users/"+identityTestUserSFID+"/preferences/emails" {
		t.Fatalf("requests = %+v", got)
	}
}

func TestV1EmailPreferenceListPages(t *testing.T) {
	calls := 0
	newIdentityV1Server(t, func(identityV1Request) (int, string) {
		calls++
		if calls == 1 {
			return http.StatusOK, `{"Data":[{"ID":"p1","Type":"Meeting"}],"Metadata":{"TotalSize":2}}`
		}
		return http.StatusOK, `{"Data":[{"ID":"p2","Type":"Project"}],"Metadata":{"TotalSize":2}}`
	})
	prefs, err := fetchV1EmailPreferences(context.Background(), identityTestUserSFID)
	if err != nil || len(prefs) != 2 || calls != 2 {
		t.Fatalf("prefs = %+v calls = %d err = %v", prefs, calls, err)
	}
}

func TestV1EmailPreferenceCreate(t *testing.T) {
	requests := newIdentityV1Server(t, func(identityV1Request) (int, string) { return http.StatusCreated, `{}` })
	if err := sendV1EmailPreferenceCreate(context.Background(), identityTestUserSFID, v1EmailPreferenceCreate{EmailID: "a2g1", Type: "Meeting"}); err != nil {
		t.Fatal(err)
	}
	got := requests()[0]
	if got.method != http.MethodPost || got.path != "/user-service/v1/users/"+identityTestUserSFID+"/preferences/emails" ||
		got.body != `{"EmailID":"a2g1","Type":"Meeting","IsDefault":false}` {
		t.Fatalf("request = %+v", got)
	}
}

func TestV1EmailPreferencePatch(t *testing.T) {
	requests := newIdentityV1Server(t, func(identityV1Request) (int, string) { return http.StatusOK, `{}` })
	if err := sendV1EmailPreferencePatch(context.Background(), identityTestUserSFID, identityTestPrefID, v1EmailPreferenceUpdate{EmailID: "a2g2", IsDefault: boolPtr(false)}); err != nil {
		t.Fatal(err)
	}
	got := requests()[0]
	if got.method != http.MethodPatch || got.path != "/user-service/v1/users/"+identityTestUserSFID+"/preferences/emails/"+identityTestPrefID ||
		got.body != `{"EmailID":"a2g2","IsDefault":false}` {
		t.Fatalf("request = %+v", got)
	}
}

func TestV1EmailPreferenceDelete(t *testing.T) {
	requests := newIdentityV1Server(t, func(identityV1Request) (int, string) { return http.StatusNoContent, "" })
	if err := sendV1EmailPreferenceDelete(context.Background(), identityTestUserSFID, identityTestPrefID); err != nil {
		t.Fatal(err)
	}
	got := requests()[0]
	if got.method != http.MethodDelete || got.path != "/user-service/v1/users/"+identityTestUserSFID+"/preferences/emails/"+identityTestPrefID || got.body != "" {
		t.Fatalf("request = %+v", got)
	}
}

func TestV1EmailPreferenceStatusMapping(t *testing.T) {
	calls := map[string]func() error{
		"list": func() error {
			_, err := fetchV1EmailPreferences(context.Background(), identityTestUserSFID)
			return err
		},
		"create": func() error {
			return sendV1EmailPreferenceCreate(context.Background(), identityTestUserSFID, v1EmailPreferenceCreate{EmailID: "a2g1", Type: "Meeting"})
		},
		"patch": func() error {
			return sendV1EmailPreferencePatch(context.Background(), identityTestUserSFID, identityTestPrefID, v1EmailPreferenceUpdate{EmailID: "a2g1"})
		},
		"delete": func() error {
			return sendV1EmailPreferenceDelete(context.Background(), identityTestUserSFID, identityTestPrefID)
		},
	}
	for name, call := range calls {
		for status, want := range map[int]string{
			http.StatusForbidden:          "permanent",
			http.StatusBadRequest:         "transient",
			http.StatusConflict:           "permanent",
			http.StatusNotFound:           "not found",
			http.StatusServiceUnavailable: "transient",
		} {
			t.Run(fmt.Sprintf("%s/%d", name, status), func(t *testing.T) {
				newIdentityV1Server(t, func(identityV1Request) (int, string) { return status, `{}` })
				err := call()
				switch want {
				case "permanent":
					if !errors.Is(err, errIdentityPermanent) {
						t.Fatalf("err = %v, want permanent", err)
					}
				case "not found":
					if !errors.Is(err, errV1UserServiceNotFound) {
						t.Fatalf("err = %v, want not found", err)
					}
				default:
					if err == nil || errors.Is(err, errIdentityPermanent) || errors.Is(err, errV1UserServiceNotFound) {
						t.Fatalf("err = %v, want transient", err)
					}
				}
			})
		}
	}
}
