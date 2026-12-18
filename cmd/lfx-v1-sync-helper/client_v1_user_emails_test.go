// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

// identityV1Request is one request the identity test user-service received.
type identityV1Request struct {
	method string
	path   string
	body   string
	header http.Header
}

// newIdentityV1Server points cfg.LFXAPIGateway and v1HTTPClient at a test
// user-service. reply returns the status and body for each request.
func newIdentityV1Server(t *testing.T, reply func(identityV1Request) (int, string)) func() []identityV1Request {
	t.Helper()
	var mu sync.Mutex
	var requests []identityV1Request
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		req := identityV1Request{method: r.Method, path: r.URL.EscapedPath(), body: string(body), header: r.Header.Clone()}
		mu.Lock()
		requests = append(requests, req)
		mu.Unlock()
		status, resp := reply(req)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, resp)
	}))
	t.Cleanup(srv.Close)
	gateway, err := url.Parse(srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	origCfg, origClient := cfg, v1HTTPClient
	cfg = &Config{LFXAPIGateway: gateway}
	v1HTTPClient = srv.Client()
	v1HTTPClient.Timeout = 5 * time.Second
	t.Cleanup(func() { cfg, v1HTTPClient = origCfg, origClient })
	return func() []identityV1Request {
		mu.Lock()
		defer mu.Unlock()
		return append([]identityV1Request(nil), requests...)
	}
}

const identityTestUserSFID = "0032M000032UlYjQAK"

func TestV1UserEmailsGet(t *testing.T) {
	requests := newIdentityV1Server(t, func(identityV1Request) (int, string) {
		return http.StatusOK, `{"ID":"0032M000032UlYjQAK","Emails":[
			{"ID":"a2g17000000jHojAAE","EmailAddress":"jdoe@example.test","IsPrimary":true,"IsVerified":true,"Active":true},
			{"ID":"a2g17000000jHokAAE","EmailAddress":"old@example.test","IsPrimary":false,"IsVerified":true,"Active":false}]}`
	})
	emails, err := fetchV1UserEmails(context.Background(), identityTestUserSFID)
	if err != nil {
		t.Fatal(err)
	}
	if len(emails) != 2 || emails[0].ID != "a2g17000000jHojAAE" || !emails[0].IsPrimary || emails[1].Active {
		t.Fatalf("emails = %+v", emails)
	}
	got := requests()
	if len(got) != 1 || got[0].method != http.MethodGet || got[0].path != "/user-service/v1/users/"+identityTestUserSFID {
		t.Fatalf("requests = %+v", got)
	}
	if got[0].header.Get("X-LFX-CACHE") != "false" {
		t.Fatal("the user read must bypass the user-service cache")
	}
}

func TestV1UserEmailsPatch(t *testing.T) {
	requests := newIdentityV1Server(t, func(identityV1Request) (int, string) { return http.StatusOK, `{"Emails":[]}` })
	err := sendV1UserEmailsPatch(context.Background(), identityTestUserSFID, []v1EmailPatch{{
		EmailAddress: "new@example.test", Active: boolPtr(true), IsVerified: boolPtr(true),
	}})
	if err != nil {
		t.Fatal(err)
	}
	got := requests()
	if len(got) != 1 || got[0].method != http.MethodPatch || got[0].path != "/user-service/v1/users/"+identityTestUserSFID+"/emails" {
		t.Fatalf("requests = %+v", got)
	}
	var body map[string][]map[string]any
	if err := json.Unmarshal([]byte(got[0].body), &body); err != nil {
		t.Fatal(err)
	}
	row := body["Emails"][0]
	if row["EmailAddress"] != "new@example.test" || row["Active"] != true || row["IsVerified"] != true {
		t.Fatalf("body = %s", got[0].body)
	}
	if _, set := row["IsPrimary"]; set {
		t.Fatal("IsPrimary must be omitted when nil")
	}
}

func TestV1UserEmailsPatchBySFID(t *testing.T) {
	requests := newIdentityV1Server(t, func(identityV1Request) (int, string) { return http.StatusOK, `{}` })
	err := sendV1UserEmailPatchBySFID(context.Background(), identityTestUserSFID, "a2g17000000jHojAAE", v1EmailPatch{
		EmailAddress: "jdoe@example.test", IsPrimary: boolPtr(false),
	})
	if err != nil {
		t.Fatal(err)
	}
	got := requests()
	if len(got) != 1 || got[0].method != http.MethodPatch || got[0].path != "/user-service/v1/users/"+identityTestUserSFID+"/emails/a2g17000000jHojAAE" {
		t.Fatalf("requests = %+v", got)
	}
	if got[0].body != `{"EmailAddress":"jdoe@example.test","IsPrimary":false}` {
		t.Fatalf("body = %s", got[0].body)
	}
}

func TestV1UserEmailsStatusMapping(t *testing.T) {
	calls := map[string]func() error{
		"get":   func() error { _, err := fetchV1UserEmails(context.Background(), identityTestUserSFID); return err },
		"patch": func() error { return sendV1UserEmailsPatch(context.Background(), identityTestUserSFID, nil) },
		"patch by sfid": func() error {
			return sendV1UserEmailPatchBySFID(context.Background(), identityTestUserSFID, "a2g17000000jHojAAE", v1EmailPatch{EmailAddress: "x@example.test"})
		},
	}
	tests := []struct {
		status        int
		wantPermanent bool
		wantNotFound  bool
	}{
		// 403, 409 and 422 reject the request: a redelivery gets the same answer.
		{http.StatusForbidden, true, false},
		{http.StatusConflict, true, false},
		{http.StatusUnprocessableEntity, true, false},
		{http.StatusNotFound, false, true},
		// Everything else is retried, bounded by identityRetryMaxDeliveries.
		// 400 included: user-service also returns it for its own database errors.
		{http.StatusBadRequest, false, false},
		{http.StatusServiceUnavailable, false, false},
		{http.StatusInternalServerError, false, false},
		{http.StatusTooManyRequests, false, false},
		{http.StatusUnauthorized, false, false},
		{http.StatusRequestTimeout, false, false},
	}
	for name, call := range calls {
		for _, tt := range tests {
			t.Run(name+"/"+http.StatusText(tt.status), func(t *testing.T) {
				newIdentityV1Server(t, func(identityV1Request) (int, string) { return tt.status, `{"Message":"jdoe@example.test"}` })
				err := call()
				if err == nil {
					t.Fatal("want an error")
				}
				if errors.Is(err, errIdentityPermanent) != tt.wantPermanent {
					t.Fatalf("permanent = %v, want %v (%v)", errors.Is(err, errIdentityPermanent), tt.wantPermanent, err)
				}
				if errors.Is(err, errV1UserServiceNotFound) != tt.wantNotFound {
					t.Fatalf("not found = %v, want %v (%v)", errors.Is(err, errV1UserServiceNotFound), tt.wantNotFound, err)
				}
				if strings.Contains(err.Error(), "@") {
					t.Fatal("errors must not carry the response body")
				}
			})
		}
	}
}

func TestV1UserEmailsTransportFailureIsRetryable(t *testing.T) {
	newIdentityV1Server(t, func(identityV1Request) (int, string) { return http.StatusOK, "{}" })
	gateway, err := url.Parse("http://127.0.0.1:1/")
	if err != nil {
		t.Fatal(err)
	}
	cfg.LFXAPIGateway = gateway
	_, err = fetchV1UserEmails(context.Background(), identityTestUserSFID)
	// A plain error: the handler NAKs it, bounded by identityRetryMaxDeliveries.
	if err == nil || errors.Is(err, errIdentityPermanent) || errors.Is(err, errV1UserServiceNotFound) {
		t.Fatalf("err = %v, want a plain retryable error", err)
	}
}

func TestV1UserEmailsEscapesPathSegments(t *testing.T) {
	requests := newIdentityV1Server(t, func(identityV1Request) (int, string) { return http.StatusOK, `{"Emails":[]}` })
	if _, err := fetchV1UserEmails(context.Background(), "a/b"); err != nil {
		t.Fatal(err)
	}
	if got := requests()[0].path; got != "/user-service/v1/users/a%2Fb" {
		t.Fatalf("path = %s", got)
	}
}
