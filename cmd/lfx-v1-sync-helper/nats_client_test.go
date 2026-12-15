// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"errors"
	"strings"
	"testing"
)

func TestParseSlugResponse(t *testing.T) {
	tests := []struct {
		name      string
		data      []byte
		slug      string
		wantUID   string
		wantErr   error // nil means no error expected; errors.Is used for matching
		wantErrAs bool  // true: just check err != nil without errors.Is match
	}{
		{
			name:    "plain UID response succeeds",
			data:    []byte("01234567-89ab-cdef-0123-456789abcdef"),
			slug:    "kubernetes",
			wantUID: "01234567-89ab-cdef-0123-456789abcdef",
		},
		{
			name:    "plain UID with surrounding whitespace is trimmed",
			data:    []byte("  01234567-89ab-cdef-0123-456789abcdef\n"),
			slug:    "kubernetes",
			wantUID: "01234567-89ab-cdef-0123-456789abcdef",
		},
		{
			name:    "not_found error code maps to errSlugNotFound",
			data:    []byte(`{"error":"not_found","message":"project not found"}`),
			slug:    "no-such-project",
			wantErr: errSlugNotFound,
		},
		{
			name:      "internal error code returns non-not-found error",
			data:      []byte(`{"error":"internal","message":"KV store unavailable"}`),
			slug:      "kubernetes",
			wantErrAs: true,
		},
		{
			name:      "unknown error code returns non-not-found error",
			data:      []byte(`{"error":"unknown_code"}`),
			slug:      "kubernetes",
			wantErrAs: true,
		},
		{
			name:      "empty body is ambiguous — not a confirmed miss, returns non-not-found error",
			data:      []byte{},
			slug:      "empty-slug",
			wantErrAs: true,
		},
		{
			name:      "whitespace-only body is ambiguous — not a confirmed miss, returns non-not-found error",
			data:      []byte("   "),
			slug:      "whitespace-slug",
			wantErrAs: true,
		},
		{
			name:      "non-UUID body (malformed JSON without error key) returns non-not-found error",
			data:      []byte(`{"slug":"kubernetes"}`),
			slug:      "kubernetes",
			wantErrAs: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotUID, err := parseSlugResponse(tt.data, tt.slug)

			if tt.wantErr != nil {
				if err == nil {
					t.Fatalf("parseSlugResponse() error = nil, want %v", tt.wantErr)
				}
				if !errors.Is(err, tt.wantErr) {
					t.Errorf("parseSlugResponse() error = %v, want errors.Is(%v)", err, tt.wantErr)
				}
				// Confirm it is NOT mistakenly also a not-found when we want a different sentinel.
				if tt.wantErr != errSlugNotFound && errors.Is(err, errSlugNotFound) {
					t.Errorf("parseSlugResponse() returned errSlugNotFound, but wanted non-not-found error")
				}
				return
			}

			if tt.wantErrAs {
				if err == nil {
					t.Fatal("parseSlugResponse() error = nil, want non-nil error")
				}
				if errors.Is(err, errSlugNotFound) {
					t.Errorf("parseSlugResponse() returned errSlugNotFound, but wanted a non-not-found error")
				}
				return
			}

			if err != nil {
				t.Fatalf("parseSlugResponse() unexpected error: %v", err)
			}
			if gotUID != tt.wantUID {
				t.Errorf("parseSlugResponse() UID = %q, want %q", gotUID, tt.wantUID)
			}
		})
	}
}

func TestParseSlugResponse_SlugInError(t *testing.T) {
	// The slug must appear in the error message so log lines are actionable.
	slug := "my-unique-test-slug"
	cases := []struct {
		name string
		data []byte
	}{
		{"not_found carries slug", []byte(`{"error":"not_found"}`)},
		{"empty body carries slug", []byte{}},
		{"internal error carries slug", []byte(`{"error":"internal"}`)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseSlugResponse(tc.data, slug)
			if err == nil {
				t.Fatal("expected an error, got nil")
			}
			msg := err.Error()
			if !strings.Contains(msg, slug) {
				t.Errorf("error %q does not contain slug %q", msg, slug)
			}
		})
	}
}

func TestReadV2UserAccountParse(t *testing.T) {
	t.Run("success with mixed verified flags", func(t *testing.T) {
		account, err := parseUserAccountReadResponse([]byte(`{"success":true,"data":{"username":"jdoe","emails":[
			{"email":"JDoe@Example.test","primary":true,"verified":true},
			{"email":"j.doe@example.test","primary":false,"verified":false},
			{"email":"work@example.test","primary":false,"verified":true}],"logins":[]}}`))
		if err != nil {
			t.Fatal(err)
		}
		if account.Primary != "jdoe@example.test" {
			t.Fatalf("primary = %q", account.Primary)
		}
		if len(account.Verified) != 2 || account.Verified["jdoe@example.test"] != "JDoe@Example.test" || account.Verified["work@example.test"] == "" {
			t.Fatalf("verified = %v", account.Verified)
		}
		if _, ok := account.Verified["j.doe@example.test"]; ok {
			t.Fatal("an unverified address must not be in the verified set")
		}
	})
	t.Run("no emails", func(t *testing.T) {
		account, err := parseUserAccountReadResponse([]byte(`{"success":true,"data":{"emails":[],"logins":[]}}`))
		if err != nil || account.Primary != "" || len(account.Verified) != 0 {
			t.Fatalf("got %+v, %v", account, err)
		}
	})
	t.Run("not found", func(t *testing.T) {
		_, err := parseUserAccountReadResponse([]byte(`{"success":false,"error":"user not found"}`))
		if !errors.Is(err, errAuthServiceUserNotFound) {
			t.Fatalf("err = %v, want errAuthServiceUserNotFound", err)
		}
	})
	t.Run("invalid request is permanent", func(t *testing.T) {
		_, err := parseUserAccountReadResponse([]byte(`{"success":false,"error":"invalid request"}`))
		if !errors.Is(err, errIdentityPermanent) || !errors.Is(err, errAuthServiceInvalidRequest) {
			t.Fatalf("err = %v, want permanent invalid request", err)
		}
	})
	t.Run("unavailable is retried without a limit", func(t *testing.T) {
		_, err := parseUserAccountReadResponse([]byte(`{"success":false,"error":"user account read is unavailable"}`))
		if !errors.Is(err, errIdentityUnavailable) || errors.Is(err, errIdentityPermanent) || errors.Is(err, errAuthServiceUserNotFound) {
			t.Fatalf("err = %v, want an unavailable error", err)
		}
	})
	t.Run("unknown failure stays bounded", func(t *testing.T) {
		_, err := parseUserAccountReadResponse([]byte(`{"success":false,"error":"something else"}`))
		if err == nil || errors.Is(err, errIdentityUnavailable) || errors.Is(err, errIdentityPermanent) {
			t.Fatalf("err = %v, want a bounded transient error", err)
		}
	})
	t.Run("success without data", func(t *testing.T) {
		if _, err := parseUserAccountReadResponse([]byte(`{"success":true}`)); err == nil {
			t.Fatal("want an error for a success reply without data")
		}
	})
	for name, data := range map[string]string{
		"missing emails": `{"success":true,"data":{}}`,
		"null emails":    `{"success":true,"data":{"emails":null}}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parseUserAccountReadResponse([]byte(data))
			if err == nil || errors.Is(err, errIdentityPermanent) || errors.Is(err, errAuthServiceUserNotFound) {
				t.Fatalf("err = %v, want a transient malformed reply error", err)
			}
		})
	}
	t.Run("malformed JSON", func(t *testing.T) {
		_, err := parseUserAccountReadResponse([]byte(`{"success":`))
		if err == nil || errors.Is(err, errIdentityPermanent) {
			t.Fatalf("err = %v, want a transient decode error", err)
		}
	})
}
