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
	"io"
	"net/http"
	"net/url"
	"strings"
)

// v1 user-service email routes used by the identity handlers. All calls
// go through the API gateway with this
// service's M2M token (v1HTTPClient), so v1 records the writes as
// <AUTH0_CLIENT_ID>@clients and shouldSkipSync drops their WAL echo.

// v1UserReadBodyLimit bounds the GET user response, which carries the whole
// user record, not only its emails.
const v1UserReadBodyLimit = 1 << 20

// v1UserServiceBodyLimit bounds the other user-service responses.
const v1UserServiceBodyLimit = 64 << 10

// errV1UserServiceNotFound is a 404 from the v1 user-service. Callers decide
// whether it means "no such user" or "the row went away".
var errV1UserServiceNotFound = errors.New("user-service: not found")

// v1UserEmail is one alternate_email__c row as GET /v1/users/{sfid} returns it.
type v1UserEmail struct {
	ID           string `json:"ID"`
	EmailAddress string `json:"EmailAddress"`
	IsPrimary    bool   `json:"IsPrimary"`
	IsVerified   bool   `json:"IsVerified"`
	Active       bool   `json:"Active"`
}

// v1EmailPatch is one email in a PATCH /emails body, or the body of
// PATCH /emails/{emailID}. Nil flags are left unchanged.
type v1EmailPatch struct {
	EmailAddress string `json:"EmailAddress"`
	IsPrimary    *bool  `json:"IsPrimary,omitempty"`
	IsVerified   *bool  `json:"IsVerified,omitempty"`
	Active       *bool  `json:"Active,omitempty"`
}

func boolPtr(b bool) *bool { return &b }

// classifyV1UserServiceStatus maps a non-success user-service status to an
// error: 404 → errV1UserServiceNotFound; 401, 408, 429 and 5xx →
// errIdentityUnavailable (retried without a limit); 400 → a plain error
// (retried up to identityRetryLaterMaxDeliveries); any other status (403,
// 409, 422, ...) → errIdentityPermanent, since a redelivery would get the same
// answer. 400 is retried because user-service's ErrorHandler returns it for
// failed database reads and writes (ErrFetchUser, ErrUpdateEmail, ErrGeneric)
// as well as for invalid requests, and for a primary-count validation that a
// pending primary change repairs. It stays bounded because it can also be a
// lasting rejection that would otherwise block the ordered consumer. The
// response body is not included: it can carry email addresses.
func classifyV1UserServiceStatus(op string, status int) error {
	switch {
	case status == http.StatusNotFound:
		return fmt.Errorf("%s: %w", op, errV1UserServiceNotFound)
	case status == http.StatusBadRequest:
		return fmt.Errorf("%s: user-service returned status %d", op, status)
	case status == http.StatusUnauthorized, status == http.StatusRequestTimeout,
		status == http.StatusTooManyRequests, status >= 500:
		return fmt.Errorf("%w: %s: user-service returned status %d", errIdentityUnavailable, op, status)
	default:
		return fmt.Errorf("%w: %s: user-service returned status %d", errIdentityPermanent, op, status)
	}
}

// v1UserServiceURL builds a user-service URL under the API gateway from
// path segments, escaping each one.
func v1UserServiceURL(segments ...string) string {
	escaped := make([]string, len(segments))
	for i, s := range segments {
		escaped[i] = url.PathEscape(s)
	}
	return cfg.LFXAPIGateway.String() + "user-service/" + strings.Join(escaped, "/")
}

// doV1UserServiceRequest sends one request and returns the status and a
// bounded body. A transport failure is returned as errIdentityUnavailable.
func doV1UserServiceRequest(ctx context.Context, method, apiURL string, body any, limit int64, header map[string]string) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return 0, nil, fmt.Errorf("marshal user-service payload: %w", err)
		}
		reader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, apiURL, reader)
	if err != nil {
		return 0, nil, fmt.Errorf("create user-service request: %w", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := v1HTTPClient.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("%w: send user-service request: %w", errIdentityUnavailable, err)
	}
	defer resp.Body.Close() //nolint:errcheck
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, limit))
	if err != nil {
		return resp.StatusCode, nil, fmt.Errorf("%w: read user-service response: %w", errIdentityUnavailable, err)
	}
	return resp.StatusCode, respBody, nil
}

// fetchV1UserEmails returns every alternate email row of a v1 user, including
// inactive ones. It bypasses the user-service Redis cache (X-LFX-CACHE: false)
// so a re-check right after this service's own write is not stale.
func fetchV1UserEmails(ctx context.Context, sfid string) ([]v1UserEmail, error) {
	status, body, err := doV1UserServiceRequest(ctx, http.MethodGet, v1UserServiceURL("v1", "users", sfid), nil, v1UserReadBodyLimit,
		map[string]string{"X-LFX-CACHE": "false"})
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, classifyV1UserServiceStatus("get v1 user", status)
	}
	var user struct {
		Emails []v1UserEmail `json:"Emails"`
	}
	if err := json.Unmarshal(body, &user); err != nil {
		return nil, fmt.Errorf("decode v1 user: %w", err)
	}
	return user.Emails, nil
}

// sendV1UserEmailsPatch sends PATCH /v1/users/{sfid}/emails. Existing rows are
// matched by address and updated; unknown addresses are inserted. The route
// keeps stored primary flags and inserts new rows as non-primary. To change
// the primary, convergeV1Primary uses sendV1UserEmailPatchBySFID to promote
// the new row, then demote the old primaries in separate calls.
func sendV1UserEmailsPatch(ctx context.Context, sfid string, emails []v1EmailPatch) error {
	status, _, err := doV1UserServiceRequest(ctx, http.MethodPatch, v1UserServiceURL("v1", "users", sfid, "emails"),
		map[string]any{"Emails": emails}, v1UserServiceBodyLimit, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return classifyV1UserServiceStatus("patch v1 user emails", status)
	}
	return nil
}

// sendV1UserEmailPatchBySFID sends PATCH /v1/users/{sfid}/emails/{emailSFID}
// for one row. EmailAddress must be the row's stored address: the route
// writes it back to the row.
func sendV1UserEmailPatchBySFID(ctx context.Context, sfid, emailSFID string, patch v1EmailPatch) error {
	status, _, err := doV1UserServiceRequest(ctx, http.MethodPatch, v1UserServiceURL("v1", "users", sfid, "emails", emailSFID),
		patch, v1UserServiceBodyLimit, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return classifyV1UserServiceStatus("patch v1 user email", status)
	}
	return nil
}

// Injectable for tests.
var (
	getV1UserEmails        = fetchV1UserEmails
	patchV1UserEmails      = sendV1UserEmailsPatch
	patchV1UserEmailBySFID = sendV1UserEmailPatchBySFID
)
