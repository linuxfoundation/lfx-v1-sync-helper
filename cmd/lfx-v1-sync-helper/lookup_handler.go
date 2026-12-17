// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"errors"
	"strings"

	nats "github.com/nats-io/nats.go"
)

// Keep the existing error envelope so older clients reject the response instead
// of interpreting it as an ID. Updated clients recognize this exact error code.
const lookupTombstonedResponse = "error: mapping_tombstoned"

// lookupInvalidKeyResponse answers a request whose payload is not a well-formed
// mapping key. The store is never consulted for such a request.
const lookupInvalidKeyResponse = "error: invalid mapping key"

const lookupUnsupportedFamilyResponse = "error: unsupported mapping key family"

func lookupTranslationFamily(key string) bool {
	resource, rest, _ := strings.Cut(key, ".")
	field, id, found := strings.Cut(rest, ".")
	if !found || id == "" || strings.Contains(id, ".") {
		return false
	}
	switch resource {
	case "project", "committee":
		return field == "uid" || field == "sfid"
	case "committee_member":
		return field == "uid" || field == "sfid" || field == "record_sfid"
	default:
		return false
	}
}

// Fixed error replies of the meeting-invite e-mail lookup. They are codes, not
// messages: the text of a Go or database error is never put in a reply.
const (
	lookupUserNotFoundResponse  = "error: user_not_found"
	lookupAmbiguousUserResponse = "error: ambiguous_user"
	lookupFailedResponse        = "error: lookup_failed"
)

// lookupHandler handles NATS function calls for bidirectional v1-v2 mapping lookups.
// It receives a mapping key as the request payload and returns the corresponding
// value from the mapping store, an empty string if the key is not found,
// "error: mapping_tombstoned" if the mapping is tombstoned, or an error message
// prefixed with "error: " for other errors. Supports both v1->v2 and v2->v1
// lookups depending on the key format used.
//
// The store is chosen at boot via V1_MAPPINGS_STORE_MODE (see mapping_store.go);
// this handler is unaware of the backend and treats ErrKeyNotFound identically
// regardless of whether it originated in Postgres, KV, or the dual-store fallback
// path.
func lookupHandler(msg *nats.Msg) {
	ctx := context.Background()
	mappingKey := string(msg.Data)

	// Reject a malformed or over-long key before it reaches the store: an
	// attacker-sized key would otherwise become an over-long KV subject
	// (lfx-self-serve-ops#1933). Log the length only, not the payload.
	if err := validateMappingKey(mappingKey); err != nil {
		logger.With(errKey, err, "key_length", len(mappingKey), "subject", msg.Subject).WarnContext(ctx, "rejecting invalid mapping lookup key")
		if err := msg.Respond([]byte(lookupInvalidKeyResponse)); err != nil {
			logger.With(errKey, err).ErrorContext(ctx, "failed to respond to lookup request")
		}
		return
	}
	if !lookupTranslationFamily(mappingKey) {
		if err := msg.Respond([]byte(lookupUnsupportedFamilyResponse)); err != nil {
			logger.With(errKey, err).ErrorContext(ctx, "failed to respond to lookup request")
		}
		return
	}

	logger.With("mapping_key", mappingKey, "subject", msg.Subject).DebugContext(ctx, "received mapping lookup request")

	// Look up the mapping key via the online MappingStore.
	entry, err := mappingStore.Get(ctx, mappingKey)
	if err != nil {
		// Handle different types of errors.
		if errors.Is(err, ErrKeyNotFound) {
			logger.With("mapping_key", mappingKey).DebugContext(ctx, "mapping key not found")
			// Respond with empty string for key not found.
			if err := msg.Respond([]byte("")); err != nil {
				logger.With(errKey, err, "mapping_key", mappingKey).ErrorContext(ctx, "failed to respond to lookup request")
			}
		} else {
			logger.With(errKey, err, "mapping_key", mappingKey).ErrorContext(ctx, "error retrieving mapping key")
			// Respond with error message for other errors.
			errorResponse := "error: " + err.Error()
			if err := msg.Respond([]byte(errorResponse)); err != nil {
				logger.With(errKey, err, "mapping_key", mappingKey).ErrorContext(ctx, "failed to respond to lookup request")
			}
		}
		return
	}

	// Check if the value is a tombstone (deleted mapping).
	value := entry.Value
	if isTombstonedMapping(value) {
		logger.With("mapping_key", mappingKey).DebugContext(ctx, "mapping key is tombstoned")

		// A retained deletion marker is distinct from an absent mapping. It does
		// not prove that the source resource has not since been recreated.
		if err := msg.Respond([]byte(lookupTombstonedResponse)); err != nil {
			logger.With(errKey, err, "mapping_key", mappingKey).ErrorContext(ctx, "failed to respond to lookup request")
		}
		return
	}

	// Return the mapping value.
	logger.With("mapping_key", mappingKey, "value", string(value)).DebugContext(ctx, "returning mapping value")

	if err := msg.Respond(value); err != nil {
		logger.With(errKey, err, "mapping_key", mappingKey).ErrorContext(ctx, "failed to respond to lookup request")
	}
}

// userSFIDByUsernameHandler handles NATS requests for v1 user SFID lookup by username.
// It receives a username as plain text and returns the corresponding user SFID,
// an empty string if not found (including stale index), or an error message prefixed
// with "error: " for other errors.
func userSFIDByUsernameHandler(msg *nats.Msg) {
	ctx := context.Background()
	username := string(msg.Data)

	logger.With("username", username, "subject", msg.Subject).DebugContext(ctx, "received user SFID lookup by username request")

	sfid, err := ResolveV1UserSFIDByUsername(ctx, username)
	if err != nil {
		logger.With(errKey, err, "username", username).ErrorContext(ctx, "error resolving user SFID by username")
		errorResponse := "error: " + err.Error()
		if err := msg.Respond([]byte(errorResponse)); err != nil {
			logger.With(errKey, err, "username", username).ErrorContext(ctx, "failed to respond to username lookup request")
		}
		return
	}

	if sfid == "" {
		logger.With("username", username).DebugContext(ctx, "user SFID not found for username")
		if err := msg.Respond([]byte("")); err != nil {
			logger.With(errKey, err, "username", username).ErrorContext(ctx, "failed to respond to username lookup request")
		}
		return
	}

	logger.With("username", username, "sfid", sfid).DebugContext(ctx, "returning user SFID for username")
	if err := msg.Respond([]byte(sfid)); err != nil {
		logger.With(errKey, err, "username", username).ErrorContext(ctx, "failed to respond to username lookup request")
	}
}

// userSFIDByEmailHandler handles NATS requests for v1 user SFID lookup by email.
// It receives an email as plain text and returns the corresponding user SFID,
// an empty string if not found (including stale index), or an error message prefixed
// with "error: " for other errors.
func userSFIDByEmailHandler(msg *nats.Msg) {
	ctx := context.Background()
	email := string(msg.Data)

	logger.With("email", email, "subject", msg.Subject).DebugContext(ctx, "received user SFID lookup by email request")

	sfid, err := ResolveV1UserSFIDByEmail(ctx, email)
	if err != nil {
		logger.With(errKey, err, "email", email).ErrorContext(ctx, "error resolving user SFID by email")
		errorResponse := "error: " + err.Error()
		if err := msg.Respond([]byte(errorResponse)); err != nil {
			logger.With(errKey, err, "email", email).ErrorContext(ctx, "failed to respond to email lookup request")
		}
		return
	}

	if sfid == "" {
		logger.With("email", email).DebugContext(ctx, "user SFID not found for email")
		if err := msg.Respond([]byte("")); err != nil {
			logger.With(errKey, err, "email", email).ErrorContext(ctx, "failed to respond to email lookup request")
		}
		return
	}

	logger.With("email", email, "sfid", sfid).DebugContext(ctx, "returning user SFID for email")
	if err := msg.Respond([]byte(sfid)); err != nil {
		logger.With(errKey, err, "email", email).ErrorContext(ctx, "failed to respond to email lookup request")
	}
}

// resolveUniqueUserSFIDByUsernameFn resolves a username to the SFID of the one
// live v1 user that holds it. The stricter project-staff resolver is used on
// purpose, rather than the general ResolveV1UserSFIDByUsername, which picks
// one row when several match: an address must never be shown for the wrong one
// of two users, so a shared username is reported as ambiguous instead.
// Injectable for tests.
var resolveUniqueUserSFIDByUsernameFn = dbResolveUniqueStaffSFIDByUsername

// getMeetingEmailForUserFn reads a v1 user's meeting-invite e-mail address.
// Injectable for tests.
var getMeetingEmailForUserFn = dbGetMeetingEmailForUser

// userMeetingEmailByUsernameHandler handles NATS requests for the e-mail
// address a v1 user chose for meeting invitations. It receives an LF username
// as plain text and returns the address, an empty string when the user has no
// preference of type meeting, or one of three fixed error codes:
// "error: user_not_found", "error: ambiguous_user" or "error: lookup_failed".
//
// Unlike the sibling lookups, neither the username nor the reply is logged,
// and no error text reaches the caller. The whole lookup shares one
// v1DBQueryTimeout deadline over both database steps.
//
// Interim: to be removed when the preference has a v2 store
// (linuxfoundation/lfx-self-serve-ops#2128).
func userMeetingEmailByUsernameHandler(msg *nats.Msg) {
	ctx, cancel := context.WithTimeout(context.Background(), v1DBQueryTimeout)
	defer cancel()

	reply, cause := meetingEmailLookupReply(ctx, string(msg.Data))
	switch {
	case cause == nil:
	case reply == lookupAmbiguousUserResponse:
		logger.With("subject", msg.Subject).WarnContext(ctx, "more than one live user holds the username of a meeting email lookup")
	default:
		logger.With(errKey, cause, "subject", msg.Subject).ErrorContext(ctx, "error looking up user meeting email by username")
	}

	if err := msg.Respond([]byte(reply)); err != nil {
		logger.With(errKey, err, "subject", msg.Subject).ErrorContext(ctx, "failed to respond to meeting email lookup request")
	}
}

// meetingEmailLookupReply decides the reply of the meeting-invite e-mail
// lookup for a username, and returns the error behind an "error: ambiguous_user"
// or "error: lookup_failed" reply as cause (nil otherwise) so that the handler
// only logs and responds.
func meetingEmailLookupReply(ctx context.Context, username string) (reply string, cause error) {
	if strings.TrimSpace(username) == "" {
		return lookupUserNotFoundResponse, nil
	}

	sfid, err := resolveUniqueUserSFIDByUsernameFn(ctx, username)
	if err != nil {
		if errors.Is(err, errAmbiguousProjectStaffContact) {
			return lookupAmbiguousUserResponse, err
		}
		return lookupFailedResponse, err
	}
	if sfid == "" {
		return lookupUserNotFoundResponse, nil
	}

	email, err := getMeetingEmailForUserFn(ctx, sfid)
	if err != nil {
		return lookupFailedResponse, err
	}
	return email, nil
}
