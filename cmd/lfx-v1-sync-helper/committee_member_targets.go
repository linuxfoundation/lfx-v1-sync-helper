// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

// maxCommitteeMemberTargetsFileSize bounds a committee member targets file
// read into memory.
const maxCommitteeMemberTargetsFileSize = 4 << 20

// committeeMemberTarget is one committee member, identified by its v2 UIDs.
type committeeMemberTarget struct {
	CommitteeUID string `json:"committee_uid"`
	MemberUID    string `json:"member_uid"`
}

// committeeMemberTargets is a parsed, de-duplicated list of targets in input
// order.
type committeeMemberTargets struct {
	Targets    []committeeMemberTarget
	Duplicates int
}

// add appends target unless it is already present. An empty or
// non-canonical UID is an error.
func (t *committeeMemberTargets) add(seen map[committeeMemberTarget]bool, target committeeMemberTarget, where string) error {
	if target.CommitteeUID == "" || target.MemberUID == "" {
		return fmt.Errorf("%s: committee_uid and member_uid must both be set", where)
	}
	if !isLowerUUID(target.CommitteeUID) || !isLowerUUID(target.MemberUID) {
		return fmt.Errorf("%s: committee_uid and member_uid must be canonical lowercase UUIDs", where)
	}
	if seen[target] {
		t.Duplicates++
		return nil
	}
	seen[target] = true
	t.Targets = append(t.Targets, target)
	return nil
}

// parseCommitteeMemberTargets reads a flag value of comma-separated
// committee_uid:member_uid pairs and, when file is non-nil, a file with one
// pair or one JSON object carrying committee_uid and member_uid per line
// (blank lines and # comments are ignored). flagName and fileFlagName name the
// flags in error messages. Any malformed entry or non-canonical UID rejects
// the whole input. An empty result is not an error here; callers decide
// whether other scopes make it valid.
func parseCommitteeMemberTargets(flagName, flagValue, fileFlagName string, file io.Reader) (committeeMemberTargets, error) {
	var out committeeMemberTargets
	seen := map[committeeMemberTarget]bool{}

	for i, pair := range strings.Split(flagValue, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		where := fmt.Sprintf("--%s entry %d", flagName, i+1)
		target, err := parseCommitteeMemberPair(pair)
		if err != nil {
			return committeeMemberTargets{}, fmt.Errorf("%s: %w", where, err)
		}
		if err := out.add(seen, target, where); err != nil {
			return committeeMemberTargets{}, err
		}
	}

	if file == nil {
		return out, nil
	}
	data, err := io.ReadAll(io.LimitReader(file, maxCommitteeMemberTargetsFileSize+1))
	if err != nil {
		return committeeMemberTargets{}, fmt.Errorf("reading --%s: %w", fileFlagName, err)
	}
	if len(data) > maxCommitteeMemberTargetsFileSize {
		return committeeMemberTargets{}, fmt.Errorf("--%s exceeds %d bytes", fileFlagName, maxCommitteeMemberTargetsFileSize)
	}
	// A file saved by a Windows editor can start with a UTF-8 BOM.
	data = bytes.TrimPrefix(data, []byte("\xef\xbb\xbf"))
	scanner := bufio.NewScanner(bytes.NewReader(data))
	scanner.Buffer(make([]byte, 0, 64*1024), maxCommitteeMemberTargetsFileSize)
	for line := 1; scanner.Scan(); line++ {
		text := strings.TrimSpace(scanner.Text())
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		where := fmt.Sprintf("--%s line %d", fileFlagName, line)
		var target committeeMemberTarget
		if strings.HasPrefix(text, "{") {
			target, err = parseCommitteeMemberJSONLine(text)
		} else {
			target, err = parseCommitteeMemberPair(text)
		}
		if err != nil {
			return committeeMemberTargets{}, fmt.Errorf("%s: %w", where, err)
		}
		if err := out.add(seen, target, where); err != nil {
			return committeeMemberTargets{}, err
		}
	}
	if err := scanner.Err(); err != nil {
		return committeeMemberTargets{}, fmt.Errorf("reading --%s: %w", fileFlagName, err)
	}
	return out, nil
}

// readCommitteeMemberTargets parses the flag value and, when path is set, the
// file at path.
func readCommitteeMemberTargets(flagName, flagValue, fileFlagName, path string) (committeeMemberTargets, error) {
	if path == "" {
		return parseCommitteeMemberTargets(flagName, flagValue, fileFlagName, nil)
	}
	f, err := os.Open(path) //nolint:gosec // operator-supplied input file for a one-shot job
	if err != nil {
		return committeeMemberTargets{}, fmt.Errorf("opening --%s: %w", fileFlagName, err)
	}
	defer f.Close() //nolint:errcheck
	return parseCommitteeMemberTargets(flagName, flagValue, fileFlagName, f)
}

// isLowerUUID reports a canonical UUID in lowercase, the form v2 UIDs and
// their mapping keys use.
func isLowerUUID(s string) bool { return isUUID(s) && s == strings.ToLower(s) }

// parseCommitteeMemberPair parses "committee_uid:member_uid".
func parseCommitteeMemberPair(pair string) (committeeMemberTarget, error) {
	committeeUID, memberUID, ok := strings.Cut(pair, ":")
	if !ok || strings.Contains(memberUID, ":") {
		return committeeMemberTarget{}, errors.New("want committee_uid:member_uid")
	}
	return committeeMemberTarget{CommitteeUID: strings.TrimSpace(committeeUID), MemberUID: strings.TrimSpace(memberUID)}, nil
}

// parseCommitteeMemberJSONLine parses a JSONL line. Other keys (such as a
// category, a v1 value, a name or an email a research file carries) are
// ignored and never logged; the operator filters the file before the run.
func parseCommitteeMemberJSONLine(text string) (committeeMemberTarget, error) {
	var raw map[string]any
	if err := json.Unmarshal([]byte(text), &raw); err != nil {
		return committeeMemberTarget{}, errors.New("invalid JSON object")
	}
	committeeUID, ok1 := raw["committee_uid"].(string)
	memberUID, ok2 := raw["member_uid"].(string)
	if !ok1 || !ok2 {
		return committeeMemberTarget{}, errors.New("JSON line needs string committee_uid and member_uid")
	}
	return committeeMemberTarget{CommitteeUID: committeeUID, MemberUID: memberUID}, nil
}
