// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestParseCommitteeMemberTargets(t *testing.T) {
	c, m1, m2 := mdCommitteeUID, mdMemberUID(1), mdMemberUID(2)
	pair1, pair2 := c+":"+m1, c+":"+m2
	tests := []struct {
		name       string
		flag       string
		file       *string
		want       []string
		duplicates int
		wantErr    string
	}{
		{name: "flag pairs", flag: pair1 + " , " + pair2, want: []string{pair1, pair2}},
		{name: "empty flag", flag: "", want: nil},
		{name: "file pairs and JSONL with extra keys", file: strp("\xef\xbb\xbf# comment\n\n" + pair1 + "\n" +
			`{"committee_uid":"` + c + `","member_uid":"` + m2 + `","category":"target","v1_voting_start":"2020-05-01"}` + "\n"),
			want: []string{pair1, pair2}},
		{name: "duplicates across flag and file", flag: pair1, file: strp(pair1 + "\n" + pair1 + "\n"), want: []string{pair1}, duplicates: 2},
		{name: "uppercase uid", flag: c + ":AAAAAAAA-AAAA-4AAA-8AAA-AAAAAAAAAAAA", wantErr: "canonical lowercase"},
		{name: "not a uuid", flag: c + ":not-a-uuid", wantErr: "canonical lowercase"},
		{name: "missing member", flag: c + ":", wantErr: "must both be set"},
		{name: "three parts", flag: pair1 + ":x", wantErr: "want committee_uid:member_uid"},
		{name: "bad JSON", file: strp("{nope\n"), wantErr: "--test-members-file line 1: invalid JSON"},
		{name: "JSON without member", file: strp(`{"committee_uid":"` + c + `"}`), wantErr: "needs string committee_uid and member_uid"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got committeeMemberTargets
			var err error
			if tc.file != nil {
				got, err = parseCommitteeMemberTargets("test-members", tc.flag, "test-members-file", strings.NewReader(*tc.file))
			} else {
				got, err = parseCommitteeMemberTargets("test-members", tc.flag, "test-members-file", nil)
			}
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want containing %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var pairs []string
			for _, target := range got.Targets {
				pairs = append(pairs, target.CommitteeUID+":"+target.MemberUID)
			}
			if !slices.Equal(pairs, tc.want) {
				t.Errorf("targets = %v, want %v", pairs, tc.want)
			}
			if got.Duplicates != tc.duplicates {
				t.Errorf("duplicates = %d, want %d", got.Duplicates, tc.duplicates)
			}
		})
	}
}

func TestParseCommitteeMemberTargets_ErrorsNeverEchoJSON(t *testing.T) {
	line := `{"committee_uid":"` + mdCommitteeUID + `","member_uid":"BAD","email":"placeholder@example.invalid"}`
	_, err := parseCommitteeMemberTargets("m", "", "f", strings.NewReader(line))
	if err == nil || strings.Contains(err.Error(), "@") {
		t.Fatalf("err = %v, want an error without the line's values", err)
	}
}

func TestParseCommitteeMemberTargets_FileTooLarge(t *testing.T) {
	big := strings.Repeat("#", maxCommitteeMemberTargetsFileSize+1)
	_, err := parseCommitteeMemberTargets("m", "", "f", strings.NewReader(big))
	if err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("err = %v, want size error", err)
	}
}

func TestReadCommitteeMemberTargets_File(t *testing.T) {
	path := filepath.Join(t.TempDir(), "targets.jsonl")
	if err := os.WriteFile(path, []byte(mdCommitteeUID+":"+mdMemberUID(1)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := readCommitteeMemberTargets("m", "", "f", path)
	if err != nil || len(got.Targets) != 1 {
		t.Fatalf("targets = %+v, err = %v", got, err)
	}
	if _, err := readCommitteeMemberTargets("m", "", "f", filepath.Join(t.TempDir(), "missing")); err == nil || !strings.Contains(err.Error(), "opening --f") {
		t.Fatalf("err = %v, want open error", err)
	}
}
