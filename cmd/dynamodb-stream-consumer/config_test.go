// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

package main

import "testing"

func TestValidateDLQSubject(t *testing.T) {
	for subject, wantOK := range map[string]bool{
		"dlq.v1_sync_helper.dynamodb_publish": true,
		"dlq.v1_sync_helper.custom.sub":       true,
		"dlq.v1_sync_helper.":                 false,
		"dlq.v1_sync_helper":                  false,
		"dlq.other_service.dynamodb_publish":  false,
		"dynamodb_streams.dlq":                false,
		"dlq.v1_sync_helper.*":                false,
		"dlq.v1_sync_helper.>":                false,
		"dlq.v1_sync_helper.a..b":             false,
		"dlq.v1_sync_helper.has space":        false,
	} {
		if err := validateDLQSubject(subject); (err == nil) != wantOK {
			t.Errorf("validateDLQSubject(%q) = %v, want ok=%v", subject, err, wantOK)
		}
	}
}
