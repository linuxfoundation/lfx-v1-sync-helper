// Copyright The Linux Foundation and each contributor to LFX.
// SPDX-License-Identifier: MIT

// The lfx-v1-sync-helper service.
package main

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/nats-io/nats.go/jetstream"
)

// kvMappingsSubjectPrefix is the subject prefix of every key in the
// KV_v1-mappings stream.
const kvMappingsSubjectPrefix = "$KV.v1-mappings."

// scanSubjectDataFn is the KV stream scan; tests may replace it.
var scanSubjectDataFn = ScanSubjectData

// mappingPrefixLister is implemented by stores that enumerate a key family
// themselves (pgMappingStore). It is not part of the MappingStore port.
type mappingPrefixLister interface {
	ListPrefix(ctx context.Context, prefix string) (map[string][]byte, error)
}

// listMappingsWithPrefix returns every mapping whose key is prefix followed by
// one non-empty token without dots, keyed by mapping key, from the backend
// mappingStore reads: Postgres in postgres mode (the KV bucket is no longer
// written there), otherwise the KV bucket, which is authoritative in kv and
// dual modes. Tombstones are returned as the tombstone sentinel; native KV
// deletes are omitted. The single-token rule matches the KV subject filter
// prefix+"*", so both backends return the same key family.
func listMappingsWithPrefix(ctx context.Context, prefix string) (map[string][]byte, error) {
	if lister, ok := mappingStore.(mappingPrefixLister); ok {
		rows, err := lister.ListPrefix(ctx, prefix)
		if err != nil {
			return nil, err
		}
		result := make(map[string][]byte, len(rows))
		for key, value := range rows {
			if rest, ok := strings.CutPrefix(key, prefix); ok && rest != "" && !strings.Contains(rest, ".") {
				result[key] = value
			}
		}
		return result, nil
	}
	opTimeout := cfg.NATSFetchMaxWait
	if opTimeout <= 0 {
		opTimeout = defaultNATSFetchMaxWait
	}
	data, err := scanSubjectDataFn(ctx, jsContext, kvMappingsStreamName, kvMappingsSubjectPrefix+prefix+"*", opTimeout)
	if err != nil {
		return nil, err
	}
	result := make(map[string][]byte, len(data))
	for subject, value := range data {
		result[strings.TrimPrefix(subject, kvMappingsSubjectPrefix)] = value
	}
	return result, nil
}

// Injectable for tests.
var (
	oneShotOpenPGPool   = initPGPool
	oneShotCheckPGTable = checkV1MappingsTableExists
	oneShotOpenPGStore  = openPGMappingStore
)

// openOneShotMappingStore returns the v1-mappings store a one-shot job reads
// and writes, matching the long-running service's V1_MAPPINGS_STORE_MODE: the
// KV bucket in kv mode, the Postgres table in postgres mode, and the
// KV-authoritative dual store (with its Postgres mirror worker) in dual mode.
// Unlike initMappingStore it never applies schema: a one-shot pointed at a
// database without the v1_mappings table fails rather than creating an empty
// one and treating every record as unmapped. The returned close function
// drains the dual mirror queue and releases the pool; call it before exiting.
func openOneShotMappingStore(ctx context.Context, cfg *Config, kv jetstream.KeyValue) (MappingStore, func(), error) {
	if kv == nil && cfg.V1MappingsStoreMode != V1MappingsStoreModePostgres {
		return nil, nil, errors.New("v1-mappings KV bucket is not open")
	}
	var kvStore *kvMappingStore
	if kv != nil {
		kvStore = newKVMappingStore(kv)
	}
	switch cfg.V1MappingsStoreMode {
	case V1MappingsStoreModeKV:
		return kvStore, func() {}, nil
	case V1MappingsStoreModePostgres, V1MappingsStoreModeDual:
		pool, err := oneShotOpenPGPool(ctx, cfg)
		if err != nil {
			return nil, nil, fmt.Errorf("open v1-mappings Postgres pool (%s): %w", cfg.V1MappingsStoreMode, err)
		}
		closePool := func() {
			if pool != nil {
				pool.Close()
			}
		}
		if err := oneShotCheckPGTable(ctx, pool); err != nil {
			closePool()
			return nil, nil, err
		}
		pgStore, err := oneShotOpenPGStore(ctx, pool, cfg.V1MappingsStoreMode)
		if err != nil {
			closePool()
			return nil, nil, err
		}
		if cfg.V1MappingsStoreMode == V1MappingsStoreModePostgres {
			return pgStore, closePool, nil
		}
		dual := newDualMappingStore(pgStore, kvStore, nil)
		return dual, func() {
			if err := dual.Close(); err != nil {
				logger.With(errKey, err).Warn("error draining v1-mappings dual store")
			}
			closePool()
		}, nil
	default:
		return nil, nil, fmt.Errorf("invalid v1-mappings store mode %q", cfg.V1MappingsStoreMode)
	}
}
