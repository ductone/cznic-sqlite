// Copyright 2026 The Sqlite Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

const (
	batonGrantBenchRows        = 100000
	batonGrantBenchBatchSize   = 1000
	batonGrantBenchPageSize    = 10000
	batonGrantBenchSyncID      = "sync-baton-huge"
	batonGrantBenchDiscovered  = "2026-01-02 03:04:05.000000000"
	batonGrantBenchTable       = "v1_grants"
	batonGrantBenchPlaceholder = "(?,?,?,?,?,?,?,?,?,?,?)"
)

var (
	batonGrantBenchExpansion = batonGrantBenchPayload(96)
	batonGrantBenchSink      int64
)

type batonGrantBenchWriter struct {
	name    string
	payload []byte
}

type batonGrantBenchRow struct {
	resourceTypeID          string
	resourceID              string
	entitlementID           string
	principalResourceTypeID string
	principalResourceID     string
	externalID              string
	expansion               []byte
	needsExpansion          bool
	data                    []byte
}

var batonGrantBenchWriters = []batonGrantBenchWriter{
	{name: "writer=full", payload: batonGrantBenchPayload(768)},
	{name: "writer=slim", payload: batonGrantBenchPayload(128)},
}

// BenchmarkBatonHugeSyncPutGrants mirrors baton-sdk's PutGrants path for a
// large sync: one transaction, 1000-row UPSERT statements, identity text
// columns, expansion metadata columns, and a protobuf-like data blob.
func BenchmarkBatonHugeSyncPutGrants(b *testing.B) {
	ctx := context.Background()

	for _, writer := range batonGrantBenchWriters {
		b.Run(writer.name, func(b *testing.B) {
			grantRows := makeBatonGrantBenchRows(batonGrantBenchRows, writer.payload, true)

			b.SetBytes(int64(len(grantRows) * len(writer.payload)))
			b.ReportAllocs()
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				b.StopTimer()
				db, cleanup := openBatonGrantBenchDB(b)
				b.StartTimer()

				writeBatonGrantBenchRows(ctx, b, db, grantRows, batonGrantUpsertReplace)

				b.StopTimer()
				if got := countBatonGrantBenchRows(ctx, b, db); got != len(grantRows) {
					cleanup()
					b.Fatalf("expected %d grants, got %d", len(grantRows), got)
				}
				cleanup()
			}
		})
	}
}

// BenchmarkBatonHugeSyncPendingExpansion mirrors the grant-expansion worker's
// page-at-a-time read of only the rows that still need expansion. It avoids the
// large grant payload and stresses repeated prepared SELECTs plus text/blob row
// materialization from a large grants table.
func BenchmarkBatonHugeSyncPendingExpansion(b *testing.B) {
	ctx := context.Background()
	grantRows := makeBatonGrantBenchRows(batonGrantBenchRows, batonGrantBenchWriters[1].payload, true)
	expected := countBatonGrantBenchExpandable(grantRows)
	db, cleanup := openBatonGrantBenchDB(b)
	defer cleanup()
	writeBatonGrantBenchRows(ctx, b, db, grantRows, batonGrantUpsertReplace)

	b.SetBytes(int64(expected * len(batonGrantBenchExpansion)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		if got := scanBatonGrantBenchPendingExpansion(ctx, b, db); got != expected {
			b.Fatalf("expected %d expandable grants, got %d", expected, got)
		}
	}
}

// BenchmarkBatonHugeSyncPayloadWithExpansion mirrors c1-side uplift reads:
// page through every grant and project both the serialized grant payload and
// expansion metadata. This is intentionally heavier than PendingExpansion.
func BenchmarkBatonHugeSyncPayloadWithExpansion(b *testing.B) {
	ctx := context.Background()

	for _, writer := range batonGrantBenchWriters {
		b.Run(writer.name, func(b *testing.B) {
			grantRows := makeBatonGrantBenchRows(batonGrantBenchRows, writer.payload, true)
			db, cleanup := openBatonGrantBenchDB(b)
			defer cleanup()
			writeBatonGrantBenchRows(ctx, b, db, grantRows, batonGrantUpsertReplace)

			b.SetBytes(int64(len(grantRows) * len(writer.payload)))
			b.ReportAllocs()
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				if got := scanBatonGrantBenchPayloadWithExpansion(ctx, b, db); got != len(grantRows) {
					b.Fatalf("expected %d grants, got %d", len(grantRows), got)
				}
			}
		})
	}
}

// BenchmarkBatonHugeSyncStoreExpandedGrants mirrors StoreExpandedGrants after
// a large expansion pass. Repeated conflict updates keep the table size stable
// while exercising the same high-arity UPSERT shape used by baton-sdk.
func BenchmarkBatonHugeSyncStoreExpandedGrants(b *testing.B) {
	ctx := context.Background()

	for _, writer := range batonGrantBenchWriters {
		b.Run(writer.name, func(b *testing.B) {
			seedRows := makeBatonGrantBenchRows(batonGrantBenchRows, writer.payload, true)
			updateRows := makeBatonGrantBenchRows(batonGrantBenchRows, writer.payload, false)
			db, cleanup := openBatonGrantBenchDB(b)
			defer cleanup()
			writeBatonGrantBenchRows(ctx, b, db, seedRows, batonGrantUpsertReplace)

			b.SetBytes(int64(len(updateRows) * len(writer.payload)))
			b.ReportAllocs()
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				writeBatonGrantBenchRows(ctx, b, db, updateRows, batonGrantUpsertPreserveExpansion)
			}
		})
	}
}

func openBatonGrantBenchDB(b *testing.B) (*sql.DB, func()) {
	b.Helper()

	db, err := sql.Open(driverName, filepath.Join(b.TempDir(), "baton-grants.db"))
	if err != nil {
		b.Fatal(err)
	}
	db.SetMaxOpenConns(1)

	for _, stmt := range []string{
		"PRAGMA synchronous = NORMAL",
		"PRAGMA journal_mode = TRUNCATE",
		fmt.Sprintf(`CREATE TABLE %s (
			id integer primary key,
			resource_type_id text not null,
			resource_id text not null,
			entitlement_id text not null,
			principal_resource_type_id text not null,
			principal_resource_id text not null,
			external_id text not null,
			expansion blob,
			needs_expansion integer not null default 0,
			data blob not null,
			sync_id text not null,
			discovered_at datetime not null
		)`, batonGrantBenchTable),
		fmt.Sprintf("CREATE INDEX idx_grants_resource_type_id_resource_id_v1 ON %s (resource_type_id, resource_id)", batonGrantBenchTable),
		fmt.Sprintf("CREATE INDEX idx_grants_principal_id_v1 ON %s (principal_resource_type_id, principal_resource_id)", batonGrantBenchTable),
		fmt.Sprintf("CREATE INDEX idx_grants_entitlement_id_principal_id_v1 ON %s (entitlement_id, principal_resource_type_id, principal_resource_id)", batonGrantBenchTable),
		fmt.Sprintf("CREATE UNIQUE INDEX idx_grants_external_sync_v1 ON %s (external_id, sync_id)", batonGrantBenchTable),
		fmt.Sprintf("CREATE INDEX idx_grants_entitlement_sync_grant_v1 ON %s (entitlement_id, sync_id, id)", batonGrantBenchTable),
		fmt.Sprintf("CREATE INDEX idx_grants_sync_expansion_v1 ON %s (sync_id) WHERE expansion IS NOT NULL", batonGrantBenchTable),
		fmt.Sprintf("CREATE INDEX idx_grants_sync_needs_expansion_v1 ON %s (sync_id) WHERE needs_expansion = 1", batonGrantBenchTable),
	} {
		if _, err := db.ExecContext(context.Background(), stmt); err != nil {
			_ = db.Close()
			b.Fatalf("setup %q: %v", stmt, err)
		}
	}

	return db, func() {
		_ = db.Close()
	}
}

type batonGrantUpsertMode int

const (
	batonGrantUpsertReplace batonGrantUpsertMode = iota
	batonGrantUpsertPreserveExpansion
)

func writeBatonGrantBenchRows(ctx context.Context, b *testing.B, db *sql.DB, grantRows []batonGrantBenchRow, mode batonGrantUpsertMode) {
	b.Helper()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		b.Fatal(err)
	}

	queries := map[int]string{}
	for start := 0; start < len(grantRows); start += batonGrantBenchBatchSize {
		end := min(start+batonGrantBenchBatchSize, len(grantRows))
		batchRows := grantRows[start:end]
		query := queries[len(batchRows)]
		if query == "" {
			query = batonGrantBenchUpsertSQL(len(batchRows), mode)
			queries[len(batchRows)] = query
		}

		args := make([]any, 0, len(batchRows)*11)
		for i := range batchRows {
			args = appendBatonGrantBenchArgs(args, batchRows[i])
		}
		if _, err := tx.ExecContext(ctx, query, args...); err != nil {
			_ = tx.Rollback()
			b.Fatal(err)
		}
	}

	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}
}

func batonGrantBenchUpsertSQL(rows int, mode batonGrantUpsertMode) string {
	var sb strings.Builder
	sb.WriteString("INSERT INTO ")
	sb.WriteString(batonGrantBenchTable)
	sb.WriteString(" (resource_type_id, resource_id, entitlement_id, principal_resource_type_id, principal_resource_id, external_id, expansion, needs_expansion, data, sync_id, discovered_at) VALUES ")
	for i := 0; i < rows; i++ {
		if i != 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(batonGrantBenchPlaceholder)
	}

	switch mode {
	case batonGrantUpsertReplace:
		sb.WriteString(` ON CONFLICT(external_id, sync_id) DO UPDATE SET
			data = EXCLUDED.data,
			expansion = EXCLUDED.expansion,
			needs_expansion = CASE
				WHEN EXCLUDED.expansion IS NULL OR EXCLUDED.expansion = X'' THEN 0
				WHEN v1_grants.expansion IS NULL AND EXCLUDED.expansion IS NOT NULL THEN 1
				WHEN v1_grants.expansion IS NOT NULL AND EXCLUDED.expansion IS NOT NULL AND v1_grants.expansion != EXCLUDED.expansion THEN 1
				ELSE v1_grants.needs_expansion
			END`)
	case batonGrantUpsertPreserveExpansion:
		sb.WriteString(` ON CONFLICT(external_id, sync_id) DO UPDATE SET
			data = EXCLUDED.data,
			expansion = v1_grants.expansion,
			needs_expansion = v1_grants.needs_expansion`)
	}
	return sb.String()
}

func appendBatonGrantBenchArgs(args []any, row batonGrantBenchRow) []any {
	args = append(args,
		row.resourceTypeID,
		row.resourceID,
		row.entitlementID,
		row.principalResourceTypeID,
		row.principalResourceID,
		row.externalID,
	)
	if row.expansion == nil {
		args = append(args, nil)
	} else {
		args = append(args, row.expansion)
	}
	args = append(args,
		row.needsExpansion,
		row.data,
		batonGrantBenchSyncID,
		batonGrantBenchDiscovered,
	)
	return args
}

func makeBatonGrantBenchRows(rows int, payload []byte, expandable bool) []batonGrantBenchRow {
	grantRows := make([]batonGrantBenchRow, rows)
	for i := range grantRows {
		group := i % 2500
		principalType := "user"
		if i%11 == 0 {
			principalType = "group"
		}

		var expansion []byte
		var needsExpansion bool
		if expandable && i%10 != 0 {
			expansion = batonGrantBenchExpansion
			needsExpansion = true
		}

		grantRows[i] = batonGrantBenchRow{
			resourceTypeID:          "group",
			resourceID:              fmt.Sprintf("group-%06d", group),
			entitlementID:           fmt.Sprintf("group:%06d:member", group),
			principalResourceTypeID: principalType,
			principalResourceID:     fmt.Sprintf("%s-%07d", principalType, i),
			externalID:              fmt.Sprintf("grant:%06d:%07d", group, i),
			expansion:               expansion,
			needsExpansion:          needsExpansion,
			data:                    payload,
		}
	}
	return grantRows
}

func countBatonGrantBenchExpandable(grantRows []batonGrantBenchRow) int {
	var n int
	for _, row := range grantRows {
		if row.needsExpansion {
			n++
		}
	}
	return n
}

func countBatonGrantBenchRows(ctx context.Context, b *testing.B, db *sql.DB) int {
	b.Helper()

	var n int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+batonGrantBenchTable).Scan(&n); err != nil {
		b.Fatal(err)
	}
	return n
}

func scanBatonGrantBenchPendingExpansion(ctx context.Context, b *testing.B, db *sql.DB) int {
	b.Helper()

	const query = `SELECT id, external_id, entitlement_id, principal_resource_type_id, principal_resource_id, expansion, needs_expansion
		FROM v1_grants
		WHERE sync_id = ? AND expansion IS NOT NULL AND needs_expansion = 1 AND id >= ?
		ORDER BY id ASC
		LIMIT ?`

	var total int
	var checksum int64
	for pageStart := int64(0); ; {
		rows, err := db.QueryContext(ctx, query, batonGrantBenchSyncID, pageStart, batonGrantBenchPageSize+1)
		if err != nil {
			b.Fatal(err)
		}

		var count int
		var lastRow int64
		for rows.Next() {
			count++
			if count > batonGrantBenchPageSize {
				break
			}

			var (
				rowID             int64
				externalID        sql.RawBytes
				entitlementID     sql.RawBytes
				principalTypeID   sql.RawBytes
				principalID       sql.RawBytes
				expansion         sql.RawBytes
				needsExpansionInt int
			)
			if err := rows.Scan(
				&rowID,
				&externalID,
				&entitlementID,
				&principalTypeID,
				&principalID,
				&expansion,
				&needsExpansionInt,
			); err != nil {
				_ = rows.Close()
				b.Fatal(err)
			}
			lastRow = rowID
			total++
			checksum += int64(len(externalID) + len(entitlementID) + len(principalTypeID) + len(principalID) + len(expansion) + needsExpansionInt)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			b.Fatal(err)
		}
		if err := rows.Close(); err != nil {
			b.Fatal(err)
		}
		if count <= batonGrantBenchPageSize {
			break
		}
		pageStart = lastRow + 1
	}

	batonGrantBenchSink += checksum
	return total
}

func scanBatonGrantBenchPayloadWithExpansion(ctx context.Context, b *testing.B, db *sql.DB) int {
	b.Helper()

	const query = `SELECT id, data, external_id, entitlement_id, resource_type_id, resource_id, principal_resource_type_id, principal_resource_id, expansion, needs_expansion
		FROM v1_grants
		WHERE sync_id = ? AND id >= ?
		ORDER BY id ASC
		LIMIT ?`

	var total int
	var checksum int64
	for pageStart := int64(0); ; {
		rows, err := db.QueryContext(ctx, query, batonGrantBenchSyncID, pageStart, batonGrantBenchPageSize+1)
		if err != nil {
			b.Fatal(err)
		}

		var count int
		var lastRow int64
		for rows.Next() {
			count++
			if count > batonGrantBenchPageSize {
				break
			}

			var (
				rowID                 int64
				grantData             sql.RawBytes
				externalID            sql.RawBytes
				entitlementID         sql.RawBytes
				resourceTypeID        sql.RawBytes
				resourceID            sql.RawBytes
				principalResourceType sql.RawBytes
				principalResourceID   sql.RawBytes
				expansion             sql.RawBytes
				needsExpansionInt     int
			)
			if err := rows.Scan(
				&rowID,
				&grantData,
				&externalID,
				&entitlementID,
				&resourceTypeID,
				&resourceID,
				&principalResourceType,
				&principalResourceID,
				&expansion,
				&needsExpansionInt,
			); err != nil {
				_ = rows.Close()
				b.Fatal(err)
			}
			lastRow = rowID
			total++
			checksum += int64(
				len(grantData) +
					len(externalID) +
					len(entitlementID) +
					len(resourceTypeID) +
					len(resourceID) +
					len(principalResourceType) +
					len(principalResourceID) +
					len(expansion) +
					needsExpansionInt,
			)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			b.Fatal(err)
		}
		if err := rows.Close(); err != nil {
			b.Fatal(err)
		}
		if count <= batonGrantBenchPageSize {
			break
		}
		pageStart = lastRow + 1
	}

	batonGrantBenchSink += checksum
	return total
}

func batonGrantBenchPayload(n int) []byte {
	p := make([]byte, n)
	for i := range p {
		p[i] = byte('a' + i%26)
	}
	return p
}
