package postgres

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/tranchida/siroq/internal/store"
	"github.com/tranchida/siroq/internal/store/storetest"
)

var testSchemaSeq atomic.Int64

func newIsolatedPostgresStore(t *testing.T, dsn string) (*Store, string) {
	t.Helper()
	ctx := context.Background()
	seq := testSchemaSeq.Add(1)
	schema := fmt.Sprintf("siroq_test_%d_%d", time.Now().UnixNano(), seq)

	st, err := OpenWithSchema(ctx, dsn, schema)
	if err != nil {
		t.Fatalf("OpenWithSchema(%s) error = %v", schema, err)
	}

	t.Cleanup(func() {
		_, _ = st.pool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+pgx.Identifier{schema}.Sanitize()+" CASCADE")
		_ = st.Close()
	})
	return st, schema
}

func TestPostgresStoreContract(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("SIROQ_TEST_POSTGRES_DSN"))
	if dsn == "" {
		t.Skip("SIROQ_TEST_POSTGRES_DSN not set")
	}

	storetest.RunStoreSuite(t, func(t *testing.T) store.Store {
		t.Helper()
		st, _ := newIsolatedPostgresStore(t, dsn)
		return st
	})
}

func TestPostgresMonthlyPartitioningAndDropPurge(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("SIROQ_TEST_POSTGRES_DSN"))
	if dsn == "" {
		t.Skip("SIROQ_TEST_POSTGRES_DSN not set")
	}

	ctx := context.Background()
	st, schema := newIsolatedPostgresStore(t, dsn)

	tJan := time.Date(2026, 1, 20, 12, 0, 0, 0, time.UTC)
	tFebEarly := time.Date(2026, 2, 5, 12, 0, 0, 0, time.UTC)
	tFebLate := time.Date(2026, 2, 20, 12, 0, 0, 0, time.UTC)
	tMar := time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC)

	batch := []store.AuditExchange{
		{
			ID:            "pg-jan",
			CorrelationID: "c-jan",
			MediationName: "orders",
			RouteID:       "r1",
			Status:        store.AuditStatusOK,
			StartedAt:     tJan,
			CreatedAt:     tJan,
			BodyInRef:     "pg-jan.in",
			Steps:         []store.AuditStep{{StepIndex: 0, ProcessorID: "p1", Status: "OK"}},
		},
		{
			ID:            "pg-feb-early",
			CorrelationID: "c-feb-1",
			MediationName: "orders",
			RouteID:       "r1",
			Status:        store.AuditStatusOK,
			StartedAt:     tFebEarly,
			CreatedAt:     tFebEarly,
			BodyOutRef:    "pg-feb-early.out",
			Steps:         []store.AuditStep{{StepIndex: 0, ProcessorID: "p1", Status: "OK"}},
		},
		{
			ID:            "pg-feb-late",
			CorrelationID: "c-feb-2",
			MediationName: "orders",
			RouteID:       "r1",
			Status:        store.AuditStatusOK,
			StartedAt:     tFebLate,
			CreatedAt:     tFebLate,
			Steps:         []store.AuditStep{{StepIndex: 0, ProcessorID: "p1", Status: "OK"}},
		},
		{
			ID:            "pg-mar",
			CorrelationID: "c-mar",
			MediationName: "orders",
			RouteID:       "r1",
			Status:        store.AuditStatusOK,
			StartedAt:     tMar,
			CreatedAt:     tMar,
			Steps:         []store.AuditStep{{StepIndex: 0, ProcessorID: "p1", Status: "OK"}},
		},
	}

	if err := st.InsertAuditBatch(ctx, batch); err != nil {
		t.Fatalf("InsertAuditBatch() error = %v", err)
	}

	listPartitions := func() map[string]bool {
		rows, err := st.pool.Query(
			ctx,
			`SELECT child.relname
			 FROM pg_inherits i
			 JOIN pg_class child ON child.oid = i.inhrelid
			 JOIN pg_class parent ON parent.oid = i.inhparent
			 JOIN pg_namespace n ON n.oid = child.relnamespace
			 WHERE n.nspname = $1
			   AND parent.relname IN ('audit_exchanges', 'audit_steps')`,
			schema,
		)
		if err != nil {
			t.Fatalf("listing partitions: %v", err)
		}
		defer rows.Close()
		out := make(map[string]bool)
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				t.Fatalf("scanning partition name: %v", err)
			}
			out[name] = true
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("iterating partition names: %v", err)
		}
		return out
	}

	parts := listPartitions()
	for _, want := range []string{
		"audit_exchanges_2026_01", "audit_steps_2026_01",
		"audit_exchanges_2026_02", "audit_steps_2026_02",
		"audit_exchanges_2026_03", "audit_steps_2026_03",
	} {
		if !parts[want] {
			t.Fatalf("expected partition %s to exist; got %v", want, parts)
		}
	}

	// Purge before 2026-02-15: 2026_01 partitions must be dropped via DROP TABLE,
	// 2026_02 partitions remain with only pg-feb-late, and 2026_03 remains intact.
	cutoff := time.Date(2026, 2, 15, 0, 0, 0, 0, time.UTC)
	res, err := st.PurgeAuditBefore(ctx, cutoff, "")
	if err != nil {
		t.Fatalf("PurgeAuditBefore() error = %v", err)
	}
	if res.DeletedExchanges != 2 {
		t.Fatalf("DeletedExchanges = %d, want 2", res.DeletedExchanges)
	}
	if len(res.DeletedPayloadRefs) != 2 {
		t.Fatalf("DeletedPayloadRefs = %v, want 2 refs", res.DeletedPayloadRefs)
	}

	partsAfter := listPartitions()
	if partsAfter["audit_exchanges_2026_01"] || partsAfter["audit_steps_2026_01"] {
		t.Fatalf("expected 2026_01 partitions to be dropped; got %v", partsAfter)
	}
	for _, want := range []string{
		"audit_exchanges_2026_02", "audit_steps_2026_02",
		"audit_exchanges_2026_03", "audit_steps_2026_03",
	} {
		if !partsAfter[want] {
			t.Fatalf("expected partition %s to remain; got %v", want, partsAfter)
		}
	}

	page, err := st.QueryAuditExchanges(ctx, store.AuditFilter{})
	if err != nil {
		t.Fatalf("QueryAuditExchanges() error = %v", err)
	}
	if page.Total != 2 || page.Exchanges[0].ID != "pg-mar" || page.Exchanges[1].ID != "pg-feb-late" {
		t.Fatalf("unexpected remaining exchanges after purge: %+v", page)
	}

	// Inserting into 2026_01 again must succeed because partition cache was evicted on drop.
	if err := st.InsertAuditBatch(ctx, []store.AuditExchange{{
		ID:            "pg-jan-late-arrival",
		CorrelationID: "c-jan-2",
		MediationName: "orders",
		RouteID:       "r1",
		Status:        store.AuditStatusOK,
		StartedAt:     tJan,
		CreatedAt:     tJan,
	}}); err != nil {
		t.Fatalf("re-inserting into dropped month 2026_01 failed: %v", err)
	}
	if _, err := st.GetAuditExchange(ctx, "pg-jan-late-arrival"); err != nil {
		t.Fatalf("GetAuditExchange(pg-jan-late-arrival) error = %v", err)
	}
}
