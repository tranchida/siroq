package storetest

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/tranchida/siroq/internal/store"
)

// RunStoreSuite executes the full store.Store contract test suite against any Store implementation.
func RunStoreSuite(t *testing.T, newStore func(t *testing.T) store.Store) {
	t.Helper()

	t.Run("MediationsAndVersions", func(t *testing.T) {
		ctx := context.Background()
		st := newStore(t)

		med1, ver1, err := st.DeployMediationVersion(ctx, store.DeployMediationParams{
			Name:           "orders",
			Description:    "Order sync",
			TargetGroup:    "default",
			Version:        "1.0.0",
			ManifestYAML:   "kind: Mediation\nmetadata:\n  name: orders\n",
			BundleZip:      []byte("zip-v1"),
			ChecksumSHA256: "sum1",
			CreatedBy:      "admin",
		})
		if err != nil {
			t.Fatalf("DeployMediationVersion v1 error = %v", err)
		}
		if med1.ActiveVersion != "1.0.0" || med1.Status != store.StatusDeployed || ver1.Version != "1.0.0" {
			t.Fatalf("unexpected v1 result: med=%+v ver=%+v", med1, ver1)
		}

		med2, _, err := st.DeployMediationVersion(ctx, store.DeployMediationParams{
			Name:           "orders",
			Description:    "Order sync v2",
			TargetGroup:    "eu-west",
			Version:        "1.1.0",
			ManifestYAML:   "kind: Mediation\nmetadata:\n  name: orders\n",
			BundleZip:      []byte("zip-v2"),
			ChecksumSHA256: "sum2",
			CreatedBy:      "ci",
		})
		if err != nil {
			t.Fatalf("DeployMediationVersion v2 error = %v", err)
		}
		if med2.ActiveVersion != "1.1.0" || med2.TargetGroup != "eu-west" {
			t.Fatalf("unexpected v2 result: %+v", med2)
		}

		if _, _, err := st.DeployMediationVersion(ctx, store.DeployMediationParams{
			Name:           "invoices",
			Description:    "Invoice sync",
			TargetGroup:    "default",
			Version:        "1.0.0",
			ManifestYAML:   "kind: Mediation",
			BundleZip:      []byte("zip-inv"),
			ChecksumSHA256: "suminv",
		}); err != nil {
			t.Fatalf("DeployMediationVersion invoices error = %v", err)
		}

		allMeds, err := st.ListMediations(ctx)
		if err != nil {
			t.Fatalf("ListMediations() error = %v", err)
		}
		if len(allMeds) != 2 || allMeds[0].Name != "invoices" || allMeds[1].Name != "orders" {
			t.Fatalf("unexpected ListMediations order/count: %+v", allMeds)
		}

		versions, err := st.ListMediationVersions(ctx, "orders")
		if err != nil {
			t.Fatalf("ListMediationVersions() error = %v", err)
		}
		if len(versions) != 2 || versions[0].Version != "1.1.0" || versions[1].Version != "1.0.0" {
			t.Fatalf("unexpected versions: %+v", versions)
		}

		gotVer, err := st.GetMediationVersion(ctx, "orders", "1.0.0")
		if err != nil {
			t.Fatalf("GetMediationVersion() error = %v", err)
		}
		if !bytes.Equal(gotVer.BundleZip, []byte("zip-v1")) {
			t.Fatalf("BundleZip = %q, want zip-v1", string(gotVer.BundleZip))
		}

		if _, err := st.GetMediationVersion(ctx, "orders", "9.9.9"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("expected ErrNotFound for missing version, got %v", err)
		}

		med, rolledVer, err := st.SetMediationActiveVersion(ctx, "orders", "1.0.0", store.StatusDeployed)
		if err != nil {
			t.Fatalf("SetMediationActiveVersion() error = %v", err)
		}
		if med.ActiveVersion != "1.0.0" || !bytes.Equal(rolledVer.BundleZip, []byte("zip-v1")) {
			t.Fatalf("unexpected rollback: med=%+v", med)
		}

		if _, _, err := st.SetMediationActiveVersion(ctx, "orders", "missing", store.StatusDeployed); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("expected ErrNotFound on missing rollback version, got %v", err)
		}

		stopped, err := st.SetMediationStatus(ctx, "orders", store.StatusStopped)
		if err != nil {
			t.Fatalf("SetMediationStatus() error = %v", err)
		}
		if stopped.Status != store.StatusStopped {
			t.Fatalf("status = %q, want %q", stopped.Status, store.StatusStopped)
		}

		if _, err := st.SetMediationStatus(ctx, "nonexistent", store.StatusStopped); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("expected ErrNotFound for missing mediation status update, got %v", err)
		}

		if err := st.DeleteMediation(ctx, "orders"); err != nil {
			t.Fatalf("DeleteMediation() error = %v", err)
		}
		if _, err := st.GetMediation(ctx, "orders"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("expected ErrNotFound after delete, got %v", err)
		}
		if err := st.DeleteMediation(ctx, "orders"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("expected ErrNotFound on second delete, got %v", err)
		}
	})

	t.Run("ConfigEntries", func(t *testing.T) {
		ctx := context.Background()
		st := newStore(t)

		e1, err := st.UpsertConfigEntry(ctx, store.ConfigEntry{
			Scope:       "global",
			Key:         "erp.token",
			ValueEnc:    "enc:v1:abc",
			IsSecret:    true,
			Description: "ERP API token",
			UpdatedBy:   "alice",
		})
		if err != nil {
			t.Fatalf("UpsertConfigEntry global error = %v", err)
		}
		if !e1.IsSecret || e1.ValueEnc != "enc:v1:abc" || e1.UpdatedBy != "alice" {
			t.Fatalf("unexpected entry: %+v", e1)
		}

		if _, err := st.UpsertConfigEntry(ctx, store.ConfigEntry{
			Scope:    "orders",
			Key:      "endpoint.url",
			ValueEnc: "https://example.local",
			IsSecret: false,
		}); err != nil {
			t.Fatalf("UpsertConfigEntry scoped error = %v", err)
		}

		// Update existing key
		updated, err := st.UpsertConfigEntry(ctx, store.ConfigEntry{
			Scope:    "global",
			Key:      "erp.token",
			ValueEnc: "enc:v1:xyz",
			IsSecret: true,
		})
		if err != nil {
			t.Fatalf("UpsertConfigEntry update error = %v", err)
		}
		if updated.ValueEnc != "enc:v1:xyz" {
			t.Fatalf("updated ValueEnc = %q, want enc:v1:xyz", updated.ValueEnc)
		}

		got, err := st.GetConfigEntry(ctx, "global", "erp.token")
		if err != nil {
			t.Fatalf("GetConfigEntry() error = %v", err)
		}
		if !got.IsSecret || got.ValueEnc != "enc:v1:xyz" {
			t.Fatalf("GetConfigEntry() = %+v", got)
		}

		all, err := st.ListConfigEntries(ctx, "")
		if err != nil {
			t.Fatalf("ListConfigEntries(all) error = %v", err)
		}
		if len(all) != 2 {
			t.Fatalf("ListConfigEntries(all) len = %d, want 2", len(all))
		}

		scoped, err := st.ListConfigEntries(ctx, "orders")
		if err != nil {
			t.Fatalf("ListConfigEntries(orders) error = %v", err)
		}
		if len(scoped) != 1 || scoped[0].Key != "endpoint.url" {
			t.Fatalf("ListConfigEntries(orders) = %+v", scoped)
		}

		if err := st.DeleteConfigEntry(ctx, "global", "erp.token"); err != nil {
			t.Fatalf("DeleteConfigEntry() error = %v", err)
		}
		if _, err := st.GetConfigEntry(ctx, "global", "erp.token"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("expected ErrNotFound after delete, got %v", err)
		}
		if err := st.DeleteConfigEntry(ctx, "global", "erp.token"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("expected ErrNotFound on second delete, got %v", err)
		}
	})

	t.Run("AuditBatchGetAndIdempotency", func(t *testing.T) {
		ctx := context.Background()
		st := newStore(t)

		// Empty batch must be a clean no-op
		if err := st.InsertAuditBatch(ctx, nil); err != nil {
			t.Fatalf("InsertAuditBatch(nil) error = %v", err)
		}
		if err := st.InsertAuditBatch(ctx, []store.AuditExchange{}); err != nil {
			t.Fatalf("InsertAuditBatch([]) error = %v", err)
		}

		if _, err := st.GetAuditExchange(ctx, "missing-id"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("expected ErrNotFound for missing audit exchange, got %v", err)
		}

		t0 := time.Date(2026, 6, 15, 10, 20, 30, 123456000, time.UTC)
		ex := store.AuditExchange{
			ID:               "ex-001",
			CorrelationID:    "corr-001",
			MediationName:    "orders",
			MediationVersion: "1.0.0",
			RouteID:          "orders-in",
			EngineID:         "eng-1",
			SourceApp:        "erp",
			MessageType:      "OrderCreated",
			Status:           store.AuditStatusError,
			StartedAt:        t0,
			DurationMs:       42,
			FromURI:          "nats:siroq.msg.orders.in",
			ErrorType:        "ValidationError",
			ErrorMessage:     "missing field",
			HeadersIn:        map[string]string{"X-Tenant-Id": "acme", "Authorization": "[REDACTED]"},
			HeadersOut:       map[string]string{},
			BodyInInline:     []byte(`{"order":1}`),
			BodyInSize:       11,
			BodyOutInline:    []byte(`{"err":"bad"}`),
			BodyOutSize:      13,
			Steps: []store.AuditStep{
				// Deliberately out of order and with empty IDs / zero CreatedAt
				{StepIndex: 1, ProcessorID: "to-erp", EndpointURI: "http://erp", Status: "ERROR", DurationMs: 30, ErrorMessage: "boom"},
				{StepIndex: 0, ProcessorID: "validate", Status: "OK", DurationMs: 12},
			},
		}

		if err := st.InsertAuditBatch(ctx, []store.AuditExchange{ex}); err != nil {
			t.Fatalf("InsertAuditBatch() error = %v", err)
		}

		// Duplicate insert (simulating JetStream NakWithDelay retry) must be idempotent without duplicating steps.
		if err := st.InsertAuditBatch(ctx, []store.AuditExchange{ex}); err != nil {
			t.Fatalf("InsertAuditBatch() duplicate retry error = %v", err)
		}

		got, err := st.GetAuditExchange(ctx, "ex-001")
		if err != nil {
			t.Fatalf("GetAuditExchange() error = %v", err)
		}
		if got.ID != "ex-001" || got.CorrelationID != "corr-001" || got.Status != store.AuditStatusError {
			t.Fatalf("unexpected GetAuditExchange fields: %+v", got)
		}
		if !got.CreatedAt.Equal(t0) || !got.StartedAt.Equal(t0) {
			t.Fatalf("timestamps mismatch: started=%v created=%v want=%v", got.StartedAt, got.CreatedAt, t0)
		}
		if got.HeadersIn["X-Tenant-Id"] != "acme" || got.HeadersOut == nil {
			t.Fatalf("unexpected headers: in=%v out=%v", got.HeadersIn, got.HeadersOut)
		}
		if !bytes.Equal(got.BodyInInline, []byte(`{"order":1}`)) || !bytes.Equal(got.BodyOutInline, []byte(`{"err":"bad"}`)) {
			t.Fatalf("unexpected bodies: in=%q out=%q", got.BodyInInline, got.BodyOutInline)
		}
		if len(got.Steps) != 2 {
			t.Fatalf("steps len = %d, want 2", len(got.Steps))
		}
		if got.Steps[0].StepIndex != 0 || got.Steps[0].ProcessorID != "validate" || got.Steps[1].StepIndex != 1 || got.Steps[1].ProcessorID != "to-erp" {
			t.Fatalf("steps not sorted by step_index ASC: %+v", got.Steps)
		}
		if !got.Steps[0].CreatedAt.Equal(got.CreatedAt) || !got.Steps[1].CreatedAt.Equal(got.CreatedAt) {
			t.Fatalf("step CreatedAt not aligned with exchange CreatedAt: step0=%v step1=%v ex=%v", got.Steps[0].CreatedAt, got.Steps[1].CreatedAt, got.CreatedAt)
		}
	})

	t.Run("AuditQueryFiltersAndPagination", func(t *testing.T) {
		ctx := context.Background()
		st := newStore(t)

		base := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
		batch := []store.AuditExchange{
			{
				ID:            "ex-a",
				CorrelationID: "corr-1",
				MediationName: "orders",
				RouteID:       "r1",
				EngineID:      "eng-1",
				SourceApp:     "portal",
				MessageType:   "Order",
				Status:        store.AuditStatusOK,
				StartedAt:     base.Add(500 * time.Nanosecond),
				CreatedAt:     base.Add(500 * time.Nanosecond),
				FromURI:       "nats:orders.in",
				HeadersIn:     map[string]string{"X-Tenant-Id": "acme", "app.trace.id": "t-1"},
			},
			{
				ID:               "ex-b",
				CorrelationID:    "corr-2",
				ParentExchangeID: "ex-a",
				MediationName:    "orders",
				RouteID:          "r2",
				EngineID:         "eng-2",
				SourceApp:        "mobile",
				MessageType:      "Order",
				Status:           store.AuditStatusDLQ,
				StartedAt:        base.Add(2 * time.Millisecond),
				CreatedAt:        base.Add(2 * time.Millisecond),
				FromURI:          "http://0.0.0.0:8080/orders",
				ErrorMessage:     "discount 100% failed_check",
				HeadersIn:        map[string]string{"X-Tenant-Id": "beta", "X-Only-Key": ""},
			},
			{
				ID:            "ex-c",
				CorrelationID: "corr-3",
				MediationName: "billing",
				RouteID:       "r3",
				EngineID:      "eng-1",
				SourceApp:     "erp",
				MessageType:   "Invoice",
				Status:        store.AuditStatusError,
				StartedAt:     base.Add(1 * time.Second),
				CreatedAt:     base.Add(1 * time.Second),
				FromURI:       "kafka:invoices",
				ErrorMessage:  "discount 1000 failedcheck",
				HeadersIn:     map[string]string{"X-Tenant-Id": "acme"},
			},
		}
		if err := st.InsertAuditBatch(ctx, batch); err != nil {
			t.Fatalf("InsertAuditBatch() error = %v", err)
		}

		// Default ordering: started_at DESC, id DESC
		allPage, err := st.QueryAuditExchanges(ctx, store.AuditFilter{})
		if err != nil {
			t.Fatalf("QueryAuditExchanges(all) error = %v", err)
		}
		if allPage.Total != 3 || len(allPage.Exchanges) != 3 {
			t.Fatalf("total=%d len=%d, want 3/3", allPage.Total, len(allPage.Exchanges))
		}
		if allPage.Exchanges[0].ID != "ex-c" || allPage.Exchanges[1].ID != "ex-b" || allPage.Exchanges[2].ID != "ex-a" {
			t.Fatalf("unexpected ordering: %v, %v, %v", allPage.Exchanges[0].ID, allPage.Exchanges[1].ID, allPage.Exchanges[2].ID)
		}

		// Header key + value (including dotted key)
		hdrValPage, err := st.QueryAuditExchanges(ctx, store.AuditFilter{
			HeaderKey:   "X-Tenant-Id",
			HeaderValue: "acme",
		})
		if err != nil {
			t.Fatalf("QueryAuditExchanges(header kv) error = %v", err)
		}
		if hdrValPage.Total != 2 {
			t.Fatalf("header kv total = %d, want 2", hdrValPage.Total)
		}

		dottedPage, err := st.QueryAuditExchanges(ctx, store.AuditFilter{
			HeaderKey:   "app.trace.id",
			HeaderValue: "t-1",
		})
		if err != nil {
			t.Fatalf("QueryAuditExchanges(dotted header) error = %v", err)
		}
		if dottedPage.Total != 1 || dottedPage.Exchanges[0].ID != "ex-a" {
			t.Fatalf("dotted header result = %+v", dottedPage)
		}

		// Header key existence only (empty value)
		keyOnlyPage, err := st.QueryAuditExchanges(ctx, store.AuditFilter{HeaderKey: "X-Only-Key"})
		if err != nil {
			t.Fatalf("QueryAuditExchanges(header key only) error = %v", err)
		}
		if keyOnlyPage.Total != 1 || keyOnlyPage.Exchanges[0].ID != "ex-b" {
			t.Fatalf("header key only result = %+v", keyOnlyPage)
		}

		// Search with % and _ escaping (case-insensitive)
		escPage, err := st.QueryAuditExchanges(ctx, store.AuditFilter{Search: "100% FAILED_CHECK"})
		if err != nil {
			t.Fatalf("QueryAuditExchanges(search escaped) error = %v", err)
		}
		if escPage.Total != 1 || escPage.Exchanges[0].ID != "ex-b" {
			t.Fatalf("escaped search matched %+v, want only ex-b", escPage.Exchanges)
		}

		// Time bounds (nanosecond precision)
		rangePage, err := st.QueryAuditExchanges(ctx, store.AuditFilter{
			From: base.Add(1 * time.Millisecond),
			To:   base.Add(500 * time.Millisecond),
		})
		if err != nil {
			t.Fatalf("QueryAuditExchanges(time range) error = %v", err)
		}
		if rangePage.Total != 1 || rangePage.Exchanges[0].ID != "ex-b" {
			t.Fatalf("time range result = %+v", rangePage)
		}

		// Exact filters
		parentPage, err := st.QueryAuditExchanges(ctx, store.AuditFilter{
			ParentExchangeID: "ex-a",
			MediationName:    "orders",
			RouteID:          "r2",
			EngineID:         "eng-2",
			SourceApp:        "mobile",
			MessageType:      "Order",
			Status:           store.AuditStatusDLQ,
			CorrelationID:    "corr-2",
		})
		if err != nil {
			t.Fatalf("QueryAuditExchanges(exact filters) error = %v", err)
		}
		if parentPage.Total != 1 || parentPage.Exchanges[0].ID != "ex-b" {
			t.Fatalf("exact filters result = %+v", parentPage)
		}

		// Pagination
		paged, err := st.QueryAuditExchanges(ctx, store.AuditFilter{Limit: 1, Offset: 1})
		if err != nil {
			t.Fatalf("QueryAuditExchanges(limit/offset) error = %v", err)
		}
		if paged.Total != 3 || len(paged.Exchanges) != 1 || paged.Exchanges[0].ID != "ex-b" {
			t.Fatalf("pagination result = %+v", paged)
		}

		// CountAuditByStatus aggregates counts in a single grouped query
		counts, err := st.CountAuditByStatus(ctx)
		if err != nil {
			t.Fatalf("CountAuditByStatus() error = %v", err)
		}
		if counts[store.AuditStatusOK] != 1 || counts[store.AuditStatusDLQ] != 1 || counts[store.AuditStatusError] != 1 {
			t.Fatalf("CountAuditByStatus() = %+v, want OK=1 DLQ=1 ERROR=1", counts)
		}
	})

	t.Run("AuditMarkReplayed", func(t *testing.T) {
		ctx := context.Background()
		st := newStore(t)

		now := time.Date(2026, 8, 1, 9, 0, 0, 0, time.UTC)
		if err := st.InsertAuditBatch(ctx, []store.AuditExchange{{
			ID:            "ex-rep-1",
			CorrelationID: "corr-rep-1",
			MediationName: "orders",
			RouteID:       "r1",
			Status:        store.AuditStatusDLQ,
			StartedAt:     now,
			CreatedAt:     now,
		}}); err != nil {
			t.Fatalf("InsertAuditBatch() error = %v", err)
		}

		if err := st.MarkAuditExchangeReplayed(ctx, "ex-rep-1", "operator@siroq"); err != nil {
			t.Fatalf("MarkAuditExchangeReplayed() error = %v", err)
		}
		got, err := st.GetAuditExchange(ctx, "ex-rep-1")
		if err != nil {
			t.Fatalf("GetAuditExchange() error = %v", err)
		}
		if got.Status != store.AuditStatusReplayed || got.ReplayedBy != "operator@siroq" {
			t.Fatalf("unexpected replayed state: status=%q replayedBy=%q", got.Status, got.ReplayedBy)
		}

		if err := st.MarkAuditExchangeReplayed(ctx, "does-not-exist", "op"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("expected ErrNotFound for missing exchange, got %v", err)
		}
	})

	t.Run("AuditPurgeBefore", func(t *testing.T) {
		ctx := context.Background()
		st := newStore(t)

		tJan := time.Date(2026, 1, 15, 10, 0, 0, 0, time.UTC)
		tFeb := time.Date(2026, 2, 10, 10, 0, 0, 0, time.UTC)
		tMar := time.Date(2026, 3, 20, 10, 0, 0, 0, time.UTC)

		batch := []store.AuditExchange{
			{
				ID:            "p-1",
				CorrelationID: "c1",
				MediationName: "med-a",
				RouteID:       "r1",
				Status:        store.AuditStatusOK,
				StartedAt:     tJan,
				CreatedAt:     tJan,
				BodyInRef:     "p-1.in",
				BodyOutRef:    "p-1.out",
				Steps:         []store.AuditStep{{StepIndex: 0, ProcessorID: "p", Status: "OK"}},
			},
			{
				ID:            "p-2",
				CorrelationID: "c2",
				MediationName: "med-b",
				RouteID:       "r1",
				Status:        store.AuditStatusOK,
				StartedAt:     tJan.Add(time.Hour),
				CreatedAt:     tJan.Add(time.Hour),
				BodyInRef:     "p-2.in",
				Steps:         []store.AuditStep{{StepIndex: 0, ProcessorID: "p", Status: "OK"}},
			},
			{
				ID:            "p-3",
				CorrelationID: "c3",
				MediationName: "med-a",
				RouteID:       "r1",
				Status:        store.AuditStatusOK,
				StartedAt:     tFeb,
				CreatedAt:     tFeb,
				BodyInRef:     "shared.in",
			},
			{
				ID:            "p-4",
				CorrelationID: "c4",
				MediationName: "med-b",
				RouteID:       "r1",
				Status:        store.AuditStatusOK,
				StartedAt:     tFeb.Add(time.Hour),
				CreatedAt:     tFeb.Add(time.Hour),
				BodyOutRef:    "shared.in",
			},
			{
				ID:            "p-5",
				CorrelationID: "c5",
				MediationName: "med-a",
				RouteID:       "r1",
				Status:        store.AuditStatusOK,
				StartedAt:     tMar,
				CreatedAt:     tMar,
				BodyInRef:     "p-5.in",
			},
		}
		if err := st.InsertAuditBatch(ctx, batch); err != nil {
			t.Fatalf("InsertAuditBatch() error = %v", err)
		}

		// Per-mediation purge before March 1 for med-a: deletes p-1 and p-3, keeps p-2, p-4, p-5.
		cutoffMar := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
		resMedA, err := st.PurgeAuditBefore(ctx, cutoffMar, "med-a")
		if err != nil {
			t.Fatalf("PurgeAuditBefore(med-a) error = %v", err)
		}
		if resMedA.DeletedExchanges != 2 {
			t.Fatalf("DeletedExchanges = %d, want 2", resMedA.DeletedExchanges)
		}
		gotRefs := append([]string(nil), resMedA.DeletedPayloadRefs...)
		sort.Strings(gotRefs)
		wantRefs := []string{"p-1.in", "p-1.out", "shared.in"}
		if !reflect.DeepEqual(gotRefs, wantRefs) {
			t.Fatalf("DeletedPayloadRefs = %v, want %v", gotRefs, wantRefs)
		}

		if _, err := st.GetAuditExchange(ctx, "p-1"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("p-1 should be deleted, got %v", err)
		}
		if _, err := st.GetAuditExchange(ctx, "p-2"); err != nil {
			t.Fatalf("p-2 (med-b) should remain, got %v", err)
		}
		if _, err := st.GetAuditExchange(ctx, "p-5"); err != nil {
			t.Fatalf("p-5 (after cutoff) should remain, got %v", err)
		}

		// Global purge before March 1: deletes p-2 and p-4, keeps p-5.
		resGlobal, err := st.PurgeAuditBefore(ctx, cutoffMar, "")
		if err != nil {
			t.Fatalf("PurgeAuditBefore(global) error = %v", err)
		}
		if resGlobal.DeletedExchanges != 2 {
			t.Fatalf("global DeletedExchanges = %d, want 2", resGlobal.DeletedExchanges)
		}
		gotGlobalRefs := append([]string(nil), resGlobal.DeletedPayloadRefs...)
		sort.Strings(gotGlobalRefs)
		wantGlobalRefs := []string{"p-2.in", "shared.in"}
		if !reflect.DeepEqual(gotGlobalRefs, wantGlobalRefs) {
			t.Fatalf("global DeletedPayloadRefs = %v, want %v", gotGlobalRefs, wantGlobalRefs)
		}

		remaining, err := st.QueryAuditExchanges(ctx, store.AuditFilter{})
		if err != nil {
			t.Fatalf("QueryAuditExchanges() error = %v", err)
		}
		if remaining.Total != 1 || remaining.Exchanges[0].ID != "p-5" {
			t.Fatalf("expected only p-5 remaining, got %+v", remaining)
		}

		// Sanity check on Limit clamping and negative Offset normalization
		clamped, err := st.QueryAuditExchanges(ctx, store.AuditFilter{Limit: 5000, Offset: -5})
		if err != nil {
			t.Fatalf("QueryAuditExchanges(clamped) error = %v", err)
		}
		if clamped.Total != 1 || len(clamped.Exchanges) != 1 {
			t.Fatalf("clamped query = %+v, want 1", clamped)
		}
	})

	t.Run("UsersAndAlerting", func(t *testing.T) {
		ctx := context.Background()
		st := newStore(t)

		u, err := st.UpsertUser(ctx, store.User{
			Username:     "alice",
			Email:        "alice@siroq.local",
			PasswordHash: "$argon2id$dummy",
			Role:         "Operator",
			OIDCSubject:  "sub-alice",
			Enabled:      true,
		})
		if err != nil {
			t.Fatalf("UpsertUser() error = %v", err)
		}
		if u.Username != "alice" || u.Role != "Operator" {
			t.Fatalf("unexpected user: %+v", u)
		}
		byOIDC, err := st.GetUserByOIDCSubject(ctx, "sub-alice")
		if err != nil || byOIDC.Username != "alice" {
			t.Fatalf("GetUserByOIDCSubject() = %+v, err=%v", byOIDC, err)
		}
		users, err := st.ListUsers(ctx)
		if err != nil || len(users) != 1 {
			t.Fatalf("ListUsers() = %+v, err=%v", users, err)
		}
		if err := st.DeleteUser(ctx, "alice"); err != nil {
			t.Fatalf("DeleteUser() error = %v", err)
		}
		if _, err := st.GetUserByUsername(ctx, "alice"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("expected ErrNotFound after delete, got %v", err)
		}

		rule, err := st.UpsertAlertRule(ctx, store.AlertRule{
			Name:          "dlq-high",
			ConditionType: "dlq_depth",
			ThresholdJSON: `{"threshold":10}`,
			ChannelsJSON:  `[{"type":"webhook","url":"http://example.local/hook"}]`,
			Enabled:       true,
			CooldownSec:   60,
		})
		if err != nil {
			t.Fatalf("UpsertAlertRule() error = %v", err)
		}
		rules, err := st.ListAlertRules(ctx)
		if err != nil || len(rules) != 1 || rules[0].ID != rule.ID {
			t.Fatalf("ListAlertRules() = %+v, err=%v", rules, err)
		}
		if _, err := st.InsertAlertEvent(ctx, store.AlertEvent{
			RuleID:      rule.ID,
			Severity:    "critical",
			Summary:     "DLQ depth exceeded 10",
			PayloadJSON: `{"depth":15}`,
		}); err != nil {
			t.Fatalf("InsertAlertEvent() error = %v", err)
		}
		events, err := st.ListAlertEvents(ctx, 10)
		if err != nil || len(events) != 1 || events[0].RuleID != rule.ID {
			t.Fatalf("ListAlertEvents() = %+v, err=%v", events, err)
		}
		if err := st.DeleteAlertRule(ctx, rule.ID); err != nil {
			t.Fatalf("DeleteAlertRule() error = %v", err)
		}
	})
}
