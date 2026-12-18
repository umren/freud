package ui

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"freud/internal/db"
	"freud/internal/service"
)

func TestParseDateRangeParams(t *testing.T) {
	since, until, fromStr, toStr, err := parseDateRangeParams("2026-12-18", "2026-12-18", time.UTC)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if fromStr != "2026-12-18" || toStr != "2026-12-18" {
		t.Fatalf("unexpected strings: %q %q", fromStr, toStr)
	}
	if !since.Equal(time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)) || !until.Equal(time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("unexpected bounds: [%v, %v)", since, until)
	}

	if _, _, _, _, err := parseDateRangeParams("2026-12-20", "2026-12-18", time.UTC); err == nil {
		t.Fatal("expected error when from > to")
	}
	if _, _, _, _, err := parseDateRangeParams("not-a-date", "", time.UTC); err == nil {
		t.Fatal("expected error for invalid date format")
	}
}

func TestDashboardChartBucketHref(t *testing.T) {
	now := time.Date(2026, 12, 18, 15, 0, 0, 0, time.Local)
	req := httptest.NewRequest(http.MethodGet, "/?range=7d", nil)
	spec := resolveDashboardRange(req, now)
	chart := buildExecutionChart(spec, nil)
	if len(chart.Buckets) != 7 {
		t.Fatalf("expected 7 buckets, got %d", len(chart.Buckets))
	}
	last := chart.Buckets[len(chart.Buckets)-1]
	wantHref := "/executions?from=2026-12-18&to=2026-12-18"
	if last.Href != wantHref {
		t.Fatalf("expected last bucket href %q, got %q", wantHref, last.Href)
	}
}

func TestExecutionsUIAndAPIDateFilter(t *testing.T) {
	tmp := t.TempDir()
	store, err := db.Open(filepath.Join(tmp, "exec.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	ctx := context.Background()
	if err := store.CreateRun(ctx, "run-day1", "flow-one"); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateRun(ctx, "run-day2", "flow-two"); err != nil {
		t.Fatal(err)
	}
	flowsDir := filepath.Join(tmp, "flows")
	if err := os.MkdirAll(flowsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	srv, err := NewServer(store, Config{
		FlowsDir: flowsDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	h := srv.Handler()

	// Invalid date on API must return 400.
	recBad := httptest.NewRecorder()
	h.ServeHTTP(recBad, httptest.NewRequest(http.MethodGet, "/api/v1/executions?from=bad", nil))
	if recBad.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid from date, got %d (%s)", recBad.Code, recBad.Body.String())
	}

	// Reversed date range on API must return 400.
	recRev := httptest.NewRecorder()
	h.ServeHTTP(recRev, httptest.NewRequest(http.MethodGet, "/api/v1/executions?from=2026-12-20&to=2026-12-18", nil))
	if recRev.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for reversed range, got %d", recRev.Code)
	}

	// Empty future date returns 0 runs on API.
	futureDay := time.Now().AddDate(1, 0, 0).Format("2006-01-02")
	recEmpty := httptest.NewRecorder()
	h.ServeHTTP(recEmpty, httptest.NewRequest(http.MethodGet, "/api/v1/executions?from="+futureDay+"&to="+futureDay, nil))
	if recEmpty.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d (%s)", recEmpty.Code, recEmpty.Body.String())
	}
	var page service.ExecutionsPage
	if err := json.Unmarshal(recEmpty.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if page.Total != 0 || len(page.Runs) != 0 {
		t.Fatalf("expected 0 runs on future day, got total=%d len=%d", page.Total, len(page.Runs))
	}

	// Today returns both runs created above.
	today := time.Now().Format("2006-01-02")
	recToday := httptest.NewRecorder()
	h.ServeHTTP(recToday, httptest.NewRequest(http.MethodGet, "/api/v1/executions?from="+today+"&to="+today, nil))
	if recToday.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", recToday.Code)
	}
	if err := json.Unmarshal(recToday.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if page.Total != 2 {
		t.Fatalf("expected 2 runs today, got total=%d", page.Total)
	}

	// UI /executions renders the active date badge and Clear dates link.
	recUI := httptest.NewRecorder()
	h.ServeHTTP(recUI, httptest.NewRequest(http.MethodGet, "/executions?from="+today+"&to="+today, nil))
	if recUI.Code != http.StatusOK {
		t.Fatalf("expected 200 on /executions, got %d", recUI.Code)
	}
	body := recUI.Body.String()
	if !strings.Contains(body, today) || !strings.Contains(body, "Clear dates") || !strings.Contains(body, "run-day2") {
		t.Fatalf("expected date badge, Clear dates link, and run-day2 on /executions")
	}

	// Dashboard HTML wraps chart bars in links to /executions?from=...
	recDash := httptest.NewRecorder()
	h.ServeHTTP(recDash, httptest.NewRequest(http.MethodGet, "/?range=7d", nil))
	if recDash.Code != http.StatusOK || !strings.Contains(recDash.Body.String(), `/executions?from=`+today+`&amp;to=`+today) {
		t.Fatalf("expected clickable dashboard bar linking to /executions?from=%s&to=%s", today, today)
	}
}
