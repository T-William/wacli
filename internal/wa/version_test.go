package wa

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
)

func withVersionStubs(t *testing.T, fetch func(context.Context) (*store.WAVersionContainer, error), now time.Time) *int {
	t.Helper()
	calls := 0
	oldFetch, oldNow, oldDisabled, oldAt, oldVer := fetchLatestVersion, versionNow, versionDisabled, versionCheckedAt, store.GetWAVersion()
	fetchLatestVersion = func(ctx context.Context) (*store.WAVersionContainer, error) { calls++; return fetch(ctx) }
	versionNow = func() time.Time { return now }
	versionDisabled = func() bool { return false }
	versionCheckedAt = time.Time{}
	t.Cleanup(func() {
		fetchLatestVersion, versionNow, versionDisabled, versionCheckedAt = oldFetch, oldNow, oldDisabled, oldAt
		store.SetWAVersion(oldVer)
	})
	return &calls
}

func TestRefreshWAVersionRaisesToNewer(t *testing.T) {
	cur := store.GetWAVersion()
	newer := store.WAVersionContainer{cur[0], cur[1], cur[2] + 1000}
	withVersionStubs(t, func(context.Context) (*store.WAVersionContainer, error) { return &newer, nil }, time.Unix(1000, 0))
	note := refreshWAVersion(context.Background())
	if store.GetWAVersion() != newer {
		t.Fatalf("version = %v, want %v", store.GetWAVersion(), newer)
	}
	if !strings.Contains(note, "raised") {
		t.Fatalf("note = %q", note)
	}
}

func TestRefreshWAVersionNeverLowers(t *testing.T) {
	cur := store.GetWAVersion()
	older := store.WAVersionContainer{cur[0], cur[1], cur[2] - 1}
	withVersionStubs(t, func(context.Context) (*store.WAVersionContainer, error) { return &older, nil }, time.Unix(1000, 0))
	refreshWAVersion(context.Background())
	if store.GetWAVersion() != cur {
		t.Fatalf("version lowered to %v", store.GetWAVersion())
	}
}

func TestRefreshWAVersionKeepsVersionOnError(t *testing.T) {
	cur := store.GetWAVersion()
	withVersionStubs(t, func(context.Context) (*store.WAVersionContainer, error) { return nil, errors.New("offline") }, time.Unix(1000, 0))
	note := refreshWAVersion(context.Background())
	if store.GetWAVersion() != cur || !strings.Contains(note, "keeping") {
		t.Fatalf("version %v note %q", store.GetWAVersion(), note)
	}
}

func TestRefreshWAVersionThrottled(t *testing.T) {
	now := time.Unix(1000, 0)
	calls := withVersionStubs(t, func(context.Context) (*store.WAVersionContainer, error) { return nil, errors.New("x") }, now)
	refreshWAVersion(context.Background())
	refreshWAVersion(context.Background())
	if *calls != 1 {
		t.Fatalf("fetched %d times within the window, want 1", *calls)
	}
	versionNow = func() time.Time { return now.Add(versionRefreshEvery) }
	refreshWAVersion(context.Background())
	if *calls != 2 {
		t.Fatalf("fetched %d times after the window, want 2", *calls)
	}
}

func TestRefreshWAVersionDisabled(t *testing.T) {
	calls := withVersionStubs(t, func(context.Context) (*store.WAVersionContainer, error) { return nil, nil }, time.Unix(1000, 0))
	versionDisabled = func() bool { return true }
	refreshWAVersion(context.Background())
	if *calls != 0 {
		t.Fatalf("fetched while disabled")
	}
}

// Wiring: Connect checks the version before it dials.
func TestConnectRefreshesVersionFirst(t *testing.T) {
	calls := withVersionStubs(t, func(context.Context) (*store.WAVersionContainer, error) { return nil, errors.New("offline") }, time.Unix(1000, 0))
	c := &Client{client: &whatsmeow.Client{}}
	err := c.Connect(context.Background(), ConnectOptions{})
	if err == nil || !strings.Contains(err.Error(), "not authenticated") {
		t.Fatalf("err = %v", err)
	}
	if *calls != 1 {
		t.Fatalf("Connect fetched the version %d times, want 1", *calls)
	}
}
