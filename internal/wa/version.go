package wa

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
)

// WhatsApp refuses a client whose web version is too old ("Client outdated
// (405)"), and the version is compiled into whatsmeow. Before each connect,
// wacli asks web.whatsapp.com for the current version and uses it when it is
// newer than the built-in one. A failed fetch keeps the version it has: the
// refresh can never make a connect fail. The fetch is plain HTTPS to the
// public web page; it opens no WhatsApp connection.

const versionRefreshEvery = 6 * time.Hour

var (
	versionMu        sync.Mutex
	versionCheckedAt time.Time
	// fetchLatestVersion is a variable so tests can stub it.
	fetchLatestVersion = func(ctx context.Context) (*store.WAVersionContainer, error) {
		return whatsmeow.GetLatestVersion(ctx, &http.Client{Timeout: 10 * time.Second})
	}
	versionNow = time.Now
	// versionDisabled reports WACLI_NO_VERSION_REFRESH=1 (offline tests, pinning).
	versionDisabled = func() bool { return os.Getenv("WACLI_NO_VERSION_REFRESH") == "1" }
)

// refreshWAVersion raises store's WhatsApp web version to the latest one, at
// most once per versionRefreshEvery. It returns a short note for the log, or "".
func refreshWAVersion(ctx context.Context) string {
	if versionDisabled() {
		return ""
	}
	versionMu.Lock()
	defer versionMu.Unlock()
	now := versionNow()
	if !versionCheckedAt.IsZero() && now.Sub(versionCheckedAt) < versionRefreshEvery {
		return ""
	}
	versionCheckedAt = now
	fctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	latest, err := fetchLatestVersion(fctx)
	if err != nil || latest == nil || latest.IsZero() {
		return fmt.Sprintf("warning: WhatsApp version check failed, keeping %s: %v", store.GetWAVersion(), err)
	}
	current := store.GetWAVersion()
	if !current.LessThan(*latest) {
		return ""
	}
	store.SetWAVersion(*latest)
	return fmt.Sprintf("WhatsApp web version raised %s -> %s", current, latest)
}
