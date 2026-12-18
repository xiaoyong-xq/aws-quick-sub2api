// Package accounts selects accounts for rotation and keeps their tokens fresh.
package accounts

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"quickwork-openai/internal/config"
	"quickwork-openai/internal/netproxy"
	"quickwork-openai/internal/oauth"
	"quickwork-openai/internal/proxypool"
	"quickwork-openai/internal/store"
)

// ErrNoAccounts means the database has no enabled account.
var ErrNoAccounts = errors.New("no accounts configured; run `quickproxy login`")

// ErrNoAvailableAccounts means every usable account failed for this request.
var ErrNoAvailableAccounts = errors.New("no available accounts remain for this request")

// Manager rotates over enabled accounts and refreshes tokens on demand.
type Manager struct {
	store   *store.Store
	cfg     *config.Config
	proxies *proxypool.Pool

	next atomic.Uint64

	mu    sync.Mutex
	locks map[int64]*sync.Mutex

	usageMu      sync.Mutex
	usageRunning bool
	usageNextRun int64
	usageLocks   map[int64]*sync.Mutex

	cool cooldowns
}

func New(st *store.Store, cfg *config.Config) *Manager {
	return &Manager{
		store:      st,
		cfg:        cfg,
		proxies:    proxypool.New(st),
		locks:      make(map[int64]*sync.Mutex),
		usageLocks: make(map[int64]*sync.Mutex),
	}
}

// ProxyPool exposes the shared pool for health checks and the admin API.
func (m *Manager) ProxyPool() *proxypool.Pool { return m.proxies }

// ResolveProxy returns the outbound proxy for one account: a pinned proxy, a
// pool pick for accounts that follow the pool, or nil for a direct connection.
func (m *Manager) ResolveProxy(ctx context.Context, a *store.Account) (*url.URL, error) {
	enabled := m.cfg.ProxyPool != nil && m.cfg.ProxyPool.Enabled
	return m.proxies.Resolve(ctx, a, enabled)
}

func (m *Manager) lockFor(id int64) *sync.Mutex {
	m.mu.Lock()
	defer m.mu.Unlock()
	l := m.locks[id]
	if l == nil {
		l = &sync.Mutex{}
		m.locks[id] = l
	}
	return l
}

// Next returns the next usable account in round-robin order.
func (m *Manager) Next(ctx context.Context) (*store.Account, error) {
	return m.NextExcluding(ctx, nil)
}

// NextExcluding is Next but skips accounts the caller ruled out (a failed
// attempt, a refresh failure, ...). Expiring tokens are refreshed before the
// account is returned. Accounts whose refresh fails are skipped so one broken
// login does not take the proxy down.
func (m *Manager) NextExcluding(ctx context.Context, unavailable map[int64]bool) (*store.Account, error) {
	list, err := m.store.Enabled(ctx)
	if err != nil {
		return nil, err
	}
	if len(list) == 0 {
		return nil, ErrNoAccounts
	}
	start := int(m.next.Add(1)-1) % len(list)
	var errs []string
	cooling := 0
	now := time.Now()
	for i := range len(list) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		a := &list[(start+i)%len(list)]
		if unavailable[a.ID] {
			continue
		}
		if m.cool.remaining(a.ID, now) > 0 {
			cooling++
			continue
		}
		usable, err := m.ensureFresh(ctx, a)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			_ = m.store.SetError(ctx, a.ID, err.Error())
			if unavailable != nil {
				unavailable[a.ID] = true
			}
			errs = append(errs, fmt.Sprintf("account %d (%s): %v", a.ID, a.Email, err))
			continue
		}
		if err := m.store.MarkUsed(ctx, usable.ID); err != nil {
			return nil, err
		}
		return usable, nil
	}
	if len(errs) > 0 {
		return nil, fmt.Errorf("%w: %s", ErrNoAvailableAccounts, strings.Join(errs, "; "))
	}
	if cooling > 0 {
		return nil, ErrAllCoolingDown
	}
	return nil, ErrNoAvailableAccounts
}

// lockAccount waits for an account lock but gives up with the context, so a
// cancelled request does not queue behind a long refresh.
func lockAccount(ctx context.Context, lock *sync.Mutex) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if lock.TryLock() {
		return nil
	}
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := ctx.Err(); err != nil {
				return err
			}
			if lock.TryLock() {
				return nil
			}
		}
	}
}

// CallUsage is the per-attempt accounting recorded for the usage panel.
type CallUsage struct {
	Duration         time.Duration
	PromptTokens     int
	CompletionTokens int
	TotalTokens      int
	CacheReadTokens  int
	CacheWriteTokens int
	CostUSD          *float64
	Credits          []store.CreditUsage
	Success          bool
}

// RecordCall stores one upstream attempt for the per-account usage panel. It is
// best effort: a failed metric must never fail the chat request.
func (m *Manager) RecordCall(ctx context.Context, id int64, usage CallUsage) {
	recordCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if err := m.store.RecordCall(recordCtx, id, store.CallUsage{
		Duration:         usage.Duration,
		PromptTokens:     usage.PromptTokens,
		CompletionTokens: usage.CompletionTokens,
		TotalTokens:      usage.TotalTokens,
		CacheReadTokens:  usage.CacheReadTokens,
		CacheWriteTokens: usage.CacheWriteTokens,
		CostUSD:          usage.CostUSD,
		Credits:          usage.Credits,
		Success:          usage.Success,
	}); err != nil {
		// Metrics are not worth failing (or even noisy logging for) a request.
		_ = err
	}
}

// NextPinned returns one specific account, refreshing it when needed. It is
// used to keep a conversation on the account that owns its upstream session.
func (m *Manager) NextPinned(ctx context.Context, id int64) (*store.Account, error) {
	a, err := m.store.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if a.Disabled {
		return nil, fmt.Errorf("account %d is disabled", id)
	}
	if left := m.cool.remaining(id, time.Now()); left > 0 {
		return nil, fmt.Errorf("%w: account %d, %s left", ErrAccountCoolingDown, id, left.Round(time.Second))
	}
	usable, err := m.ensureFresh(ctx, a)
	if err != nil {
		_ = m.store.SetError(ctx, a.ID, err.Error())
		return nil, err
	}
	if err := m.store.MarkUsed(ctx, usable.ID); err != nil {
		return nil, err
	}
	return usable, nil
}

// Lookup resolves an account by id (> 0) or by email for the
// X-QuickWork-Account pin headers without refreshing it.
func (m *Manager) Lookup(ctx context.Context, id int64, email string) (*store.Account, error) {
	if id > 0 {
		return m.store.Get(ctx, id)
	}
	return m.store.ByEmail(ctx, email)
}

func (m *Manager) ensureFresh(ctx context.Context, a *store.Account) (*store.Account, error) {
	if !a.Expiring(time.Now(), m.cfg.RefreshBefore.Duration()) {
		if a.JWT() == "" {
			return nil, errors.New("account has no access token")
		}
		return a, nil
	}
	lock := m.lockFor(a.ID)
	if err := lockAccount(ctx, lock); err != nil {
		return nil, err
	}
	defer lock.Unlock()

	// Another request may have refreshed it while we waited.
	latest, err := m.store.Get(ctx, a.ID)
	if err != nil {
		return nil, err
	}
	if !latest.Expiring(time.Now(), m.cfg.RefreshBefore.Duration()) {
		if latest.JWT() == "" {
			return nil, errors.New("account has no access token")
		}
		return latest, nil
	}
	return m.refreshLocked(ctx, latest)
}

// refreshLocked refreshes and persists one account. The caller holds its lock.
func (m *Manager) refreshLocked(ctx context.Context, a *store.Account) (*store.Account, error) {
	// Token endpoints go through the account's proxy, like chat traffic.
	proxyURL, err := m.ResolveProxy(ctx, a)
	if err != nil {
		return nil, err
	}
	ctx = netproxy.WithProxy(ctx, proxyURL)
	refreshed, err := oauth.Refresh(ctx, a)
	if err != nil {
		return nil, err
	}
	if err := m.store.Update(ctx, refreshed); err != nil {
		return nil, err
	}
	return refreshed, nil
}

// RefreshOne forces a refresh of one account.
func (m *Manager) RefreshOne(ctx context.Context, id int64) (*store.Account, error) {
	a, err := m.store.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	lock := m.lockFor(id)
	if err := lockAccount(ctx, lock); err != nil {
		return nil, err
	}
	defer lock.Unlock()
	if a, err = m.store.Get(ctx, id); err != nil {
		return nil, err
	}
	// A refresh that just succeeded (e.g. a double click or a concurrent
	// request) does not need to be repeated.
	if recentlyRefreshed(a, time.Now()) {
		return a, nil
	}
	refreshed, err := m.refreshLocked(ctx, a)
	if err != nil {
		_ = m.store.SetError(ctx, id, err.Error())
		return nil, err
	}
	return refreshed, nil
}

// recentRefreshWindow is how long a successful refresh suppresses RefreshOne.
const recentRefreshWindow = 30 * time.Second

func recentlyRefreshed(a *store.Account, now time.Time) bool {
	return a != nil && a.ObtainedAt > 0 && a.LastError == "" && a.JWT() != "" &&
		now.Sub(time.Unix(a.ObtainedAt, 0)) < recentRefreshWindow
}

// RefreshResult is one account's outcome from RefreshAll.
type RefreshResult struct {
	Account *store.Account
	Err     error
}

// RefreshAll refreshes every stored account that has a refresh token.
func (m *Manager) RefreshAll(ctx context.Context) ([]RefreshResult, error) {
	list, err := m.store.List(ctx)
	if err != nil {
		return nil, err
	}
	results := make([]RefreshResult, 0, len(list))
	for i := range list {
		if err := ctx.Err(); err != nil {
			return results, err
		}
		a := &list[i]
		// A disabled account is parked: refreshing it would only rotate tokens
		// the operator deliberately took out of rotation.
		if a.Disabled {
			continue
		}
		if strings.TrimSpace(a.RefreshToken) == "" {
			results = append(results, RefreshResult{Account: a, Err: oauth.ErrNoRefreshToken})
			_ = m.store.SetError(ctx, a.ID, oauth.ErrNoRefreshToken.Error())
			continue
		}
		refreshed, err := m.RefreshOne(ctx, a.ID)
		if refreshed == nil {
			refreshed = a
		}
		results = append(results, RefreshResult{Account: refreshed, Err: err})
	}
	return results, nil
}

// ReportFailure records an upstream failure for an account.
func (m *Manager) ReportFailure(ctx context.Context, id int64, err error) {
	if err == nil {
		return
	}
	_ = m.store.SetError(ctx, id, err.Error())
}

// EnabledCount returns the number of accounts in rotation.
func (m *Manager) EnabledCount(ctx context.Context) (int, error) {
	list, err := m.store.Enabled(ctx)
	if err != nil {
		return 0, err
	}
	return len(list), nil
}
