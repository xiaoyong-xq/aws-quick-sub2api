package accounts

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrAccountCoolingDown means an account exhausted its Quick usage window and
// is skipped until the cooldown ends. It is a temporary, in-memory state: the
// account is never disabled and its stored record is not changed, so it
// rejoins rotation on its own once the window passes (or the process restarts).
var ErrAccountCoolingDown = errors.New("account is cooling down after a usage limit")

// ErrAllCoolingDown is returned when every remaining account is cooling down.
// It also matches ErrNoAvailableAccounts so existing callers keep working.
var ErrAllCoolingDown = fmt.Errorf("%w: all remaining accounts are cooling down after usage limits", ErrNoAvailableAccounts)

type cooldowns struct {
	mu    sync.Mutex
	until map[int64]time.Time
}

func (c *cooldowns) set(id int64, until time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.until == nil {
		c.until = make(map[int64]time.Time)
	}
	if prev, ok := c.until[id]; ok && prev.After(until) {
		return
	}
	c.until[id] = until
}

// remaining reports how long id stays cooling down; zero when it is usable.
func (c *cooldowns) remaining(id int64, now time.Time) time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	until, ok := c.until[id]
	if !ok {
		return 0
	}
	if !now.Before(until) {
		delete(c.until, id)
		return 0
	}
	return until.Sub(now)
}

func (c *cooldowns) clear(id int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.until, id)
}

// soonest returns the shortest remaining cooldown among active entries.
func (c *cooldowns) soonest(now time.Time) time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	var best time.Duration
	for id, until := range c.until {
		if !now.Before(until) {
			delete(c.until, id)
			continue
		}
		if d := until.Sub(now); best == 0 || d < best {
			best = d
		}
	}
	return best
}

// CoolDown takes an account out of rotation for d. A longer existing cooldown
// is kept. Non-positive durations are ignored.
func (m *Manager) CoolDown(id int64, d time.Duration) {
	if d <= 0 {
		return
	}
	m.cool.set(id, time.Now().Add(d))
}

// ClearCooldown puts an account back into rotation immediately.
func (m *Manager) ClearCooldown(id int64) { m.cool.clear(id) }

// CooldownRemaining reports how long the account stays out of rotation.
func (m *Manager) CooldownRemaining(id int64) time.Duration {
	return m.cool.remaining(id, time.Now())
}

// SoonestCooldownEnd reports when the first cooling account becomes usable.
func (m *Manager) SoonestCooldownEnd() time.Duration { return m.cool.soonest(time.Now()) }
