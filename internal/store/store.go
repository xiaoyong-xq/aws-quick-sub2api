// Package store persists upstream accounts in SQLite.
package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

// Account is one upstream QuickWork identity plus everything needed to
// refresh it and open its WebSocket session.
type Account struct {
	ID          int64  `json:"id"`
	Email       string `json:"email"`
	DisplayName string `json:"display_name"`
	Provider    string `json:"provider"`
	BuildStage  string `json:"build_stage"`
	Region      string `json:"region"`

	TenantURL string `json:"tenant_url"`
	WSHost    string `json:"ws_host"`
	WSPath    string `json:"ws_path"`
	// DeviceID is the stable per-account device fingerprint the desktop app
	// stores in profiles/<id>/device_id. It is sent as outpostId on the chat
	// WebSocket, in session_connect/user_message, and for attachment delivery.
	DeviceID string `json:"device_id"`

	AccessToken  string `json:"-"`
	RefreshToken string `json:"-"`
	IDToken      string `json:"-"`

	ActorARN     string `json:"actor_arn"`
	AWSAccountID string `json:"aws_account_id"`
	AccountName  string `json:"account_name"`

	ClientID      string `json:"-"`
	ClientSecret  string `json:"-"`
	IssuerURL     string `json:"-"`
	IDCRegion     string `json:"-"`
	AuthEndpoint  string `json:"-"`
	TokenEndpoint string `json:"-"`
	RedirectURI   string `json:"-"`

	UserInfo string `json:"-"`

	ExpiresAt  int64 `json:"expires_at"`
	ObtainedAt int64 `json:"obtained_at"`
	CreatedAt  int64 `json:"created_at"`
	UpdatedAt  int64 `json:"updated_at"`
	LastUsedAt int64 `json:"last_used_at"`
	UseCount   int64 `json:"use_count"`
	// ProxyMode selects the outbound route: "direct", "auto" (sticky proxy
	// picked from the pool with failover), "rotate" (a fresh healthy proxy per
	// request) or "bind" (pinned to ProxyID). ProxyID is only used by "bind".
	ProxyMode string `json:"proxy_mode"`
	ProxyID   int64  `json:"proxy_id"`
	Disabled  bool   `json:"disabled"`
	LastError string `json:"last_error"`
	// Usage and Quota are read-only projections maintained by the usage
	// tables; Save and Update never write them.
	Usage CallStats     `json:"usage"`
	Quota QuotaSnapshot `json:"quota"`
}

// JWT returns the token used for the upstream WebSocket handshake.
func (a *Account) JWT() string {
	if a.IDToken != "" {
		return a.IDToken
	}
	return a.AccessToken
}

// Expiring reports whether the access token should be refreshed now.
func (a *Account) Expiring(now time.Time, before time.Duration) bool {
	if a.ExpiresAt <= 0 {
		return false
	}
	return now.Add(before).Unix() >= a.ExpiresAt
}

// Store is a small SQLite-backed account repository. A single connection is
// used to avoid SQLite writer contention.
type Store struct {
	db *sql.DB
}

// Open creates the database and its schema when needed.
func Open(path string) (*Store, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("database path is empty")
	}
	// The directory holds refresh tokens and client secrets.
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	// PRAGMAs live in the DSN so every (re)opened connection gets them, not
	// just the first one.
	dsn := path + "?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	s := &Store{db: db}
	if err := s.migrate(); err != nil {
		db.Close()
		return nil, err
	}
	// The database and its WAL/shm side files hold the same secrets.
	for _, p := range []string{path, path + "-wal", path + "-shm"} {
		if _, err := os.Stat(p); err == nil {
			_ = os.Chmod(p, 0o600)
		}
	}
	return s, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) migrate() error {
	const schema = `
CREATE TABLE IF NOT EXISTS accounts (
	id             INTEGER PRIMARY KEY AUTOINCREMENT,
	email          TEXT NOT NULL DEFAULT '' COLLATE NOCASE,
	display_name   TEXT NOT NULL DEFAULT '',
	provider       TEXT NOT NULL DEFAULT '',
	build_stage    TEXT NOT NULL DEFAULT 'prod',
	region         TEXT NOT NULL DEFAULT '',
	tenant_url     TEXT NOT NULL DEFAULT '',
	ws_host        TEXT NOT NULL DEFAULT '',
	ws_path        TEXT NOT NULL DEFAULT '',
	device_id      TEXT NOT NULL DEFAULT '',
	access_token   TEXT NOT NULL DEFAULT '',
	refresh_token  TEXT NOT NULL DEFAULT '',
	id_token       TEXT NOT NULL DEFAULT '',
	actor_arn      TEXT NOT NULL DEFAULT '',
	aws_account_id TEXT NOT NULL DEFAULT '',
	account_name   TEXT NOT NULL DEFAULT '',
	client_id      TEXT NOT NULL DEFAULT '',
	client_secret  TEXT NOT NULL DEFAULT '',
	issuer_url     TEXT NOT NULL DEFAULT '',
	idc_region     TEXT NOT NULL DEFAULT '',
	auth_endpoint  TEXT NOT NULL DEFAULT '',
	token_endpoint TEXT NOT NULL DEFAULT '',
	redirect_uri   TEXT NOT NULL DEFAULT '',
	user_info      TEXT NOT NULL DEFAULT '',
	expires_at     INTEGER NOT NULL DEFAULT 0,
	obtained_at    INTEGER NOT NULL DEFAULT 0,
	created_at     INTEGER NOT NULL DEFAULT 0,
	updated_at     INTEGER NOT NULL DEFAULT 0,
	last_used_at   INTEGER NOT NULL DEFAULT 0,
	use_count      INTEGER NOT NULL DEFAULT 0,
	disabled       INTEGER NOT NULL DEFAULT 0,
	last_error     TEXT NOT NULL DEFAULT '',
	proxy_id       INTEGER NOT NULL DEFAULT 0,
	proxy_mode     TEXT NOT NULL DEFAULT 'auto'
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_accounts_email_tenant ON accounts(email, tenant_url);
CREATE INDEX IF NOT EXISTS idx_accounts_enabled ON accounts(disabled, id);
CREATE TABLE IF NOT EXISTS proxies (
	id           INTEGER PRIMARY KEY AUTOINCREMENT,
	url          TEXT NOT NULL UNIQUE,
	label        TEXT NOT NULL DEFAULT '',
	enabled      INTEGER NOT NULL DEFAULT 1,
	healthy      INTEGER NOT NULL DEFAULT 0,
	latency_ms   INTEGER NOT NULL DEFAULT 0,
	exit_ip      TEXT NOT NULL DEFAULT '',
	last_error   TEXT NOT NULL DEFAULT '',
	last_checked INTEGER NOT NULL DEFAULT 0,
	created_at   INTEGER NOT NULL DEFAULT 0,
	updated_at   INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_proxies_enabled ON proxies(enabled, id);
CREATE TABLE IF NOT EXISTS account_metrics (
	account_id INTEGER PRIMARY KEY REFERENCES accounts(id) ON DELETE CASCADE,
	call_count INTEGER NOT NULL DEFAULT 0,
	success_count INTEGER NOT NULL DEFAULT 0,
	failure_count INTEGER NOT NULL DEFAULT 0,
	total_duration_ms INTEGER NOT NULL DEFAULT 0,
	prompt_tokens INTEGER NOT NULL DEFAULT 0,
	completion_tokens INTEGER NOT NULL DEFAULT 0,
	total_tokens INTEGER NOT NULL DEFAULT 0,
	cache_read_tokens INTEGER NOT NULL DEFAULT 0,
	cache_write_tokens INTEGER NOT NULL DEFAULT 0,
	cost_usd REAL NOT NULL DEFAULT 0,
	cost_reported_calls INTEGER NOT NULL DEFAULT 0,
	stats_since INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS account_quota (
	account_id INTEGER PRIMARY KEY REFERENCES accounts(id) ON DELETE CASCADE,
	snapshot TEXT NOT NULL DEFAULT '{}',
	synced_at INTEGER NOT NULL DEFAULT 0,
	last_attempt_at INTEGER NOT NULL DEFAULT 0,
	error_code TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS account_credits (
	account_id INTEGER NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
	unit TEXT NOT NULL,
	amount REAL NOT NULL DEFAULT 0,
	reported_calls INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (account_id, unit)
);
`
	if _, err := s.db.Exec(schema); err != nil {
		return err
	}
	// Databases created before the proxy pool lack the column; add it in place
	// so an upgrade keeps every account.
	if err := s.ensureColumn("accounts", "proxy_id", "INTEGER NOT NULL DEFAULT 0"); err != nil {
		return err
	}
	if err := s.ensureColumn("accounts", "proxy_mode", "TEXT NOT NULL DEFAULT 'auto'"); err != nil {
		return err
	}
	// Rows created before proxy_mode existed used proxy_id -1 for direct, >0 for
	// a pinned proxy and 0 for pool rotation.
	if _, err := s.db.Exec(`UPDATE accounts SET proxy_mode = CASE
		WHEN proxy_id < 0 THEN 'direct'
		WHEN proxy_id > 0 THEN 'bind'
		ELSE 'rotate' END
		WHERE proxy_mode = '' OR proxy_mode IS NULL`); err != nil {
		return err
	}
	if err := s.ensureColumn("accounts", "device_id", "TEXT NOT NULL DEFAULT ''"); err != nil {
		return err
	}
	return s.ensureDeviceIDs()
}

// ensureDeviceIDs assigns a stable device id to accounts created before the
// column existed. The ID is generated once and persisted, so later logins,
// refreshes and restarts keep the same fingerprint.
func (s *Store) ensureDeviceIDs() error {
	rows, err := s.db.Query(`SELECT id FROM accounts WHERE device_id = '' OR device_id IS NULL`)
	if err != nil {
		return err
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	for _, id := range ids {
		if _, err := s.db.Exec(`UPDATE accounts SET device_id=? WHERE id=?`, NewDeviceID(), id); err != nil {
			return err
		}
	}
	return nil
}

// NewDeviceID returns a random RFC 4122 v4 UUID in the shape the desktop app
// writes to its profile's device_id file.
func NewDeviceID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%s-%s-%s-%s-%s",
		hex.EncodeToString(b[0:4]),
		hex.EncodeToString(b[4:6]),
		hex.EncodeToString(b[6:8]),
		hex.EncodeToString(b[8:10]),
		hex.EncodeToString(b[10:16]))
}

// ensureColumn adds a column when an older database schema does not have it.
func (s *Store) ensureColumn(table, column, ddl string) error {
	rows, err := s.db.Query(`PRAGMA table_info(` + table + `)`)
	if err != nil {
		return err
	}
	defer rows.Close()
	found := false
	for rows.Next() {
		var (
			cid     int
			name    string
			ctype   string
			notnull int
			dflt    any
			pk      int
		)
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			return err
		}
		if name == column {
			found = true
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if found {
		return nil
	}
	_, err = s.db.Exec(`ALTER TABLE ` + table + ` ADD COLUMN ` + column + ` ` + ddl)
	return err
}

const columns = `id, email, display_name, provider, build_stage, region,
	tenant_url, ws_host, ws_path, device_id, access_token, refresh_token, id_token,
	actor_arn, aws_account_id, account_name, client_id, client_secret,
	issuer_url, idc_region, auth_endpoint, token_endpoint, redirect_uri,
	user_info, expires_at, obtained_at, created_at, updated_at,
	last_used_at, use_count, disabled, last_error, proxy_id, proxy_mode,
	COALESCE((SELECT json_array(call_count, success_count, failure_count, total_duration_ms,
		prompt_tokens, completion_tokens, total_tokens, cache_read_tokens, cache_write_tokens,
		CASE WHEN cost_reported_calls > 0 THEN cost_usd ELSE NULL END, cost_reported_calls, stats_since)
		FROM account_metrics WHERE account_id=accounts.id), '[]'),
	COALESCE((SELECT snapshot FROM account_quota WHERE account_id=accounts.id), '{}'),
	COALESCE((SELECT synced_at FROM account_quota WHERE account_id=accounts.id), 0),
	COALESCE((SELECT last_attempt_at FROM account_quota WHERE account_id=accounts.id), 0),
	COALESCE((SELECT error_code FROM account_quota WHERE account_id=accounts.id), ''),
	COALESCE((SELECT json_group_array(json_object('unit', unit, 'amount', amount, 'reported_calls', reported_calls))
		FROM account_credits WHERE account_id=accounts.id), '[]')`

type scanner interface {
	Scan(dest ...any) error
}

func scanAccount(row scanner) (*Account, error) {
	var a Account
	var disabled int
	var metricsJSON, quotaJSON, quotaError, creditsJSON string
	var syncedAt, attemptedAt int64
	err := row.Scan(
		&a.ID, &a.Email, &a.DisplayName, &a.Provider, &a.BuildStage, &a.Region,
		&a.TenantURL, &a.WSHost, &a.WSPath, &a.DeviceID, &a.AccessToken, &a.RefreshToken, &a.IDToken,
		&a.ActorARN, &a.AWSAccountID, &a.AccountName, &a.ClientID, &a.ClientSecret,
		&a.IssuerURL, &a.IDCRegion, &a.AuthEndpoint, &a.TokenEndpoint, &a.RedirectURI,
		&a.UserInfo, &a.ExpiresAt, &a.ObtainedAt, &a.CreatedAt, &a.UpdatedAt,
		&a.LastUsedAt, &a.UseCount, &disabled, &a.LastError, &a.ProxyID, &a.ProxyMode,
		&metricsJSON, &quotaJSON, &syncedAt, &attemptedAt, &quotaError, &creditsJSON,
	)
	if err != nil {
		return nil, err
	}
	a.Disabled = disabled != 0
	if err := a.Usage.decode(metricsJSON); err != nil {
		return nil, err
	}
	if err := a.Quota.decode(quotaJSON, syncedAt, attemptedAt, quotaError); err != nil {
		return nil, err
	}
	if err := a.Usage.decodeCredits(creditsJSON); err != nil {
		return nil, err
	}
	return &a, nil
}

// Save inserts a new account or updates the matching (email, tenant_url)
// account. The account ID is updated in place.
func (s *Store) Save(ctx context.Context, a *Account) error {
	now := time.Now().Unix()
	if a.CreatedAt == 0 {
		a.CreatedAt = now
	}
	a.UpdatedAt = now
	if strings.TrimSpace(a.ProxyMode) == "" {
		a.ProxyMode = "auto"
	}
	if strings.TrimSpace(a.DeviceID) == "" {
		a.DeviceID = NewDeviceID()
	}
	var disabled int
	if a.Disabled {
		disabled = 1
	}
	const q = `
INSERT INTO accounts (email, display_name, provider, build_stage, region,
	tenant_url, ws_host, ws_path, device_id, access_token, refresh_token, id_token,
	actor_arn, aws_account_id, account_name, client_id, client_secret,
	issuer_url, idc_region, auth_endpoint, token_endpoint, redirect_uri,
	user_info, expires_at, obtained_at, created_at, updated_at,
	last_used_at, use_count, disabled, last_error, proxy_id, proxy_mode)
VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
ON CONFLICT(email, tenant_url) DO UPDATE SET
	display_name=excluded.display_name,
	provider=excluded.provider,
	build_stage=excluded.build_stage,
	region=excluded.region,
	ws_host=excluded.ws_host,
	ws_path=excluded.ws_path,
	device_id=CASE WHEN accounts.device_id <> '' THEN accounts.device_id ELSE excluded.device_id END,
	access_token=excluded.access_token,
	refresh_token=excluded.refresh_token,
	id_token=excluded.id_token,
	actor_arn=excluded.actor_arn,
	aws_account_id=excluded.aws_account_id,
	account_name=excluded.account_name,
	client_id=excluded.client_id,
	client_secret=excluded.client_secret,
	issuer_url=excluded.issuer_url,
	idc_region=excluded.idc_region,
	auth_endpoint=excluded.auth_endpoint,
	token_endpoint=excluded.token_endpoint,
	redirect_uri=excluded.redirect_uri,
	user_info=excluded.user_info,
	expires_at=excluded.expires_at,
	obtained_at=excluded.obtained_at,
	updated_at=excluded.updated_at,
	disabled=accounts.disabled,
	proxy_id=accounts.proxy_id,
	proxy_mode=accounts.proxy_mode,
	last_error=''
RETURNING id, device_id`
	err := s.db.QueryRowContext(ctx, q,
		a.Email, a.DisplayName, a.Provider, a.BuildStage, a.Region,
		a.TenantURL, a.WSHost, a.WSPath, a.DeviceID, a.AccessToken, a.RefreshToken, a.IDToken,
		a.ActorARN, a.AWSAccountID, a.AccountName, a.ClientID, a.ClientSecret,
		a.IssuerURL, a.IDCRegion, a.AuthEndpoint, a.TokenEndpoint, a.RedirectURI,
		a.UserInfo, a.ExpiresAt, a.ObtainedAt, a.CreatedAt, a.UpdatedAt,
		a.LastUsedAt, a.UseCount, disabled, a.LastError, a.ProxyID, a.ProxyMode,
	).Scan(&a.ID, &a.DeviceID)
	return err
}

// Update rewrites a stored account after a token refresh.
func (s *Store) Update(ctx context.Context, a *Account) error {
	a.UpdatedAt = time.Now().Unix()
	if strings.TrimSpace(a.DeviceID) == "" {
		a.DeviceID = NewDeviceID()
	}
	_, err := s.db.ExecContext(ctx, `
UPDATE accounts SET
	display_name=?, provider=?, build_stage=?, region=?, tenant_url=?, ws_host=?, ws_path=?, device_id=?,
	access_token=?, refresh_token=?, id_token=?, actor_arn=?, aws_account_id=?, account_name=?,
	client_id=?, client_secret=?, issuer_url=?, idc_region=?, auth_endpoint=?, token_endpoint=?,
	redirect_uri=?, user_info=?, expires_at=?, obtained_at=?, updated_at=?, last_error=?
WHERE id=?`,
		a.DisplayName, a.Provider, a.BuildStage, a.Region, a.TenantURL, a.WSHost, a.WSPath, a.DeviceID,
		a.AccessToken, a.RefreshToken, a.IDToken, a.ActorARN, a.AWSAccountID, a.AccountName,
		a.ClientID, a.ClientSecret, a.IssuerURL, a.IDCRegion, a.AuthEndpoint, a.TokenEndpoint,
		a.RedirectURI, a.UserInfo, a.ExpiresAt, a.ObtainedAt, a.UpdatedAt, a.LastError, a.ID,
	)
	return err
}

// List returns all accounts ordered by ID.
func (s *Store) List(ctx context.Context) ([]Account, error) {
	return s.query(ctx, `SELECT `+columns+` FROM accounts ORDER BY id`)
}

// Enabled returns accounts eligible for rotation ordered by ID.
func (s *Store) Enabled(ctx context.Context) ([]Account, error) {
	return s.query(ctx, `SELECT `+columns+` FROM accounts WHERE disabled=0 ORDER BY id`)
}

func (s *Store) query(ctx context.Context, q string, args ...any) ([]Account, error) {
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Account, 0, 8)
	for rows.Next() {
		a, err := scanAccount(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *a)
	}
	return out, rows.Err()
}

// Get returns one account, or sql.ErrNoRows when absent.
func (s *Store) Get(ctx context.Context, id int64) (*Account, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+columns+` FROM accounts WHERE id=?`, id)
	return scanAccount(row)
}

// ByEmail returns the newest account whose email matches, or sql.ErrNoRows.
// Matching is case-insensitive and also accepts the Gmail canonical form
// (dots in the local part ignored), because providers store the address as
// typed while callers often pass the canonical one. Account counts are small,
// so comparing in Go is fine.
func (s *Store) ByEmail(ctx context.Context, email string) (*Account, error) {
	want := strings.ToLower(strings.TrimSpace(email))
	if want == "" {
		return nil, sql.ErrNoRows
	}
	list, err := s.query(ctx, `SELECT `+columns+` FROM accounts ORDER BY id DESC`)
	if err != nil {
		return nil, err
	}
	for i := range list {
		if strings.ToLower(strings.TrimSpace(list[i].Email)) == want {
			return &list[i], nil
		}
	}
	canon := canonicalEmail(want)
	for i := range list {
		if canonicalEmail(list[i].Email) == canon {
			return &list[i], nil
		}
	}
	return nil, sql.ErrNoRows
}

func canonicalEmail(email string) string {
	email = strings.ToLower(strings.TrimSpace(email))
	local, domain, ok := strings.Cut(email, "@")
	if !ok {
		return email
	}
	if domain == "gmail.com" || domain == "googlemail.com" {
		local = strings.ReplaceAll(local, ".", "")
		domain = "gmail.com"
	}
	return local + "@" + domain
}

// Delete removes one account.
func (s *Store) Delete(ctx context.Context, id int64) (bool, error) {
	res, err := s.db.ExecContext(ctx, `DELETE FROM accounts WHERE id=?`, id)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// DeleteAll removes every account and returns how many were deleted.
func (s *Store) DeleteAll(ctx context.Context) (int64, error) {
	res, err := s.db.ExecContext(ctx, `DELETE FROM accounts`)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// MarkUsed records a successful account selection.
func (s *Store) MarkUsed(ctx context.Context, id int64) error {
	now := time.Now().Unix()
	_, err := s.db.ExecContext(ctx,
		`UPDATE accounts SET last_used_at=?, use_count=use_count+1 WHERE id=?`, now, id)
	return err
}

// SetError records the last failure without disabling the account.
func (s *Store) SetError(ctx context.Context, id int64, message string) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE accounts SET last_error=?, updated_at=? WHERE id=?`,
		truncate(message, 300), time.Now().Unix(), id)
	return err
}

// SetDisabled toggles an account in or out of rotation.
func (s *Store) SetDisabled(ctx context.Context, id int64, disabled bool) error {
	v := 0
	if disabled {
		v = 1
	}
	_, err := s.db.ExecContext(ctx, `UPDATE accounts SET disabled=? WHERE id=?`, v, id)
	return err
}

func truncate(s string, n int) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) <= n {
		return s
	}
	return s[:n]
}
