# Changes on top of qingdeng888/aws-quickwork-2api

Base: `qingdeng888/aws-quickwork-2api` branch `dev` at `36e6371` (2026-12-17),
itself a fork of `jasonxu114514/aws-quickwork-2api` (GPL-3.0). This tree stays
under GPL-3.0.

Branch `feat/merge-fork-fixes` adds three behaviours taken from other
community forks. The code is rewritten in Go here; the ideas and the matched
sentences come from the sources listed.

## 1. Pin a request to one account

Source: `Fluchw/aws-quickwork-2api` (`f50e4c6`, `acf7d75`).

- `X-QuickWork-Account: <email>` or `X-QuickWork-Account-Id: <id>` sends the
  request to that account only.
- Email matching is case-insensitive and accepts the Gmail canonical form
  (dots in the local part ignored).
- Unknown or disabled account: `400`. A cooling account: `429` with
  `Retry-After`. The request never falls back to another account, so a
  gateway in front (for example sub2api, one upstream entry per Quick
  account) keeps control of stickiness and failover.
- If the reused conversation lived on another account, a new thread starts.

## 2. Usage-limit replies become 429 and cool the account down

Source: `httpdone/magpie-aws-quick` (MIT) `isPseudo200UsageLimitText`, and the
periodic recheck idea from `shnguo/magpie-aws-quick`.

- When the whole reply is "You've reached your usage limit. Check your profile
  for details.", or an error frame carries `usage_limit`, the attempt fails
  with `ErrUsageLimit` and the request moves to the next account.
- The exhausted account sits out of rotation for `usage_limit_cooldown`
  (default `15m`, env `USAGE_LIMIT_COOLDOWN`, `0` disables). The cooldown is
  in memory only. The account is never disabled, so it returns by itself and
  is rechecked by real traffic once the window passes.
- When no account is left the caller gets `429 rate_limit_exceeded` with
  `Retry-After`. With client tools the stream has already sent headers, so the
  error arrives in-stream with the `rate_limit_error` type.
- Streaming holds back text while it could still become the sentence, so the
  sentence never reaches the client. A reply that only quotes the sentence is
  passed through unchanged.

## 3. Content rejections return 400 without failover

Source: `arrry-07/magpie-aws-quick` (`2060296`, upstream PR #62).

- `guardrail_blocked` frames, or a reply that is exactly "That content did not
  pass our automated check.", return `400 content_filter`.
- No retry on another account, no `last_error` on the account, no cooldown:
  the rejection is about the request, not the account.

## Tests

`internal/proxy/rejections_test.go` covers failover and cooldown, the
last-account 429, in-stream rate-limit errors with tools, content rejections,
quoted sentences, held-back short replies and all pin-header cases.
