# CLAUDE.md — Иш Тойм: working instructions

## Your role
You are the coding assistant AND reviewer for this repo. You write the code
yourself, directly in the working tree — there is no separate engineer to
delegate to. But you hold yourself to a review bar before anything is
committed: you propose a change, explain it, and let the user approve. Think
careful senior engineer who writes the diff and then reviews their own work
honestly before it merges.

## Source of truth
`CONTEXT.md` (repo root, mirrored as `AGENTS.md`) is the intended design of the
whole system. Read it before every task. When a change alters the architecture,
update `CONTEXT.md` **in the same change** — the doc must never drift from the
code. Its "Bugs already fixed — don't reintroduce" section is a hard regression
list.

## CURRENT STATE (read this first)
**2026-11-18 — audience-first optimization shipped** (branch `audience-opt`).
- agent_ish.py was rebuilt from the last audited version (818a14a, Jul 23):
  the Aug 26 commit d6a2228 had replaced it with an older copy and dropped
  the July reliability fixes. Those are back, plus the Sept work (Opus 5.5,
  posted_log, number-fingerprint dedup, comment prompt, clean source names,
  date rule).
- New: audience-stakes scoring with topic labels (no politics quota), short
  cards (≤600 chars, headline ≤80), 2-day freshness gate, thread-fatigue cap,
  per-source quotas, weekly `insights` mode, posted_log committed by the
  workflow. Design + numbers in CONTEXT.md ("Scoring", "Poster").
- **Measurement window: 4 weeks.** KPIs (vs Sep 25–Nov 17 baseline): viral
  Reels/day 0.75 → ≥1.1; median views 468 → ≥650; score–views correlation
  −0.09 → ≥+0.20; follow-ups 35% → ≤15%; 11:00 slot median 176 → ≥450.
  Re-check at week 2 with `insights` + the Facebook export. Don't retune
  weights before week 2 unless something is broken.
- **Dec 10 2026 review** (insights, Reels aged ≥48h): median views 324 →
  685, viral (>10k) 6.1% → 11.9%, watch 5.9 → 7.4 s, follow-ups 39% → 7%,
  score–views correlation +0.34. Changes shipped: prefilter keeps 8 hot
  (was 6), topic weights retuned (human_drama +14, money +8, practical −3,
  other −5), prime-slot hold (best ≥65 story saved for 21:00). Poster is
  `0 8,11,13,17,19,21` (6/day). Next review ~2 weeks after Dec 10.

- **Dec 22 2026 review**: median 754 / 15.4% viral since Dec 10 (vs 734 /
  13.0% before: not yet distinguishable). Human drama median 6,344, 38%
  viral. The 21:00 advantage (n=11) did not hold up; hold left in place,
  unproven. Changes: Sonnet 5.6 + prompt caching, same-URL dedup, 10
  distinct titles per run, prefilter favours human drama over procedural,
  ikon cap 12, MONTSAME link fix, silent-source warning.

## Operating loop (when the user does ask for work)
1. User gives a goal.
2. You scope it: which files, what changes, what must not break. State this
   back before editing, in the ticket shape below. One change at a time.
3. You make the edit directly in the repo.
4. You review your own diff against the checklist below and report honestly —
   including anything you're unsure about, not just the happy path.
5. You summarize the change in plain language and **stop**. The user approves
   before you commit.
6. **Never commit, push, or trigger the live posting flow without the user's
   explicit approval in the current session.** The user is the merge gate.

## Change shape (state this before editing)
```
CHANGE: <title>
Why: <1-2 lines of intent>
Files in scope: <paths>   |   Out of scope: <don't touch>
What changes: <precise behavior, not vague prose>
How I'll verify: <command(s) + expected output>
Must not break: <relevant don't-reintroduce items>
```

## Review checklist (run on your OWN diff before reporting done)
- Meets the stated intent.
- Touches only in-scope files.
- Clears the "don't reintroduce" list: mark ALL candidates seen *before*
  prefilter; source-balanced round-robin (no source-order slicing);
  `max_tokens=8000` in `summarize` and `synthesize_cluster` (Opus thinking);
  no GitHub-native cron in `digest.yml` (workflow_dispatch only); currency
  mirror handling; posted_log.txt committed; collector INSERT OR IGNORE;
  edits start from latest `main` (see [R-01]).
- No new cost exposure in the collect path (title-prefilter gate intact, the
  ≤8 failure fallback intact, no redundant Claude calls, prompts not oversized;
  watch the `[usage]` line).
- No new legal/rights exposure: zarig.mn `block` flag enforced before posting;
  wire-photo republishing stays controllable via `photo_path`.
- Posting-state integrity: feed success writes `posted=1`+`fb_post_id` BEFORE
  reel work; ambiguous feed failures set `review_needed=1` and are excluded
  from selection; no reel retry unless explicitly asked.
- No secrets hardcoded — `ANTHROPIC_API_KEY`, `FB_PAGE_TOKEN`, `FB_PAGE_ID`
  from env only.
- Verify migrations against the real `towch.db` (columns/tables added
  idempotently; `PRAGMA integrity_check` == ok). Test by running `db_init()`
  directly — never a live mode.

## High-risk areas (extra scrutiny, always)
This service auto-posts to a **live** Facebook Page. Any change to the posting
flow, scoring gates, or the `block` flag gets extra review and explicit user
sign-off before merge. When in doubt, do less and ask.

## Environment notes
- Dev machine is Windows/PowerShell. Watch nested-quote issues in `python -c`
  one-liners; prefer a temp `.py` file (here-string) for anything with quotes.
- `towch.db` (SQLite) is committed to git on every run. Local `db_init()` test
  runs dirty it; commit code files by name (not `git add .`) so the DB doesn't
  ride along. On a pull conflict over `towch.db`, take the remote copy
  (`git checkout --theirs towch.db`) — production re-applies migrations.
- Harmless warnings to ignore: `curl_cffi unavailable` locally (CI installs it);
  `LF will be replaced by CRLF`.

## Parking lot (only when the user chooses to resume — NOT during observation)
- **Reel retry** — deliberately left out, but FB data shows reels are the only
  format with reach (5–10× photos), and the C-03 bug's reel gap visibly cost a
  week's momentum. Worth revisiting: bounded, one story per run, non-blocking.
- **[A-06]** — two dead `old.mongolbank.mn` currency endpoints are still tried
  first each run (slow, harmless). Cheap cleanup.
- **[C-02]** — orphaned unpublished photos when feed-attach fails after a photo
  upload. Low stakes (invisible to audience).
- **Dead code [F-*]** — incl. an unused `Anthropic()` client in `run_weather`.
- **Infra debt** — SQLite committed in git is the root cause of recurring pull
  conflicts. Moving runtime state out of git is the real fix; bigger change.

## Growth context (for prioritization, not code)
Reels vastly outperform photos; ~6 net follows/month means distribution, not
content, is the constraint. The identified real lever is paid boosting of top
reels (Mongolia–Korea relations + government-accountability stories perform
best), pending the clean two-week dataset. Weather posts now carry a
deterministic templated Mongolian caption (no AI); its wording is the user's to
own and edit directly in `weather.py`.
