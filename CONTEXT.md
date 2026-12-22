# Иш Тойм — Project Context (for AI coding assistant)

Automated Mongolian news service. Scrapes Mongolian news sites → Claude API filters/scores/summarizes in Mongolian → renders branded PNG cards + vertical video Reels → auto-posts to a Facebook Page. Runs unattended on cron-triggered GitHub Actions. All text output is Mongolian (Cyrillic).

## Environment / deploy
- Repo: `ishmedee/Ish` (private). Dev machine: Windows, `C:\Users\sahme\ish\`.
- Deploy: edit files → `git add . && git commit -m "..." && git pull --rebase --autostash && git push`.
- CI: GitHub Actions workflow `.github/workflows/digest.yml` (installs deps incl. `ffmpeg`, `curl_cffi`; runs one mode).
- Scheduler: **cron-job.org only** (GitHub's native cron never fires reliably for this private repo). Each job POSTs to the workflow_dispatch endpoint with `{"ref":"main","inputs":{"mode":"<mode>"}}`.
- Secrets (GitHub Actions env): `ANTHROPIC_API_KEY`, `FB_PAGE_TOKEN` (permanent, never-expiring page token), `FB_PAGE_ID`. Never hardcode.
- Meta app "Ish Poster" is in **Live mode** (required for API posts to be publicly visible; Development mode restricted their audience). Privacy policy at `privacy.html` hosted via GitHub Pages was required to go Live.
- Claude model string: `claude-sonnet-5-6` since Dec 22 2026 (was Opus 5.5; half the price). Thinking always on → every `max_tokens` is a generous ceiling. Effort is explicit: `EFFORT_WRITE` medium (prefilter, summaries), `EFFORT_CHECK` low (dedup, grouping, shortening). `[usage]` prints tokens, cache use and est. cost per run.

## Files
- `agent_ish.py` — main (~2400 lines). All modes + scraping + scoring + dedup + FB posting + insights + proxy infra.
- `posted_log.txt` — append-only `url<TAB>title<TAB>date` record of successful feed posts; committed every run by digest.yml; the poster's durable repost guard.
- `card.py` — PNG card renderers, 1080×1350. `make_card` (news), `make_weather_card`, `make_currency_card`. Uses Pillow. Handles Mongolian font detection.
- `reel.py` — `make_reel(card_path,...)`: card→10s vertical 1080×1920 MP4 (subtle zoom + music bed) via ffmpeg.
- `weather.py` — Open-Meteo fetch + `make_weather_post`.
- `currency.py` — Mongolbank rates fetch + `make_currency_post`.
- `digest.yml` — GitHub Actions workflow.
- `privacy.html` — bilingual privacy policy (GitHub Pages).
- DB: `towch.db` (SQLite), committed back to repo every run.

## Modes (CLI arg to agent_ish.py; dispatched in `main()`)
- `collect` → `run_collector()`
- `post` → `run_poster()`
- `weather` → `run_weather()`
- `currency` → `run_currency()`
- `insights` → `run_insights()` (weekly; reads Reel plays + avg watch time from the Graph API into `views`/`avg_watch_s`; prints hit rate by topic / score band / card length). Needs `read_insights` + `pages_manage_engagement` on the page token.

## Current schedule (cron-job.org, Asia/Ulaanbaatar) — overlapping runs are serialized by the **[C-04] `ish-digest` workflow concurrency group** (`cancel-in-progress: false`), so they queue instead of colliding
| Job | Cron | Times |
|-----|------|-------|
| Weather | `45 6 * * *` | 06:45 daily |
| Currency | `50 6 * * 1-5` | 06:50 weekdays (rates don't change weekends) |
| Collector | `15 10,16 * * *` | 10:15, 16:15 daily (was 11:30/16:30; moved so the 11:00 slot gets same-day news) |
| Poster | `0 8,11,13,17,19,21 * * *` | 6 slots/day (15:00 dropped Nov 24: it ran between collections and got the weakest stories, median 33) |
| Insights | `5 9 * * 1` | Mondays 09:05 |

## Operating strategy (current — audience-first since 2026-11-18)
- **6 posts/day**, every post also gets a **Reel** (~12 FB actions/day, under the spam limit hit at ~64/day).
- **Prime-slot hold**: 21:00 is the strongest slot (median 2,843 vs 382–1,247, Nov 24–Dec 5). At 17:00 and 19:00 the single best pending story is held for 21:00 if it scores ≥65 and another eligible story exists (`PRIME_HOUR`, `PRIME_HOLD_HOURS`, `PRIME_HOLD_SCORE`).
- **Collect 2×/day** (10:15, 16:15), 7 days/week.
- **Editorial goal: maximum reach, follows and interactions** — no politics quota. Selection follows what the page's audience responded to in the Aug 27–Nov 17 2026 Facebook data (523 Reels): human drama, confrontation/scandal, smuggling/fraud and personal-money stories win; procedural politics and court-date stories lose. Foreign news dropped unless directly Mongolia-related.
- **Fresh only**: stories older than 2 days are never posted. **Thread fatigue cap**: ≤2 posts per running story in 4 days unless a breakout (score ≥75). **Short cards**: ≤600 chars, headline ≤80.

## Key constants (agent_ish.py)
- `MODEL = "claude-sonnet-5-6"`
- `MAX_PER_SOURCE = 6` default; `SOURCE_MAX` per-source overrides (ikon 12, zarig/eguur 8, MONTSAME 15, tovch 3/3) via `source_cap(src)`; total capped at `MAX_CANDIDATES = 60` by round-robin
- `MAX_ARTICLES_PER_RUN = 12` (legacy, unused)
- `MIN_ARTICLE_CHARS = 400` (skip stubs)
- `MAX_FETCH_ATTEMPTS = 3`; `FETCH_RETRY_MAX_AGE_DAYS = 2` (bounded cross-run retry for transient article-fetch failures)
- `MAX_IMAGE_BYTES = 10MB`; `MAX_IMAGE_REDIRECTS = 3`; `MAX_IMAGE_PIXELS = 40M` (article-image SSRF/resource guards)
- `FIRST_COLLECTION_HOUR = 11` (slots before 11:00 draw on the prior day's batch); `MORNING_FRESH_HOUR = 9` (legacy, unused)
- `MAX_QUEUE_AGE_DAYS = 5` (housekeeping delete of stale unposted rows); `MAX_POST_AGE_DAYS = 2` (freshness gate in `pick_story_to_post`)
- `THREAD_WINDOW_DAYS = 4`, `THREAD_MAX_POSTS = 2`, `THREAD_BREAKOUT_SCORE = 75`
- `PRIME_HOUR = 21`, `PRIME_HOLD_HOURS = (17, 19)`, `PRIME_HOLD_SCORE = 65`
- `PREFILTER_KEEP = 10`, `PREFILTER_FILLER_UNTIL = 8` (weak titles only top up to 8); `SOURCE_SILENT_DAYS = 2`
- `TITLE_MAX_CHARS = 80`, `BULLET_MAX_CHARS = 110`, `WHY_MAX_CHARS = 120`, `CARD_MAX_CHARS = 600`
- `TOPIC_ADJ` (see Scoring), `HEADLINE_BONUS = 5` + `HEADLINE_BONUS_RE`
- `COMMENT_PROMPT_MIN_SCORE = 55`, `COMMENT_PROMPT_SKIP_TOPICS = {"human_drama"}`
- `POST_REELS = env POST_REELS == "1"`
- `CATEGORIES = ["Улс төр","Эдийн засаг","Нийгэм","Технологи","Спорт","Дэлхий"]`

## SQLite schema — table `digests`
Columns: `url` (PK), `source`, `category`, `title`, `bullets` (JSON array), `why`, `orig_min`, `published`, `run_at`, `sources` (JSON), `source_count` (int), `all_urls` (JSON), `posted` (0/1), `collected_date` (YYYY-MM-DD), `card_path`, `posted_at`, `interest_score` (int), `full_text` (elaborated caption), `image_url` (article og:image), `fb_post_id` (confirmed FB feed object id), `reel_posted` (0/1; 1 only after Reel upload confirms), `review_needed` (0/1; 1 = ambiguous feed outcome, quarantined from reposting), `hashtags` (JSON array of ≤3 article-specific hashtag tokens, stored WITHOUT the leading `#`; sanitized at collect time), `topic` (audience topic label), `card_chars` (title+bullets+why length), `reel_video_id`, `views` + `avg_watch_s` + `insights_at` (filled by `insights` mode). `posted`: 0 = pending, 1 = posted, 2 = skipped by the poster's already-covered guard.
Also table `seen(url)` for dedup of already-processed URLs, plus `fetch_attempts(url PK, attempts, first_seen)` for bounded cross-run retry state after transient article-fetch failures. Tables are created idempotently and `digests` columns are added via the migration loop in `db_init()`.

## Collector pipeline (`run_collector`)
1. `collect_candidates(con)` → all sources → list of `(src_dict, title, url)`, capped at 40 by source-balanced round-robin (one candidate per source per round).
2. **mark ALL candidates seen BEFORE prefilter** (critical: else rejected titles return every run, waste tokens, block per-source quota).
3. `prefilter_titles(client, candidates, covered=recent_covered_titles(con))` → ONE batch Claude call rating each title 0–100 for audience pull (reach/shares/comments/follows). The prompt also lists the last ≤30 queued/posted titles (3 days): a title that only re-reports one of them (same event, same facts) scores 0–5 and never reaches the summary call; a genuine new development is scored normally. Filler slots exclude 0–5. Thread cap stays at 2 posts/story — the user decided 3 is too many. Keeps the **top 10 titles scoring ≥30**; 6–29 only top up to 8. Scores come back as a JSON object keyed by title number (a bare array once came back one item long and voided the run). Returns `(src,title,url,pol_guess)` tuples. On parse error, wrong-length output, or any prefilter exception, the deterministic fallback keeps a source-balanced ≤8 candidates instead of all 40. (This is the main cost gate.)
4. For survivors: `fetch_article_text(url, selector, use_proxy)` → returns `(text, image_url)` where image_url is og:image/twitter:image. Transient fetch failures (exception, empty text, or `<MIN_ARTICLE_CHARS`) use `fetch_attempts` for bounded cross-run retry: maximum 3 attempts or 2 days from the first failure. Only failed survivors are temporarily removed from `seen`; rejected prefilter titles remain seen.
5. `cluster_candidates` groups same-event articles; `synthesize_cluster` merges multi-source into one summary.
6. `summarize` (single) or synth (multi) → JSON via `_parse_json_lenient`. Both share `OUTPUT_SCHEMA` + `SCORING_RULES` (formatted into the cached system block by `_system_blocks()`, incl. today's date rule). Fields: `title (≤80), category, bullets[3] (≤110 each), why (≤120), full_text, hashtags[3], newsworthy, topic, felt_stakes, conflict, novelty (0-100), mongolia_related(bool), block(bool)`. **max_tokens=8000** (Opus thinking counts against it; was 2200 on Sonnet). `hashtags` = 3 story-specific Mongolian tags (no `#`, no spaces); sanitized by `_clean_hashtags` at collect time and stored in the `hashtags` column.
7. Filters: skip not-newsworthy, skip `block`.
8. `enforce_card_length`: if the card exceeds 600 chars or the title 80, drop the 3rd bullet if that fixes it, else ONE small Claude call to tighten (falls back to the trimmed version). Runs before dedup so dedup sees the stored title.
9. `is_duplicate_of_recent` cross-run dedup (see below). Then skip foreign not `mongolia_related`.
10. `compute_interest` → score + topic; `INSERT OR IGNORE` into `digests` with `posted=0`, `image_url`, `full_text`, `interest_score`, `topic`, `card_chars`, `collected_date=today`.
11. `write_json(con)` dumps digest.json (incl. `fullText`, `interestScore`, `posted`, `topic`; sorted by score); DB committed by workflow.

## Scoring (audience-stakes, since 2026-11-18)
Why: the old blend (political/emotional/importance + economy boost) turned anti-predictive in Oct–Nov 2026 — Spearman(score, views) −0.09; 80+ scores had the worst median (220) and a 4% hit rate.

Prefilter (title-only): HIGH 70-100 = human drama (missing/death/accident/child/elderly safety), named officials exposed/accused/sharp disputes/public anger/new arrests, smuggling/big fraud/theft, wallet-impact decisions (pension, salary, benefits, tax, prices, tariffs, fuel, loans). MID 40-65 = practical new rules/schedules ("from date X"), pressing social issues, human-interest, big Mongolian sports wins. LOW 0-25 = meetings, hearings, visits, MoUs, plans, statistics, ceremonies, awards; court dates/postponements/detention extensions of public figures; PR, ads; foreign news unrelated to Mongolia.

Interest score (`compute_interest`):
```
interest = clamp(round(0.45*felt_stakes + 0.35*conflict + 0.20*novelty)
                 + TOPIC_ADJ[topic] + (5 if HEADLINE_BONUS_RE matches title) + (3 if multi-source), 0, 100)
TOPIC_ADJ = human_drama +14, confrontation +8, fraud +8, money +8, practical -3, other -5, procedural -10, courts -15
(Dec 10 2026 retune from 109 Reels: human drama 36% viral, money 25%, confrontation 9%, practical 7%, other 0%; was +10/+8/+8/+6/0/0/-10/-15. The practical definition now says disaster-level warnings and household-wide fuel/heating rules = high felt_stakes, routine schedules = low.)
```
Hit rates behind the adjustments (Reels >10k views, Aug 27–Nov 17): human drama 27%, confrontation 22%, fraud 20%, money 18%, practical 13%, other 9%, procedural 5%, courts 3%. Headline bonus words (pension/elderly/children/"эхлэн"): 39% hit vs 11%. Re-check monthly with `insights`.

`MODEL_SCORE_OFFSET = -6`: Sonnet 5.6 scored 14 identical articles 6.2 points above Opus 5.5, so scores are shifted back to keep all cut-offs comparable. Re-measure when MODEL changes. The prompt also bans phrases about "the article" and requires the hook (names, company, province, accusation) in the headline.

## Cross-run dedup (`is_duplicate_of_recent`) — 3 tiers, cost-minimizing
- Free `_title_similarity` (Jaccard word-overlap, words ≥4 chars).
- `≥0.60` → duplicate (free). `<0.12` → unique (free, common case). `0.12–0.60` → one short Claude call comparing the new story (title + bullets) against the top ~6 similar recent stories (title + stored bullets, each capped 300 chars). "Same event" explicitly includes rewordings / different emphasised numbers / updated tallies of one incident; genuinely new developments are allowed through. Floor is 0.12 (was 0.18) because AI-retitling + Mongolian suffix morphology push real same-event rewordings down to ~0.15 Jaccard.
- **Number fingerprint** (free, before the similarity tiers): ≥2 shared distinctive numbers (decimals or 3+ digits, excluding years 1990–2035 and round x00) = same event.
- Compares against last ~80 stories from past 3 days (queued or posted). On error → allow through (safe: rare dup > lost story).

## Poster (`run_poster` + `pick_story_to_post`)
- `sync_posted_flags_from_log` re-applies posted=1 from `posted_log.txt` (binary DB merges can lose flags).
- `pick_story_to_post(con, now, exclude)`: highest `interest_score` among `posted=0`, `review_needed=0`, `collected_date >= today-2` (MAX_POST_AGE_DAYS). Ordering: `interest_score DESC, source_count DESC, collected_date DESC` (economy tie-break removed). `now.hour < FIRST_COLLECTION_HOUR(11)` → prior day first; else today, fallback recent leftovers only if today empty.
- Guards (up to 10 picks per run): (a) `looks_already_posted` (title vs posted_log, 7 days) or `matches_recent_post_numbers` → `posted=2`; (b) thread cap: `thread_post_count` ≥ 2 in 4 days (same named person + a 6-letter stem, or 2 shared 6-letter stems; backtest: 1st/2nd posts hit 13–15%, 3rd+ 4–5%) and score < 75 → skipped this run, left pending.
- Regenerate card ON poster machine (collector cards don't survive across runners — collector-side render was REMOVED as dead work).
- If `image_url`: `download_article_image` uses plain `requests` (not curl_cffi), requires HTTP(S) resolving only to public IPs, and revalidates every manual redirect. It requires `image/*`, streams with a 10MB cap, rejects over 40MP, and keeps the existing openable/≥400×250/≥8KB gates. Any rejection returns `None`, so the card and post continue without a photo; accepted photos become the **full-card darkened background** (blend 0.62, light text palette, NO photo credit line — source is in footer).
- `post_one_to_facebook` (2-step: upload photo published=false → attach to /feed with caption).
- On confirmed feed success, `run_poster` commits `posted=1`, `posted_at`, and `fb_post_id` **before** any Reel work, then appends to `posted_log.txt`.
- Reel state is separate: `make_reel` + `post_reel_to_facebook` gets one attempt only; confirmation sets `reel_posted=1` and stores `reel_video_id`, while failure leaves `reel_posted=0` without raising or retrying.
- Ambiguous feed failures (timeout, lost connection after send, or 2xx without an id) leave `posted=0`, set `review_needed=1`, and are excluded by `pick_story_to_post`. Clean failures leave `review_needed=0` and stay queued for safe retry.
- `build_caption`: title + `full_text` (2-3 paragraphs) + bullets + "💡 Яагаад чухал вэ? {why}" + optional "💬" comment prompt (fixed human-written wording; score ≥55, never on human_drama) + clean source names (`clean_source_names` strips -pol/-soc/-eco) + link + hashtag line. Falls back to bullets-only if no full_text (old queued items). Shared by feed posts AND reels, so both get identical text/hashtags.
- **Hashtags** (`_compose_hashtag_line`): exactly **3 fixed + up to 3 article-specific = 6**, deduped. Fixed = `FIXED_HASHTAGS` (editorial constant, currently `#ИшТойм #Монгол #мэдээ`). Article tags come from the row's `hashtags`; if empty (old items or AI gave none) they fall back to `CATEGORY_HASHTAGS[category]`. Tokens are sanitized (`_sanitize_hashtag`: strip `#`, remove spaces/punctuation, word-chars only, drop leading-digit/too-short/long). `CATEGORY_HASHTAGS` fallbacks are kept distinct from the fixed tags so dedup never drops the line below 6.

## Sources (10 active; list of dicts in agent_ish.py SOURCES)
Each dict: `name`, one of `rss` or `listing`, `link_pattern` (regex), `base_url`, `article_selector` (comma-sep CSS fallback chain), optional `use_proxy`.
- ikon.mn (RSS), MONTSAME (RSS `/mn/rss.xml` since Dec 22 2026; category pages are script-only shells), tovch.mn ×2 (/politics,/society; pattern `/n/[a-z0-9]+`), eguur.mn ×2 (WP category URLs, pattern `eguur\.mn/\d{5,}/`), **zarig.mn ×2** (/politics,/society; pattern `zarig\.mn/(?!busad$|live$)[a-z0-9]{3,5}$`).
- BENCHED (commented out): gogo.mn, news.mn — IP/DNS-blocked from GitHub even via curl_cffi + free proxies. `use_proxy` infra + `fetch_via_proxy`/`get_proxy_pool` remain in code (proxyscrape jsdelivr JSON list).

## Anti-blocking
- `fetch_html(url, timeout, use_proxy)`: uses **curl_cffi** `impersonate="chrome"` (TLS fingerprint — recovered eguur.mn) with full browser headers; falls back to plain `requests` if curl_cffi missing/errors. If `use_proxy`, tries free proxies first.
- RSS fetch also routed through `fetch_html` (some feeds block plain feedparser).

## Weather (`weather.py`, mode `weather`)
- `fetch_forecast()`: Open-Meteo `api.open-meteo.com/v1/forecast`, UB lat 47.92/lon 106.92, daily tmax/tmin/precip/weathercode/windmax, tz Asia/Ulaanbaatar. Free, no key.
- `_condition(code,tmax)` maps WMO code → (label, bg_key ∈ clear/clouds/rain/snow/fog/storm/cold). `_bg_for` looks in `assets/weather/{key}.jpg` (user-supplied; solid brand-blue fallback).
- `make_weather_post` returns `(card_path, caption)` — the card plus a deterministic template containing a morning greeting, forecast date, Mongolian weekday, condition, and max/min temperatures. **NO Claude call**; the old AI-written advice remains removed because of recurring Mongolian grammar errors + cost. `write_advice` stays deleted.
- Posted via `_post_card_with_caption(card_path, caption, ...)`.

## Currency (`currency.py`, mode `currency`)
- Source ladder (`RATE_URLS`, actual order): two **old.mongolbank.mn** HTML endpoints first (DNS currently dead), then **monxansh.appspot.com/xansh.json?currency=USD|EUR|CNY|RUB|JPY|KRW** (community JSON mirror — primary working source), then new mongolbank.mn (JS-rendered, usually empty).
- `fetch_rates()`: tries each URL, handles BOTH JSON (`_extract_from_json` walks arbitrary structure) and HTML (`_extract_from_text` regex code+number). Every value **range-checked** per currency (USD 2500-6000, EUR 2800-7000, CNY 350-900, RUB 15-80, JPY 12-45, KRW 1.2-5.0). If <3 parse → **return None, refuse to post** (never post wrong rates).
- Currencies: USD,EUR,CNY,RUB,JPY,KRW. No Claude call (free).
- Dependency risk: monxansh is 3rd-party; if down, currency silently skips.

## Cards (`card.py`)
- Wordmark on ALL cards: **"Иш Тойм"** (was "Иш").
- `make_card(d, out_dir, filename, photo_path)`: if `photo_path` valid → full-card darkened bg + light palette; else classic paper card w/ category color rail. Has auto-shrink ladder (6 steps) so text never overflows footer.
- `make_weather_card(w, bg_image, ...)`, `make_currency_card(d, ...)`.
- Font: detects a Mongolian-capable font (`_supports_mongolian`); DejaVu lacks emoji glyphs so NO emoji on cards (use text labels).

## JSON parsing (`_parse_json_lenient`)
Repairs truncation: strips ```json fences; if invalid, trims to last `}`; else closes open quote + open `[` + open `{` and retries. Handles mid-`full_text` and mid-`bullets`-array truncation. Needed because long full_text can approach max_tokens.

## Bugs already fixed (don't reintroduce)
- **mark_seen**: must mark ALL candidates seen BEFORE prefilter, not after (else infinite re-processing).
- **[B-02] Source-order cap regression re-fixed**: never slice candidates in source order before scoring. Keep the 40-title prefilter budget source-balanced by round-robin so every source is represented before earlier sources receive another slot.
- **max_tokens too low** (900/1000) truncated JSON → lost stories. Now 8000 in both `summarize` and `synthesize_cluster` (Opus thinking).
- **[R-01] Stale-base regression (2026-08-26)**: commit d6a2228 replaced agent_ish.py with an older copy and silently dropped the July audit fixes (feed/reel state, SSRF guard, fetch retry, prefilter fallback cap, hashtags, dedup fixes). Restored 2026-11-18. Always start edits from the latest `main`, never from a local/older copy; check `git diff` size before committing.
- **Same article counted twice (fixed Dec 22 2026)**: outlets list one article in both -pol and -soc sections. 91 of 93 "multi-source" stories were one URL twice: it used 2 of 10 prefilter places, was sent to Claude twice and earned the +3 multi-source bonus. `collect_candidates` now passes `taken` URLs between sections; the bonus counts distinct outlets only.
- **Silent source (fixed Dec 22 2026)**: MONTSAME rebuilt its site and gave "0 new" from Nov 16 (list pages became script-only; fixed by using its RSS feed). `warn_silent_sources` now prints a `::warning::` after 2 empty days.
- **Supply must be counted from run logs, not the DB**: unposted rows are deleted after 5 days, so DB counts understate it.
- **posted_log.txt not committed**: digest.yml must `git add -f posted_log.txt` (if present) or the repost guard starts empty every run.
- **Collector INSERT must be OR IGNORE** (REPLACE resets posted=0 → reposts).
- **[B-04] Stray GitHub schedule regression re-fixed**: `workflow_dispatch` is the only trigger; the rogue native cron was removed.
- **[E-02] Workflow mode-input shell injection**: bind dispatch input through quoted `$MODE` and allowlist only `collect|post|weather|currency|insights` before invoking Python.
- **Collector card render** removed (poster always regenerates; was dead work).
- **Currency**: old.mongolbank.mn dead → use monxansh mirror.
- **Rewording dedup miss**: the dedup free-exit floor must stay ≤0.12 and the Stage-2 AI check must include bullets (both sides) with the "rewordings/updated tallies = same event" prompt — titles-only + 0.18 floor let the same event post 2-3× (e.g. 2026-07-20 Naadam casualty roundup posted 3× in one day). The ≥0.60 auto-dup gate must NOT be lowered (Trump/Macron greeting pair sits at 0.56 and is genuinely distinct).

## Cost (per collect run, history): 38¢ → 31¢ (cheap dedup) → 21¢ (title prefilter) → Opus 5.5 since Sept 2026 (actual per-run cost printed by the `[usage]` line; the Nov 2026 audience prompt + rare card-shorten call add roughly 1–2¢). Quota (8 hot + 2 filler since Dec 10 2026, ~+$5–6/month vs 6+2) + 2×/day keeps it bounded. Weather & currency = $0 (no AI). Prompt caching ON since Dec 22 2026: role + schema + scoring rules live in one cached system block (`_system_blocks()`); never put per-story text there.

## Known harmless git warnings (Windows)
- `cd ish\ish` error (already in folder — skip redundant cd).
- `LF will be replaced by CRLF` (line endings — ignore).
- `.git/objects/pack ... Unlink failed. try again? (y/n)` → answer `n`, push still succeeds. Prevent: close File Explorer on folder / run `git gc`. Success line: `xxxxxxx..yyyyyyy  main -> main`.

## Standing risks / advisories
- **zarig.mn**: investigative outlet, editor faced multiple defamation charges + past regulatory blocking. Automated republishing concentrates legal exposure. Safety-floor `block` flag is the mitigation. Added knowingly.
- **Article photos**: every card republishes source's photo (often wire-agency: Reuters/AFP/Getty). Copyright/rights-claim exposure on FB. Disable instantly by not passing `photo_path`. Watch FB notifications.
- **AI Mongolian grammar**: occasional slips in captions (why weather advice was dropped). Operator reviews and catches these.

## Deferred / TODO
- 6 commercial-bank rates (Golomt/TDB/Xac/State/Khan) — fragile per-bank scrapers, deferred; only Mongolbank live.
- Re-enable gogo.mn/news.mn with residential proxy or headless browser.
- Website ish.mn (domain owned, hosting deferred).
- Growth: ad boosting, follower building.
- Watch: first real photo-card look (raise darken 0.62→0.70 if text contrast poor); weekend evening-slot supply (loosen keep quota 6→8 if short).
