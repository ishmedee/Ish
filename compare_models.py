"""TEST BRANCH ONLY: Opus 5.5 vs Sonnet 5.6 on the same articles. No posting."""
import json, sqlite3, time
import agent_ish as A
OPUS, SONNET = "claude-opus-5-5", "claude-sonnet-5-6"
PRICE = {OPUS: (4, 20, 5, .2), SONNET: (2, 10, 2.5, .1)}

def cost(m, u):
    p = PRICE[m]
    return (u["in"]*p[0] + u["out"]*p[1] + u["cw"]*p[2] + u["cr"]*p[3]) / 1e6

def diag():
    import re
    from collections import Counter
    for u in ("https://montsame.mn/mn/more/8", "https://montsame.mn/mn/more/18", "https://montsame.mn/mn", "https://montsame.mn/mn/rss", "https://montsame.mn/sitemap.xml", "https://montsame.mn/robots.txt"):
        try:
            r = A.fetch_html(u); b = r.text
            h = re.findall(r'href="([^"]+)"', b)
            print("DIAG " + json.dumps({"u": u, "st": r.status_code, "final": str(getattr(r, "url", "")), "ct": r.headers.get("content-type"), "len": len(b), "pat": Counter(re.sub(r"[^/]+$", "*", x) for x in h).most_common(25), "article_in_body": len(re.findall(r"/article/", b)), "sample": h[:60], "scripts": re.findall(r'src="([^"]+)"', b)[:12], "api": sorted(set(re.findall(r'https?://[a-z0-9.-]*(?:api|cms|graphql)[^"\\\\ ]{0,80}', b)))[:10], "head": b[:500], "around": [b[m.start()-200:m.end()+200] for m in list(re.finditer(r"/article/|slug|datePublished", b))[:3]]}, ensure_ascii=False))
        except Exception as e: print("DIAG_FAIL", u, repr(e)[:300])

def run():
    con = A.db_init()
    c = A.collect_candidates(con)
    src = [x for x in A.SOURCES if x["name"] == "MONTSAME"][0]
    f = A.feedparser.parse(A.fetch_html(src["rss"]).content)
    print("DIAG", len(f.entries), json.dumps([[e.get("title"), e.get("link"), e.get("published"), [t.get("term") for t in e.get("tags", [])]] for e in f.entries[:20]], ensure_ascii=False))
    for s_, t, u in [x for x in c if x[0]["name"] == "MONTSAME"][:4]:
        r = A.fetch_html(u); soup = A.BeautifulSoup(r.text, "html.parser")
        txt, img = A.fetch_article_text(u, s_["article_selector"])
        print("DIAG", json.dumps({"t": t, "u": u, "len": len(txt), "img": img, "text": txt[:1500], "tail": txt[-500:], "sel": {q: len(soup.select(q)) for q in ("div.article-content", "div.content", "article", "main", "[class*=prose]", "[class*=content]")}, "cls": [" ".join(x.get("class", []))[:90] for x in soup.select("main div")[:40]]}, ensure_ascii=False))
    return
    diag()
    con = A.db_init()
    cands = A.collect_candidates(con)
    client = A.Anthropic(); A._install_usage_tracker(client)
    def use(m):
        A.MODEL = m
        for k in A._USAGE: A._USAGE[k] = 0
    covered = A.recent_covered_titles(con)
    for m in (OPUS, SONNET):
        use(m)
        kept = A.prefilter_titles(client, cands, covered=covered) if cands else []
        print("CMP_PRE " + json.dumps({"m": m, "cost": cost(m, A._USAGE), "kept": [[s["name"], t, x] for s, t, u, x in kept]}, ensure_ascii=False))
    for s, t, u in [c for c in cands if "MONTSAME" in c[0]["name"]][:2]:
        try:
            txt, img = A.fetch_article_text(u, s["article_selector"])
            print("CMP_MONT " + json.dumps({"t": t, "u": u, "len": len(txt), "img": bool(img), "head": txt[:300]}, ensure_ascii=False))
        except Exception as e: print("CMP_MONT fail", u, e)
    sel = {s["name"]: s["article_selector"] for s in A.SOURCES}
    rows, seen = [], {}
    for r in con.execute("SELECT url,source,topic FROM digests WHERE collected_date>='2026-12-10' AND posted=1 ORDER BY views DESC NULLS LAST, run_at DESC"):
        if seen.get(r[2], 0) < 3 and len(rows) < 14: rows.append(r); seen[r[2]] = seen.get(r[2], 0) + 1
    arts = []
    for url, src, _ in rows:
        try:
            txt, _i = A.fetch_article_text(url, sel.get(src, "article"))
            if len(txt) >= A.MIN_ARTICLE_CHARS: arts.append((src, url, txt))
        except Exception as e: print("fetch fail", url, e)
    for m in (OPUS, SONNET):
        use(m); A.MODEL_SCORE_OFFSET = 0
        for src, url, txt in arts:
            t0 = time.time()
            try:
                d = A.summarize(client, src, txt); raw = A.card_chars(d)
                sc, tp = A.compute_interest(d, 1)
                print("CMP_ART " + json.dumps({"m": m, "url": url, "raw_chars": raw, "score": sc, "topic": tp, "sec": round(time.time()-t0, 1), "d": d, "src": txt[:6000]}, ensure_ascii=False))
            except Exception as e: print("CMP_ART_FAIL", m, url, e)
        print("CMP_USE " + json.dumps({"m": m, "n": len(arts), "cost": cost(m, A._USAGE), **A._USAGE}))
