#!/usr/bin/env python3
"""
Seismic AI — Serverless Cloud Collector & Gemini Judge
Runs 24/7 on GitHub Actions (zero third-party pip dependencies, pure stdlib).
Fetches 17 global/Korean/X AI sources, extracts article bodies & HN developer comments,
evaluates via Gemini 3.5 Flash Lite (Global + Korea/X tracks), merges duplicates,
and writes feed.json matching SeismicCore's Swift Codable schema.
"""

from __future__ import annotations

import concurrent.futures
import email.utils
import html as html_lib
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from typing import Any

USER_AGENT = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.0 Safari/605.1.15"
GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "gemini-flash-lite-latest").strip() or "gemini-flash-lite-latest"
FEED_PATH = os.environ.get("FEED_PATH", "feed.json")

SOURCES = [
    # 1. Official Global AI Labs
    {"id": "openai-news", "name": "OpenAI", "url": "https://openai.com/news/rss.xml", "authority": "official_lab", "kind": "rss"},
    {"id": "anthropic-news", "name": "Anthropic", "url": "https://raw.githubusercontent.com/Olshansk/rss-feeds/main/feeds/feed_anthropic_news.xml", "authority": "official_lab", "kind": "rss"},
    {"id": "deepmind-blog", "name": "Google DeepMind", "url": "https://deepmind.google/blog/rss.xml", "authority": "official_lab", "kind": "rss"},
    {"id": "google-ai-blog", "name": "Google AI", "url": "https://blog.google/technology/ai/rss/", "authority": "official_lab", "kind": "rss"},
    {"id": "huggingface-blog", "name": "Hugging Face", "url": "https://huggingface.co/blog/feed.xml", "authority": "official_lab", "kind": "rss"},
    {"id": "meta-ai-ml", "name": "Meta AI", "url": "https://engineering.fb.com/category/ml-applications/feed/", "authority": "official_lab", "kind": "rss"},
    # 2. X (Twitter) Real-Time AI Signals & Pre-Release Scoops
    {"id": "x-global-ai", "name": "X (글로벌 AI)", "url": "https://news.google.com/rss/search?q=site:x.com+(OpenAI+OR+AnthropicAI+OR+GoogleDeepMind+OR+xai+OR+deepseek_ai+OR+MistralAI+OR+karpathy+OR+sama+OR+demishassabis)+when:3d&hl=en-US&gl=US&ceid=US:en", "authority": "x_social", "kind": "rss"},
    {"id": "x-global-leaks", "name": "X (AI 속보·유출)", "url": "https://news.google.com/rss/search?q=site:x.com+(testingcatalog+OR+lmarena_ai+OR+ArtificialAnlys+OR+rowancheung+OR+%22Gemini+Silicon%22+OR+%22Gemini+4%22+OR+%22GPT-6%22+OR+%22Claude+5%22+OR+%22DeepSeek%22)+(release+OR+launch+OR+leak+OR+spotted+OR+model+OR+benchmark+OR+proof+OR+conjecture)+when:2d&hl=en-US&gl=US&ceid=US:en", "authority": "x_social", "kind": "rss"},
    {"id": "x-korea-ai", "name": "X (국내 AI)", "url": "https://news.google.com/rss/search?q=site:x.com+(%EC%97%90%EC%9D%B4%EB%8B%B7%EC%98%AC+OR+%EB%AA%A8%EB%91%90%EC%9D%98+AI+OR+%ED%95%98%EC%9D%B4%ED%8D%BC%ED%81%B4%EB%A1%9C%EB%B0%94+OR+%EC%97%91%EC%82%AC%EC%9B%90+OR+%EC%97%85%EC%8A%A4%ED%85%8C%EC%9D%B4%EC%A7%80+OR+AI+%EB%AA%A8%EB%8D%B8+OR+%ED%81%B4%EB%A1%9C%EB%93%9C+OR+GPT+OR+%EC%A0%9C%EB%AF%B8%EB%82%98%EC%9D%B4)+when:3d&hl=ko&gl=KR&ceid=KR:ko", "authority": "x_social", "kind": "rss"},
    # 3. Korean AI Media & Community
    {"id": "aitimes-kr", "name": "AI타임스", "url": "https://www.aitimes.com/rss/allArticle.xml", "authority": "major_tech_press", "kind": "rss"},
    {"id": "geeknews-kr", "name": "GeekNews", "url": "https://feeds.feedburner.com/geeknews-feed", "authority": "community_spike", "kind": "rss"},
    {"id": "gnews-kr-ai", "name": "국내 AI 속보", "url": "https://news.google.com/rss/search?q=(AI+OR+%EC%9D%B8%EA%B3%B5%EC%A7%80%EB%8A%A5)+(%EC%B6%9C%EC%8B%9C+OR+%EA%B3%B5%EA%B0%9C+OR+%EC%97%90%EC%9D%B4%EB%8B%B7%EC%98%AC+OR+%EB%AA%A8%EB%91%90%EC%9D%98+AI+OR+%ED%95%98%EC%9D%B4%ED%8D%BC%ED%81%B4%EB%A1%9C%EB%B0%94+OR+%EC%97%91%EC%82%AC%EC%9B%90+OR+%EC%B9%B4%EB%82%98%EB%82%98+OR+%EC%97%85%EC%8A%A4%ED%85%8C%EC%9D%B4%EC%A7%80)+when:3d&hl=ko&gl=KR&ceid=KR:ko", "authority": "major_tech_press", "kind": "rss"},
    {"id": "gnews-kr-impact", "name": "국내 AI 실전·화제", "url": "https://news.google.com/rss/search?q=(AI+OR+%EC%B1%97GPT+OR+%ED%81%B4%EB%A1%9C%EB%93%9C+OR+%EC%A0%9C%EB%AF%B8%EB%82%98%EC%9D%B4)+(%EC%8A%B9%EC%86%8C+OR+%EB%B3%80%ED%98%B8%EC%82%AC+OR+%EC%9D%98%EC%82%AC+OR+%EC%B5%9C%EC%B4%88+OR+%EC%A6%9D%EB%AA%85+OR+%EB%82%9C%EC%A0%9C+OR+%EB%8C%80%EC%B2%B4+OR+%EC%8B%A4%EC%A0%84)+when:3d&hl=ko&gl=KR&ceid=KR:ko", "authority": "major_tech_press", "kind": "rss"},
    # 4. Research & Community
    {"id": "arxiv-cs-ai-cl", "name": "arXiv AI/CL", "url": "https://export.arxiv.org/api/query?search_query=cat:cs.AI+OR+cat:cs.CL&start=0&max_results=15&sortBy=submittedDate&sortOrder=descending", "authority": "research_paper", "kind": "rss"},
    {"id": "hn-frontpage", "name": "Hacker News", "url": "https://hn.algolia.com/api/v1/search?tags=front_page&hitsPerPage=40", "authority": "community_spike", "kind": "hn"},
    {"id": "hn-rising", "name": "Hacker News (급상승)", "url": "https://hn.algolia.com/api/v1/search_by_date?tags=story&numericFilters=points%3E35&hitsPerPage=50", "authority": "community_spike", "kind": "hn"},
    # 5. Global Tech Press, Scoops & Breakthroughs
    {"id": "testingcatalog", "name": "TestingCatalog", "url": "https://www.testingcatalog.com/rss/", "authority": "major_tech_press", "kind": "rss"},
    {"id": "gnews-en-ai", "name": "Global AI Breaking", "url": "https://news.google.com/rss/search?q=(OpenAI+OR+Anthropic+OR+DeepMind+OR+Gemini+OR+Claude+OR+xAI+OR+DeepSeek)+(launch+OR+release+OR+solves+OR+conjecture+OR+breakthrough+OR+free+OR+model)+when:2d&hl=en-US&gl=US&ceid=US:en", "authority": "major_tech_press", "kind": "rss"},
    {"id": "gnews-en-leaks", "name": "Global AI 유출·예고", "url": "https://news.google.com/rss/search?q=(TestingCatalog+OR+%22Gemini+Silicon%22+OR+%22upcoming+Gemini%22+OR+%22next+Gemini%22+OR+%22Claude+5%22+OR+%22GPT-6%22+OR+%22Birch+and+Swinnerton%22+OR+%22BSD+rank+conjecture%22)+when:3d&hl=en-US&gl=US&ceid=US:en", "authority": "major_tech_press", "kind": "rss"},
    {"id": "mit-tr-ai", "name": "MIT Tech Review", "url": "https://www.technologyreview.com/topic/artificial-intelligence/feed", "authority": "major_tech_press", "kind": "rss"},
    {"id": "theverge-ai", "name": "The Verge AI", "url": "https://www.theverge.com/rss/ai-artificial-intelligence/index.xml", "authority": "major_tech_press", "kind": "rss"},
    {"id": "techcrunch-ai", "name": "TechCrunch AI", "url": "https://techcrunch.com/category/artificial-intelligence/feed/", "authority": "major_tech_press", "kind": "rss"},
]

STOPWORDS = {
    "the", "a", "an", "and", "or", "for", "to", "of", "in", "on", "at", "by", "with",
    "from", "as", "is", "are", "was", "were", "be", "been", "being", "its", "it",
    "this", "that", "these", "those", "new", "now", "more", "how", "why", "what",
    "into", "about", "over", "after", "using", "via", "can", "will", "out", "your",
    "our", "their", "we", "you", "they", "has", "have", "had", "not", "but", "all",
    "introducing", "announcing", "launch", "launches", "launched", "release", "releases",
    "released", "update", "updates", "ai", "model", "models",
}

SPAM_PATTERNS = [
    "top 10 ", "top 5 ", "best ai tools", "how to use ", "prompt guide",
    "webinar", "sponsored", "podcast episode", "weekly roundup", "daily digest",
    "newsletter", "daily ai brief", "daily brief —", "job opening", "we're hiring", "office hours", "case study:",
    "customer story", "partner spotlight", "5 ways to", "7 ways to", "10 ways to",
    "holiday magic", "tracks santa", "holiday guide", "keeps agents in check",
    "shopping guide", "gift guide",
    "주가 ", "급등한", "특징주", "관련주", "수혜주", "[포토]", "상한가", "목표가",
    "장중 ", "종목", "주식", "코스닥", "코스피",
]

AI_KEYWORDS = [
    "ai", "llm", "gpt", "claude", "gemini", "astra", "deepseek", "llama",
    "qwen", "mistral", "grok", "openai", "anthropic", "deepmind", "hugging face",
    "huggingface", "transformer", "diffusion", "neural", "reasoning model",
    "foundation model", "multimodal", "agent", "agentic", "agi", "asi",
    "alphafold", "alphaproof", "alphageometry", "machine learning", "reinforcement learning",
    "open-weight", "open weight", "weights", "benchmark", "inference", "token",
    "cuda", "tpu", "nvidia", "robotics", "humanoid", "world model", "sora", "veo",
    "physical autonomy", "embodied", "mathocalypse", "vla", "π0", "π1",
    "codex", "copilot", "cursor", "mcp", "lean 4", "lean4", "beal", "riemann",
    "helium", "silicon", "testingcatalog", "birch", "bsd conjecture",
    "인공지능", "에이닷", "에이닷올", "모두의 ai", "모두아이", "하이퍼클로바",
    "엑사원", "exaone", "카나나", "kanana", "업스테이지", "upstage", "solar",
    "리벨리온", "퓨리오사", "클로드", "제미나이", "챗gpt", "오픈ai", "앤트로픽",
    "딥시크", "딥마인드", "아스트라", "에이전트", "초거대", "파운데이션 모델",
]

FLAGSHIP_RE = re.compile(
    r"(gpt[-\s]?[4-9]|claude[\s\-]?[3-9]|gemini[\s\-]?([2-9]|helium|silicon|neon|carbon|titanium)|astra[\s\-]?[1-9]?|"
    r"deepseek[-\s]?(v[3-9]|r[2-9])|llama[\s\-]?[3-9]|riemann|beal|birch|bsd\s+rank|conjecture|"
    r"alphaproof|alphafold|post-quantum|에이닷올|모두의\s?ai|모두아이|"
    r"하이퍼클로바|엑사원|exaone|카나나|업스테이지)",
    re.I,
)

ENTITY_ANCHORS = [
    ["모두의 ai", "모두아이", "에이닷올", "이음큐브", "톡톡박사"],
    ["gpt-6.3", "astra"],
    ["deepseek-v4.1", "deepseek v4.1"],
    ["skydive"],
    ["gpt-6 cyber", "firefox"],
    ["post-quantum", "양자 암호화", "포스트 양자"],
    ["riemann", "리만 가설"],
    ["beal", "빌의 추측"],
    ["birch and swinnerton-dyer", "bsd rank conjecture", "bsd conjecture", "bsd 추측", "버치와 스위너턴", "버치-스위너턴"],
    ["gemini helium", "gemini 4 helium", "제미나이 헬륨", "제미나이 4 헬륨"],
    ["gemini silicon", "gemini 4 silicon", "제미나이 실리콘", "제미나이 4 실리콘"],
    ["gemini titanium", "제미나이 티타늄"],
    ["claude conjectures", "생물학 가설", "1억 달러 연구"],
    ["mercor"],
    ["etched", "28시간 만에 최적화"],
]

TRACKING_QUERY_KEYS = {
    "utm_source", "utm_medium", "utm_campaign", "utm_term", "utm_content",
    "ref", "fbclid", "gclid", "si", "oc", "source", "share",
}

AUTHORITY_PRIORITY = {
    "official_lab": 5,
    "research_paper": 4,
    "major_tech_press": 3,
    "x_social": 2,
    "community_spike": 1,
}


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def iso_z(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso(s: str) -> datetime | None:
    if not s:
        return None
    try:
        s2 = s.strip().replace("Z", "+00:00")
        dt = datetime.fromisoformat(s2)
        return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except Exception:
        return None


KST = timezone(timedelta(hours=9))


def parse_feed_date(s: str, default_tz: timezone = timezone.utc) -> datetime:
    s = (s or "").strip()
    if not s:
        return datetime(1970, 1, 1, tzinfo=timezone.utc)
    dt = parse_iso(s)
    if dt is not None:
        return dt
    try:
        dt2 = email.utils.parsedate_to_datetime(s)
        return dt2.astimezone(timezone.utc) if dt2.tzinfo else dt2.replace(tzinfo=default_tz).astimezone(timezone.utc)
    except Exception:
        pass
    # Handle timezone-less Korean RSS dates (e.g. AI타임스 "2026-12-16 14:46:00") using default_tz
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d", "%a, %d %b %Y %H:%M:%S %Z"):
        try:
            return datetime.strptime(s, fmt).replace(tzinfo=default_tz).astimezone(timezone.utc)
        except Exception:
            continue
    return datetime(1970, 1, 1, tzinfo=timezone.utc)


def normalize_text(s: str) -> str:
    for ch in ("\u2010", "\u2011", "\u2012", "\u2013", "\u2014"):
        s = s.replace(ch, "-")
    return s.replace("\u00a0", " ")


def clean_html(s: str) -> str:
    s = re.sub(r"<[^>]+>", " ", s or "")
    s = html_lib.unescape(s)
    s = re.sub(r"\s+", " ", s)
    return s.strip()


def normalize_url(url: str) -> str:
    try:
        p = urllib.parse.urlsplit(url)
        q = [(k, v) for k, v in urllib.parse.parse_qsl(p.query, keep_blank_values=True) if k.lower() not in TRACKING_QUERY_KEYS]
        cleaned = urllib.parse.urlunsplit((p.scheme.lower(), p.netloc.lower(), p.path.rstrip("/"), urllib.parse.urlencode(q), ""))
        return cleaned
    except Exception:
        return url.lower().rstrip("/")


def is_ai_related(title: str, summary: str) -> bool:
    lower = f" {normalize_text(title).lower()} {normalize_text(summary).lower()} "
    for kw in AI_KEYWORDS:
        if len(kw) <= 3:
            if re.search(rf"\b{re.escape(kw)}\b", lower):
                return True
        elif kw in lower:
            return True
    return False


def significant_tokens(title: str) -> set[str]:
    cleaned = re.sub(r"[^a-z0-9가-힣.\- ]", " ", normalize_text(title).lower())
    return {t for t in cleaned.split() if len(t) >= 2 and t not in STOPWORDS}


def jaccard(a: set[str], b: set[str]) -> float:
    if not a and not b:
        return 0.0
    union = len(a | b)
    return len(a & b) / union if union else 0.0


def http_get(url: str, timeout: int = 12, max_bytes: int = 400_000) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "*/*"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read(max_bytes)


def strip_ns(tag: str) -> str:
    return tag.split("}", 1)[-1].lower() if "}" in tag else tag.lower()


def fetch_source(source: dict[str, Any]) -> tuple[str, list[dict[str, Any]], str | None]:
    try:
        raw = http_get(source["url"], timeout=12, max_bytes=950_000)
        items: list[dict[str, Any]] = []
        if source["kind"] == "hn":
            data = json.loads(raw.decode("utf-8", errors="replace"))
            min_pts = 35 if source["id"] == "hn-rising" else 80
            for hit in data.get("hits", []):
                title = (hit.get("title") or "").strip()
                pts = int(hit.get("points") or 0)
                if not title or pts < min_pts or not is_ai_related(title, ""):
                    continue
                oid = str(hit.get("objectID", ""))
                url = hit.get("url") or f"https://news.ycombinator.com/item?id={oid}"
                pub = parse_feed_date(hit.get("created_at", ""))
                comments = int(hit.get("num_comments") or 0)
                items.append({
                    "id": f"hn-{oid}",
                    "sourceId": source["id"],
                    "sourceName": source["name"],
                    "authority": source["authority"],
                    "title": title,
                    "summary": f"Hacker News 프론트페이지 급상승 ({pts} pts, 댓글 {comments}개)",
                    "url": url,
                    "publishedAt": pub,
                    "communityPoints": pts,
                })
        else:
            root = ET.fromstring(raw)
            entries = []
            for elem in root.iter():
                tag = strip_ns(elem.tag)
                if tag in ("item", "entry"):
                    entries.append(elem)
            for entry in entries:
                title = ""
                summary = ""
                link = ""
                date_str = ""
                guid = ""
                for child in list(entry):  # Direct children only (prevents nested media:title bleed)
                    ctag = strip_ns(child.tag)
                    text = "".join(child.itertext()).strip()
                    if ctag == "title" and not title:
                        title = clean_html(text)
                    elif ctag in ("description", "summary", "content", "encoded") and not summary:
                        summary = clean_html(text)[:900]
                    elif ctag == "link":
                        href = child.attrib.get("href", "").strip()
                        rel = child.attrib.get("rel", "alternate").lower()
                        if href and (not link or rel == "alternate"):
                            link = href
                        elif text and not link:
                            link = text
                    elif ctag in ("pubdate", "published", "updated", "date") and not date_str:
                        date_str = text
                    elif ctag in ("guid", "id") and not guid:
                        guid = text
                if not title or not link:
                    continue
                tz_default = KST if ("-kr" in source["id"] or "korea" in source["id"]) else timezone.utc
                pub = parse_feed_date(date_str, default_tz=tz_default)
                item_id = f"{source['id']}-{guid or link}"
                items.append({
                    "id": item_id,
                    "sourceId": source["id"],
                    "sourceName": source["name"],
                    "authority": source["authority"],
                    "title": title,
                    "summary": summary,
                    "url": link,
                    "publishedAt": pub,
                    "communityPoints": None,
                })
            if "news.google.com" in source["url"]:
                # Preserve Google's relevance-ranked top 25 AND top 10 newest so major breaking news isn't pushed out
                top_relevant = items[:25]
                newest = sorted(items, key=lambda x: x["publishedAt"], reverse=True)[:10]
                seen_ids = set()
                combined = []
                for it in top_relevant + newest:
                    if it["id"] not in seen_ids:
                        seen_ids.add(it["id"])
                        combined.append(it)
                items = combined
            else:
                items.sort(key=lambda x: x["publishedAt"], reverse=True)
                items = items[:18]
        return source["name"], items, None
    except Exception as exc:
        return source["name"], [], str(exc)


def cluster_items(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    cutoff = now_utc() - timedelta(days=3)
    filtered = [
        it for it in items
        if it["publishedAt"] >= cutoff
        and not any(p in normalize_text(it["title"]).lower() for p in SPAM_PATTERNS)
    ]
    filtered.sort(key=lambda x: x["publishedAt"], reverse=True)

    buckets: list[list[dict[str, Any]]] = []
    b_tokens: list[set[str]] = []
    b_urls: list[set[str]] = []

    for it in filtered:
        toks = significant_tokens(it["title"])
        nurl = normalize_url(it["url"])
        matched = None
        for idx in range(len(buckets)):
            if nurl in b_urls[idx] or jaccard(toks, b_tokens[idx]) >= 0.42:
                matched = idx
                break
        if matched is not None:
            buckets[matched].append(it)
            b_tokens[matched] |= toks
            b_urls[matched].add(nurl)
        else:
            buckets.append([it])
            b_tokens.append(set(toks))
            b_urls.append({nurl})

    clusters = []
    now = now_utc()
    for bucket in buckets:
        bucket.sort(key=lambda x: (AUTHORITY_PRIORITY.get(x["authority"], 0), x["publishedAt"]), reverse=True)
        primary = bucket[0]
        uniq_sources = {x["sourceId"] for x in bucket}
        has_official = any(x["authority"] == "official_lab" for x in bucket)
        max_pts = max((x["communityPoints"] or 0 for x in bucket), default=0)

        toks = sorted(significant_tokens(primary["title"]))[:6]
        cluster_key = "-".join(toks) if toks else normalize_url(primary["url"])

        score = 0.0
        if has_official:
            score += 4.5
        score += min(len(uniq_sources) - 1, 3) * 2.5
        if max_pts >= 600:
            score += 4.5
        elif max_pts >= 250:
            score += 2.5
        elif max_pts >= 100:
            score += 1.2
        age_h = max(0.0, (now - primary["publishedAt"]).total_seconds() / 3600.0)
        if age_h <= 18:
            score += 5.5
        elif age_h <= 36:
            score += 3.5
        elif age_h <= 72:
            score += 1.5
        if FLAGSHIP_RE.search(normalize_text(primary["title"])):
            score += 4.0

        clusters.append({
            "clusterKey": cluster_key,
            "primary": primary,
            "related": bucket,
            "hasOfficial": has_official,
            "uniqueSourceCount": len(uniq_sources),
            "maxPoints": max_pts,
            "preScore": score,
        })

    clusters.sort(key=lambda c: (c["preScore"], c["primary"]["publishedAt"]), reverse=True)
    return clusters


def extract_readable_html(raw_html: str, max_len: int = 2200) -> str:
    src = raw_html
    for tag in ("article", "main"):
        m = re.search(rf"<{tag}\b[^>]*>[\s\S]*?</{tag}>", src, flags=re.I)
        if m:
            src = m.group(0)
            break
    for tag in ("script", "style", "noscript", "svg", "nav", "footer", "aside", "form", "iframe"):
        src = re.sub(rf"<{tag}\b[^>]*>[\s\S]*?</{tag}>", " ", src, flags=re.I)
    return clean_html(src)[:max_len]


def enrich_cluster(cluster: dict[str, Any]) -> tuple[str, dict[str, str]]:
    article_text = ""
    direct_url = next((it["url"] for it in cluster["related"] if "news.google.com" not in it["url"]), None)
    if direct_url and not direct_url.lower().endswith((".pdf", ".png", ".jpg", ".mp4", ".zip")):
        try:
            raw = http_get(direct_url, timeout=8, max_bytes=320_000)
            article_text = extract_readable_html(raw.decode("utf-8", errors="replace"), max_len=1900)
        except Exception:
            article_text = ""

    hn_notes = ""
    oid = next((it["id"][3:] for it in cluster["related"] if it["id"].startswith("hn-")), None)
    if oid:
        try:
            raw_hn = http_get(f"https://hn.algolia.com/api/v1/items/{oid}", timeout=7, max_bytes=200_000)
            hn_data = json.loads(raw_hn.decode("utf-8", errors="replace"))
            comments = []
            for ch in (hn_data.get("children") or []):
                txt = clean_html(ch.get("text") or "")
                if len(txt) >= 40:
                    comments.append(txt[:280])
                if len(comments) >= 4:
                    break
            hn_notes = " | ".join(comments)[:750]
        except Exception:
            hn_notes = ""

    return cluster["clusterKey"], {"article": article_text, "hn": hn_notes}


def build_prompt(clusters: list[dict[str, Any]], enriched: dict[str, dict[str, str]], track: str, existing_titles: list[str]) -> str:
    if track == "global":
        track_guide = """[트랙: 글로벌 AI & X(글로벌) 심층 분석]
글로벌 프론티어 모델 출시, 과학·수학 난제 해결(예: 리만 가설, 빌의 추측 등), 오픈소스/코딩 에이전트 게임체인저, 대형 보안·연구 성과를 선별하세요."""
    else:
        track_guide = """[트랙: 국내 AI & X(한국) 심층 분석]
한국의 주요 AI 모델·서비스 출시 및 대형 이슈(예: SKT 에이닷올, KT 이음큐브, 카카오 톡톡박사, 정부 '모두의 AI / 모두아이', 네이버 HyperCLOVA X, LG EXAONE, 업스테이지 Solar, 국산 AI 반도체·규제)뿐 아니라,
**현실 세계에서 AI가 인간 전문직을 이기거나 사회적 충격을 준 실전 돌파구 사건**(예: 변호사 없이 ChatGPT로 대형 보험사 상대 소송 승소, AI 의료 진단/법률/금융 실전 최초 사례 등)도 적극 선별하세요.
- 같은 사건에 대한 기사·X 포스트가 여러 개 있으면 가장 정보가 풍부한 대표 1건만 출력하고 중복은 DROP하세요.
- 기존 유료 글로벌 AI(ChatGPT, Claude 등)나 기존 인간 전문가/비용 대비 어떤 실질적 차이가 났는지 구체적 수치로 비교 설명하세요.
- 일반인 X 밈/욕설/단순 감상평 트윗과 주식/관련주 기사는 반드시 DROP하세요."""

    existing_note = ""
    if existing_titles:
        joined = "\n".join(f"- {t}" for t in existing_titles[:25])
        existing_note = (
            "\n[이미 타임라인에 등록된 최근 사건 (한국어·영어처럼 언어나 제목 표현만 달라도 같은 사건이면, "
            f"중대한 신규 후속 사실이 없는 한 DROP하세요)]\n{joined}\n"
        )

    items_blocks = []
    for idx, c in enumerate(clusters):
        cid = f"C{idx + 1}"
        srcs = ", ".join(sorted({x["sourceName"] for x in c["related"]}))
        pts = f"HN {c['maxPoints']}pts" if c["maxPoints"] > 0 else "HN 없음"
        ctx = enriched.get(c["clusterKey"], {})
        body = ctx.get("article") or c["primary"]["summary"][:500]
        hn = f"\n    HN Developer Notes: {ctx['hn']}" if ctx.get("hn") else ""
        items_blocks.append(
            f"[{cid}] OriginalTitle: {c['primary']['title']}\n"
            f"    Sources: {srcs} | Official: {c['hasOfficial']} | UniqueSources: {c['uniqueSourceCount']} | {pts}\n"
            f"    Article Body: {body}{hn}"
        )

    return f"""당신은 "Seismic AI"의 초정밀 AI 빅뉴스 애널리스트입니다.
매일 쏟아지는 AI 노이즈는 버리고, 진짜 판을 바꾸는 사건만 S급과 A급으로 선별한 뒤,
**독자가 단번에 이해할 수 있도록 구체적인 수치·가격·성능·기존/경쟁 모델 비교 중심의 한국어 브리핑**을 작성하세요.

{track_guide}

[작성 절대 원칙 — 추상적 홍보 문구·어색한 번역 금지!]
- 반드시 자연스러운 한국어 IT 기사체로 작성하세요(제목, 요약, 비교, 스펙 모두 한국어).
- 고유명사 표기 규칙:
  - Gemini → `제미나이` 또는 `Gemini` (절대 `젬니`, `제미니` 금지)
  - Claude → `클로드` 또는 `Claude`
  - OpenAI → `OpenAI` (`오픈에이아이` 지양)
  - Computer Use → `컴퓨터 제어` (`컴퓨터 유사용`, `컴퓨터 유즈` 금지)
  - 모델/제품 고유명사(GPT-6.3 Astra, Fable 5.2, Skydive, DeepSeek 등)는 원문 영문 그대로 표기
- 원문 본문과 개발자 댓글에서 구체적 팩트를 뽑아 쓰세요:
  1) 가격·플랜 (API 가격, 무료/유료 플랜, 이전·경쟁 모델 대비 가격 차이)
  2) 성능·벤치마크 (구체적 벤치마크 점수, 속도, 경쟁 모델 대비 개선 폭)
  3) 핵심 기능·체감 변화 및 현실적 제약/한계
- 원문에 없는 수치는 지어내지 말고, 확인된 구체적 사실만 정리하세요.
- keyMetrics는 위 3가지 중 **원문에서 확인된 항목만** 넣으세요(0~3개). 정보가 없는 항목은 통째로 빼고,
  "해당 없음", "미공개", "비공개", "추후 공개 예정", "정보 없음" 같은 빈칸 메우기 값은 절대 쓰지 마세요.
  셋 다 정보가 없으면 "keyMetrics": [] 로 두세요.

[등급 판정 기준 — S·A는 엄격하게, 일반 주요 소식은 B티어로 통과!]
- S (진도 8.5~10.0 · 극소수 초대형): 판을 바꾸는 초대형 사건. 차세대 글로벌 플래그십 모델 정식 출시(예: GPT-6.3 Astra), 역사적 과학·수학 난제 해결(예: 33년 난제 '빌의 추측' 증명, 리만 가설), AGI급 돌파구, 전국민/국가급 대형 AI 출시.
  *루머 방어*: Official=false 이고 UniqueSources=1 이며 HN 600점 미만인 단일 미확인 루머/개인 X 잡담은 절대 S급 금지.
- A (진도 7.5~8.4 · 핵심 빅뉴스): 주요 글로벌/국내 모델·에이전트 정식 출시(예: 제미나이 Mac 컴퓨터 제어 무료화, OpenAI Skydive, DeepSeek SOTA 등극, 네이버 '버드' 출시), 대중적 충격이 큰 실전 사건(예: 변호사 없이 ChatGPT로 승소, 대규모 취약점 146건 자동 발굴).
- B (진도 6.0~7.4 · 알아두면 좋은 AI 동향 및 유력 예고·유출):
  1) TestingCatalog·공식 연구원 티저·LMArena·유력 IT 외신에 포착된 차세대 모델 코드명/출시 예고(예: Gemini Silicon 포착, 미공개 모델 테스트) → 절대 버리지 말고 **B급(`6.5~7.4`)**으로 통과시키되, 제목 앞에 `[예고·유출]`을 붙이고 미공식 포착 상태임을 명시하세요.
  2) 의미 있는 B2B/특화 모델·에이전트 출시, 주요 학술/오픈소스 돌파구, 국가급 AI 정책·반도체 수출통제·대형 보안 사고.
- DROP (진도 5.9 이하 · 반드시 폐기):
  - 개인 사이드 프로젝트/취미 웹앱(예: 수채화 엽서 앱), 영화감독·연예인 AI 감상 인터뷰, 지자체·구청 윤리지침/단순 설문조사/홍보 보도자료, 주식/주가/특징주 기사, 일반인 X 감상평/단순 기능 팁, 오프라인 행사 홍보, AI와 무관한 기사.
  - **후보가 모두 사소하면 억지로 뽑지 말고 과감히 `[]`를 반환하세요!** (하루 15~30건 수준의 고밀도 피드 유지)
- **중요**: 각 후보(`[C1]`, `[C2]` ...)는 반드시 **그 후보의 OriginalTitle과 Article Body 내용만** 보고 요약하세요. 다른 후보의 내용이나 기존 타임라인 기사 내용을 절대 섞어 쓰지 마세요!
{existing_note}
[후보 뉴스 + 원문 본문]
{"\n\n".join(items_blocks)}

[출력 형식]
반드시 유효한 JSON 배열만 출력하세요(설명·마크다운 금지). S급, A급, B급만 포함(없으면 []).
각 원소 스키마:
{{
  "candidateId": "C1",
  "sourceHeadlineEcho": "해당 후보의 OriginalTitle 앞 30~60자 그대로 복사",
  "tier": "S" | "A" | "B",
  "magnitude": 8.0,
  "category": "frontier_model" | "scientific_breakthrough" | "dev_open_source" | "industry_policy" | "hardware_robotics",
  "koreanTitle": "해당 후보의 핵심이 바로 보이는 한국어 제목 (40자 이내)",
  "oneLineImpact": "구체적 비교/수치가 들어간 한 줄 요약 (52자 이내)",
  "keyMetrics": [
    {{"label": "가격 · 플랜", "value": "핵심 수치/플랜 (22자 이내)", "detail": "이전/경쟁 모델 대비 보충 (42자 이내, 없으면 null)"}},
    {{"label": "성능 · 벤치마크", "value": "구체적 점수 또는 체감 성능", "detail": "비교 대상 및 개선 포인트"}},
    {{"label": "핵심 변화", "value": "새로 가능해진 기능", "detail": "기존 모델 대비 달라진 점"}}
  ],
  "comparisonContext": "기존 버전이나 경쟁 모델과 비교해 정확히 무엇이 더 싸고 빠르고 나아졌는지, 한계는 무엇인지 구체적으로 3~4문장 설명",
  "threeLineSummary": ["구체적 팩트/수치 중심 핵심 1", "핵심 2", "핵심 3"],
  "whyItMatters": "개발자·일반 사용자 입장에서 실제로 무엇이 바뀌는지 2~3문장",
  "verificationNote": "출처 신뢰도 및 교차 검증 상태 한 줄",
  "isRumorOrHype": false
}}
keyMetrics 예시는 3개 항목을 모두 보여 주지만, 실제로는 원문에서 확인된 항목만 0~3개 넣으세요(없으면 []).
"""


GEMINI_FALLBACK_MODELS = [
    GEMINI_MODEL,
    "gemini-3.6-flash",
    "gemini-3.5-flash",
    "gemini-3.5-flash-lite",
]


def call_gemini(prompt: str, api_key: str) -> str:
    payload = json.dumps({
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {
            "temperature": 0.15,
            "maxOutputTokens": 6144,
            "responseMimeType": "application/json",
        },
    }).encode("utf-8")

    # Deduplicate model failover chain while preserving order
    models: list[str] = []
    for m in GEMINI_FALLBACK_MODELS:
        if m and m not in models:
            models.append(m)

    last_err: Exception | None = None
    for model_name in models:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent?key={api_key}"
        for attempt in range(2):
            try:
                req = urllib.request.Request(url, data=payload, headers={"Content-Type": "application/json"}, method="POST")
                with urllib.request.urlopen(req, timeout=75) as resp:
                    data = json.loads(resp.read().decode("utf-8"))
                parts = (data.get("candidates") or [{}])[0].get("content", {}).get("parts", [])
                text = "".join(p.get("text", "") for p in parts if not p.get("thought"))
                if model_name != GEMINI_MODEL:
                    print(f"Failover succeeded using {model_name}")
                return text
            except urllib.error.HTTPError as e:
                last_err = e
                if e.code in (429, 500, 503):
                    time.sleep(2.5 * (attempt + 1))
                    continue
                break
            except Exception as e:
                last_err = e
                time.sleep(2.0)
                continue
    raise last_err or RuntimeError("All Gemini models failed")


def extract_json_array(text: str) -> list[dict[str, Any]]:
    s = (text or "").strip()
    i, j = s.find("["), s.rfind("]")
    if i == -1 or j == -1 or j < i:
        return []
    return json.loads(s[i : j + 1])


def dedup_sources(related: list[dict[str, Any]]) -> list[dict[str, str]]:
    seen_urls, seen_names, out = set(), set(), []
    for it in related:
        nu = normalize_url(it["url"])
        if nu not in seen_urls and it["sourceName"] not in seen_names:
            seen_urls.add(nu)
            seen_names.add(it["sourceName"])
            out.append({"name": it["sourceName"], "url": it["url"], "authority": it["authority"]})
            if len(out) >= 5:
                break
    return out


def sanitize_korean_terms(text: str) -> str:
    if not text:
        return text
    replacements = [
        ("젬니(Gemini)", "제미나이(Gemini)"),
        ("제미니(Gemini)", "제미나이(Gemini)"),
        ("젬니", "제미나이"),
        ("제미니", "제미나이"),
        ("오픈에이아이", "OpenAI"),
        ("컴퓨터 유사용", "컴퓨터 제어"),
        ("컴퓨터 유즈", "컴퓨터 제어"),
    ]
    for old, new in replacements:
        text = text.replace(old, new)
    return text


def sanitize_event(ev: dict[str, Any]) -> dict[str, Any]:
    for key in ("koreanTitle", "oneLineImpact", "comparisonContext", "whyItMatters", "verificationNote"):
        if isinstance(ev.get(key), str):
            ev[key] = sanitize_korean_terms(ev[key])
    if isinstance(ev.get("threeLineSummary"), list):
        ev["threeLineSummary"] = [sanitize_korean_terms(str(x)) for x in ev["threeLineSummary"]]
    if isinstance(ev.get("keyMetrics"), list):
        for m in ev["keyMetrics"]:
            for k in ("label", "value", "detail"):
                if isinstance(m.get(k), str):
                    m[k] = sanitize_korean_terms(m[k])
    return ev


# Filler values Gemini used to write when forced to fill every keyMetrics slot (e.g. "비공개 (연구용)").
# A metric whose value is only one of these carries no information, so it is dropped.
METRIC_FILLER_VALUES = {
    "해당없음", "해당사항없음", "미공개", "비공개", "공개되지않음", "공개안됨", "추후공개", "추후공개예정",
    "공개예정", "정보없음", "관련정보없음", "언급없음", "원문미기재", "미기재", "확인불가", "확인되지않음",
    "알수없음", "미정", "없음", "na", "n/a", "tbd", "unknown", "none", "-", "—",
}


def _is_filler(text: Any) -> bool:
    if text is None:
        return True
    s = re.sub(r"\([^)]*\)", "", normalize_text(str(text))).lower()  # drop "(연구용)" style asides
    s = re.sub(r"[\s.·,:/]+", "", s)
    return not s or s in METRIC_FILLER_VALUES


def clean_key_metrics(raw: Any) -> list[dict[str, Any]]:
    """keyMetrics is optional: keep only metrics with a real value (0~4 items). detail may be null."""
    out = []
    for m in (raw if isinstance(raw, list) else [])[:4]:
        if not isinstance(m, dict):
            continue
        label, value = m.get("label"), m.get("value")
        if not label or _is_filler(value):
            continue
        detail = m.get("detail")
        out.append({
            "label": str(label),
            "value": str(value),
            "detail": None if _is_filler(detail) else str(detail),
        })
    return out


STRICT_ENTITY_CHECKS = [
    (["helium", "헬륨"], ["helium", "헬륨"]),
    (["silicon", "실리콘"], ["silicon", "실리콘"]),
    (["astra", "아스트라"], ["astra", "아스트라"]),
    (["titanium", "티타늄"], ["titanium", "티타늄"]),
    (["deepseek", "딥시크"], ["deepseek", "딥시크"]),
    (["mistral", "미스트랄"], ["mistral", "미스트랄"]),
    (["skydive", "스카이다이브"], ["skydive", "스카이다이브"]),
    (["nemochonk"], ["nemochonk"]),
    (["bsd", "버치", "스위너턴"], ["bsd", "birch", "swinnerton", "버치"]),
    (["마틴 카사도", "a16z"], ["casado", "a16z", "카사도"]),
]


def resolve_candidate_index(v: dict[str, Any], clusters: list[dict[str, Any]]) -> int | None:
    # 1. Prefer sourceHeadlineEcho exact/high-overlap match so mis-indexed outputs are auto-corrected
    echo = normalize_text(str(v.get("sourceHeadlineEcho") or "")).strip().lower()
    if len(echo) >= 12:
        echo_toks = significant_tokens(echo)
        best_i, best_score = None, 0.0
        for i, c in enumerate(clusters):
            orig = normalize_text(c["primary"]["title"]).strip().lower()
            if echo[:24] in orig or orig[:24] in echo:
                return i
            sc = jaccard(echo_toks, significant_tokens(orig))
            if sc > best_score:
                best_i, best_score = i, sc
        if best_i is not None and best_score >= 0.45:
            return best_i

    # 2. Match candidateId ("C1", "C2", ...)
    cid = str(v.get("candidateId") or "").strip().upper()
    if cid.startswith("C") and cid[1:].isdigit():
        idx = int(cid[1:]) - 1
        if 0 <= idx < len(clusters):
            return idx

    # 3. Fallback to legacy integer index
    idx = v.get("index")
    if isinstance(idx, int) and 0 <= idx < len(clusters):
        return idx
    return None


def verdict_matches_cluster(korean_title: str, cluster: dict[str, Any], enriched: dict[str, dict[str, str]]) -> bool:
    kt = normalize_text(korean_title).lower()
    ctx = enriched.get(cluster["clusterKey"], {})
    src_blob = normalize_text(
        f"{cluster['primary']['title']} {cluster['primary'].get('summary', '')} {ctx.get('article', '')[:900]}"
    ).lower()
    for title_markers, source_markers in STRICT_ENTITY_CHECKS:
        if any(m in kt for m in title_markers):
            if not any(m in src_blob for m in source_markers):
                return False
    return True


def parse_verdicts(raw_text: str, clusters: list[dict[str, Any]], enriched: dict[str, dict[str, str]]) -> list[dict[str, Any]]:
    valid_cats = {"frontier_model", "scientific_breakthrough", "dev_open_source", "industry_policy", "hardware_robotics"}
    out = []
    used_indices: set[int] = set()
    now_str = iso_z(now_utc())
    for v in extract_json_array(raw_text):
        idx = resolve_candidate_index(v, clusters)
        if idx is None or idx in used_indices:
            continue
        tier = str(v.get("tier", "")).upper()
        if tier not in ("S", "A", "B"):
            continue
        c = clusters[idx]
        korean_title = str(v.get("koreanTitle", c["primary"]["title"]))
        if not verdict_matches_cluster(korean_title, c, enriched):
            print(f"Rejected mismatched verdict '{korean_title}' for '{c['primary']['title']}'", file=sys.stderr)
            continue
        used_indices.add(idx)
        mag = min(10.0, max(6.0, float(v.get("magnitude", 7.0))))
        # Unconfirmed scoops/leaks (isRumorOrHype=true) are capped at B-tier instead of being silently dropped
        if v.get("isRumorOrHype") is True:
            tier = "B"
            mag = min(mag, 7.2)
        corroborated = c["hasOfficial"] or c["uniqueSourceCount"] >= 2 or c["maxPoints"] >= 600
        if tier == "S" and (not corroborated or mag < 8.5):
            tier = "A" if mag >= 7.5 else "B"
            mag = min(mag, 8.2)
        elif tier == "A" and mag < 7.5:
            tier = "B"
        elif tier == "B" and mag >= 7.5:
            mag = 7.4
        cat = v.get("category") if v.get("category") in valid_cats else "frontier_model"
        metrics = clean_key_metrics(v.get("keyMetrics"))
        summary = [str(x) for x in (v.get("threeLineSummary") or [])[:3] if x] or [str(v.get("oneLineImpact", ""))]
        out.append(sanitize_event({
            "id": c["clusterKey"],
            "tier": tier,
            "magnitude": round(mag, 1),
            "category": cat,
            "koreanTitle": korean_title,
            "originalTitle": c["primary"]["title"],
            "oneLineImpact": str(v.get("oneLineImpact", "")),
            "keyMetrics": metrics,
            "comparisonContext": str(v.get("comparisonContext", "")).strip(),
            "threeLineSummary": summary,
            "whyItMatters": str(v.get("whyItMatters", "")),
            "verificationNote": str(v.get("verificationNote", "")) or f"{c['primary']['sourceName']} 확인",
            "hasOfficialSource": c["hasOfficial"],
            "sources": dedup_sources(c["related"]),
            "publishedAt": iso_z(c["primary"]["publishedAt"]),
            "discoveredAt": now_str,
            "isRead": False,
            "isHidden": False,
            "isSimulated": False,
            "judgedByLLM": True,
        }))
    return out


def _distinct_named_models(a_text: str, b_text: str) -> bool:
    """Prevent merging two different models when one story merely mentions the previous model in passing."""
    model_tags = [("silicon", "실리콘"), ("titanium", "티타늄"), ("neon", "네온"), ("carbon", "카본"), ("hydrogen", "하이드로젠")]
    for en, ko in model_tags:
        in_a = (en in a_text or ko in a_text)
        in_b = (en in b_text or ko in b_text)
        if in_a != in_b:
            return True
    return False


def are_same_story(a: dict[str, Any], b: dict[str, Any]) -> bool:
    if a["id"] == b["id"]:
        return True
    da = parse_iso(a.get("publishedAt", "")) or now_utc()
    db = parse_iso(b.get("publishedAt", "")) or now_utc()
    if abs((da - db).total_seconds()) > 5 * 24 * 3600:
        return False
    au = {normalize_url(s["url"]) for s in a.get("sources", [])}
    bu = {normalize_url(s["url"]) for s in b.get("sources", [])}
    if au & bu:
        return True
    at = normalize_text(f"{a.get('koreanTitle', '')} {a.get('originalTitle', '')}").lower()
    bt = normalize_text(f"{b.get('koreanTitle', '')} {b.get('originalTitle', '')}").lower()
    if _distinct_named_models(at, bt):
        return False
    for grp in ENTITY_ANCHORS:
        if any(k in at for k in grp) and any(k in bt for k in grp):
            return True
    return jaccard(significant_tokens(at), significant_tokens(bt)) >= 0.30


def cluster_already_covered(cluster: dict[str, Any], existing_events: list[dict[str, Any]]) -> bool:
    c_key = cluster["clusterKey"]
    c_title = normalize_text(cluster["primary"]["title"]).lower()
    c_urls = {normalize_url(it["url"]) for it in cluster["related"]}
    c_tokens = significant_tokens(c_title)
    c_pub = cluster["primary"]["publishedAt"]

    for ev in existing_events:
        if ev.get("id") == c_key:
            return True
        ev_pub = parse_iso(ev.get("publishedAt", "")) or now_utc()
        if abs((c_pub - ev_pub).total_seconds()) > 5 * 24 * 3600:
            continue
        ev_urls = {normalize_url(s["url"]) for s in ev.get("sources", [])}
        if c_urls & ev_urls:
            return True
        ev_text = normalize_text(f"{ev.get('koreanTitle', '')} {ev.get('originalTitle', '')}").lower()
        if _distinct_named_models(c_title, ev_text):
            continue
        for grp in ENTITY_ANCHORS:
            if any(k in c_title for k in grp) and any(k in ev_text for k in grp):
                return True
        ev_orig_tokens = significant_tokens(ev.get("originalTitle", ""))
        if jaccard(c_tokens, significant_tokens(ev_text)) >= 0.35 or jaccard(c_tokens, ev_orig_tokens) >= 0.38:
            return True
    return False


def merge_events(existing: list[dict[str, Any]], incoming: list[dict[str, Any]]) -> list[dict[str, Any]]:
    merged = list(existing)
    for inc in incoming:
        match_idx = next((i for i, e in enumerate(merged) if are_same_story(e, inc)), None)
        if match_idx is not None:
            ex = merged[match_idx]
            prefer_inc = (
                (len(inc.get("keyMetrics", [])) > len(ex.get("keyMetrics", [])))
                or (inc.get("magnitude", 0) > ex.get("magnitude", 0) + 0.3 and inc.get("comparisonContext"))
            )
            base = dict(inc if prefer_inc else ex)
            other = ex if prefer_inc else inc
            tier_rank = {"S": 3, "A": 2, "B": 1}
            base["tier"] = ex.get("tier", "B") if tier_rank.get(ex.get("tier", "B"), 1) >= tier_rank.get(inc.get("tier", "B"), 1) else inc.get("tier", "B")
            base["magnitude"] = max(float(ex.get("magnitude", 0)), float(inc.get("magnitude", 0)))
            base["hasOfficialSource"] = bool(ex.get("hasOfficialSource") or inc.get("hasOfficialSource"))
            base["discoveredAt"] = min(ex.get("discoveredAt", inc["discoveredAt"]), inc.get("discoveredAt", ex["discoveredAt"]))
            seen_u, seen_n, srcs = set(), set(), []
            for s in (base.get("sources", []) + other.get("sources", [])):
                nu = normalize_url(s["url"])
                if nu not in seen_u and s["name"] not in seen_n:
                    seen_u.add(nu)
                    seen_n.add(s["name"])
                    srcs.append(s)
                    if len(srcs) >= 5:
                        break
            base["sources"] = srcs
            merged[match_idx] = base
        else:
            merged.append(inc)

    merged.sort(key=lambda e: (e.get("discoveredAt", ""), e.get("publishedAt", ""), e.get("magnitude", 0)), reverse=True)
    return merged[:300]


def _titles_conflict(a_text: str, b_text: str) -> bool:
    """Guardrail for Gemini duplicate links: refuse to merge when the two stories name different models/entities."""
    if _distinct_named_models(a_text, b_text):
        return True
    for title_markers, source_markers in STRICT_ENTITY_CHECKS:
        in_a = any(m in a_text for m in title_markers + source_markers)
        in_b = any(m in b_text for m in title_markers + source_markers)
        if in_a != in_b:
            return True
    return False


def build_dedup_prompt(new_events: list[dict[str, Any]], recent_existing: list[dict[str, Any]]) -> str:
    ex_lines = [
        f"[E{i + 1}] {e.get('koreanTitle', '')} | 원문: {str(e.get('originalTitle', ''))[:110]} | {str(e.get('publishedAt', ''))[:10]}"
        for i, e in enumerate(recent_existing)
    ]
    new_lines = [
        f"[N{i + 1}] {e.get('koreanTitle', '')} | 원문: {str(e.get('originalTitle', ''))[:110]} | {str(e.get('publishedAt', ''))[:10]}\n"
        f"    요약: {str(e.get('oneLineImpact', ''))[:90]}"
        for i, e in enumerate(new_events)
    ]
    return f"""당신은 AI 뉴스 피드의 중복 판정기입니다.
새 후보(N)가 기존 타임라인(E) 또는 자기보다 앞 번호의 새 후보(N)와 **같은 사건**인지 판정하세요.

[같은 사건으로 묶는 경우]
- 같은 발표·출시·논문·사고를 다룬 다른 매체 기사, X 포스트, 번역 기사, 요약/브리핑 글
- 한국어 제목과 영어 제목처럼 언어·표현만 다르고 내용이 같은 경우
- 같은 사건에 대한 반응·벤치마크 정리처럼 새 사실이 거의 없는 재보도

[다른 사건으로 두는 경우]
- 같은 회사라도 다른 모델·제품·발표 (예: Gemini Helium ≠ Gemini Silicon)
- 유출·예고 단계와 정식 출시처럼 단계가 다른 소식
- 가격 인하, 대형 사고처럼 중대한 신규 후속 사실
- 애매하면 다른 사건으로 두세요(null).

[기존 타임라인]
{chr(10).join(ex_lines) if ex_lines else "(없음)"}

[새 후보]
{chr(10).join(new_lines)}

[출력 형식]
반드시 유효한 JSON 배열만 출력하세요(설명·마크다운 금지). 중복인 새 후보만 넣고, 중복이 없으면 [].
[{{"newId": "N2", "duplicateOf": "E5"}}, {{"newId": "N4", "duplicateOf": "N1"}}]
"""


def link_duplicates_with_gemini(
    new_events: list[dict[str, Any]], existing_events: list[dict[str, Any]], api_key: str
) -> int:
    """Ask Gemini which new events repeat an existing (or earlier new) story, across languages.

    A confirmed duplicate takes over the target's id, so merge_events() folds it into that story
    (its sources are added) instead of creating a second card. Returns the number of links applied.
    """
    if not new_events:
        return 0
    cutoff = now_utc() - timedelta(days=7)

    def _recent(e: dict[str, Any]) -> bool:
        d = parse_iso(e.get("discoveredAt", "")) or parse_iso(e.get("publishedAt", ""))
        return d is not None and d >= cutoff

    recent_existing = [e for e in existing_events if _recent(e)][:60]
    prompt = build_dedup_prompt(new_events, recent_existing)
    try:
        links = extract_json_array(call_gemini(prompt, api_key))
    except Exception as exc:
        print(f"Dedup pass skipped: {exc}", file=sys.stderr)
        return 0

    def _ref(label: Any, prefix: str, size: int) -> int | None:
        s = str(label or "").strip().upper()
        if s.startswith(prefix) and s[1:].isdigit():
            i = int(s[1:]) - 1
            if 0 <= i < size:
                return i
        return None

    def _text(e: dict[str, Any]) -> str:
        return normalize_text(f"{e.get('koreanTitle', '')} {e.get('originalTitle', '')}").lower()

    parsed = []
    for link in links:
        if isinstance(link, dict):
            ni = _ref(link.get("newId"), "N", len(new_events))
            if ni is not None:
                parsed.append((ni, link))
    parsed.sort(key=lambda x: x[0])  # resolve N1 before N4 so chains (N4 -> N1 -> E5) land on one story

    applied = 0
    for ni, link in parsed:
        target_label = str(link.get("duplicateOf") or "").strip().upper()
        ei = _ref(target_label, "E", len(recent_existing))
        nj = _ref(target_label, "N", len(new_events))
        if ei is not None:
            target = recent_existing[ei]
        elif nj is not None and nj < ni:
            target = new_events[nj]
        else:
            continue
        src = new_events[ni]
        if _titles_conflict(_text(src), _text(target)):
            print(f"Dedup link refused (different entities): '{src.get('koreanTitle')}' -> '{target.get('koreanTitle')}'", file=sys.stderr)
            continue
        print(f"Dedup: '{src.get('koreanTitle')}' merged into '{target.get('koreanTitle')}'")
        src["id"] = target["id"]
        applied += 1
    return applied


def main() -> int:
    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not api_key:
        print("ERROR: GEMINI_API_KEY env var not set", file=sys.stderr)
        return 1

    existing_feed: dict[str, Any] = {}
    if os.path.exists(FEED_PATH):
        try:
            with open(FEED_PATH, "r", encoding="utf-8") as f:
                existing_feed = json.load(f)
        except Exception:
            existing_feed = {}
    raw_existing = existing_feed.get("events", [])
    def _is_corrupted_mismatch(ev: dict[str, Any]) -> bool:
        kt = normalize_text(ev.get("koreanTitle", "")).lower()
        orig_title = normalize_text(ev.get("originalTitle", "")).lower()
        if "daily ai brief" in orig_title:
            return True
        orig = orig_title + " " + " ".join(s.get("url", "") for s in ev.get("sources", [])).lower()
        for title_markers, source_markers in STRICT_ENTITY_CHECKS:
            if any(m in kt for m in title_markers) and not any(m in orig for m in source_markers):
                return True
        return False

    cleaned_existing = [e for e in raw_existing if not _is_corrupted_mismatch(e)]
    for e in cleaned_existing:  # strip legacy filler metrics ("해당 없음" etc.) from older events too
        e["keyMetrics"] = clean_key_metrics(e.get("keyMetrics"))
    if len(cleaned_existing) < len(raw_existing):
        print(f"Purged {len(raw_existing) - len(cleaned_existing)} mismatched legacy events")
    existing_events = merge_events([], cleaned_existing)
    existing_ids = {e["id"] for e in existing_events}

    # 1. Fetch all 17 sources concurrently
    all_items: list[dict[str, Any]] = []
    ok_sources: list[str] = []
    failed_sources: dict[str, str] = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
        for name, items, err in pool.map(fetch_source, SOURCES):
            if err:
                failed_sources[name] = err
            else:
                ok_sources.append(name)
                all_items.extend(items)
    print(f"Fetched {len(all_items)} items from {len(ok_sources)}/{len(SOURCES)} sources (failed: {list(failed_sources.keys())})")

    # 2. Cluster & select fresh Global + Korea/X candidates (skipping already-covered stories)
    clusters = cluster_items(all_items)
    new_clusters = [c for c in clusters if not cluster_already_covered(c, existing_events)]

    korean_ids = {"gnews-kr-ai", "gnews-kr-impact", "aitimes-kr", "geeknews-kr", "x-korea-ai"}
    hn_ids = {"hn-frontpage", "hn-rising"}
    scoop_ids = {"testingcatalog", "x-global-leaks", "gnews-en-leaks"}
    korea_bucket = [c for c in new_clusters if c["primary"]["sourceId"] in korean_ids]
    scoop_bucket = [c for c in new_clusters if c["primary"]["sourceId"] in scoop_ids]
    x_global_bucket = [c for c in new_clusters if c["primary"]["sourceId"] == "x-global-ai"]
    hn_bucket = [c for c in new_clusters if c["primary"]["sourceId"] in hn_ids]
    official_bucket = [c for c in new_clusters if c["primary"]["authority"] == "official_lab" and c["primary"]["sourceId"] not in korean_ids]
    press_bucket = [
        c for c in new_clusters
        if c["primary"]["sourceId"] not in korean_ids
        and c["primary"]["sourceId"] not in hn_ids
        and c["primary"]["sourceId"] not in scoop_ids
        and c["primary"]["sourceId"] != "x-global-ai"
        and c["primary"]["authority"] != "official_lab"
    ]

    # Fast-track scoops (TestingCatalog / X leaks / Silicon) + Official + HN + Press + X
    global_sel = scoop_bucket[:6] + official_bucket[:4] + hn_bucket[:4] + press_bucket[:4] + x_global_bucket[:3]
    korea_sel = korea_bucket[:8]
    to_enrich = global_sel + korea_sel

    # 3. Enrich article bodies & HN developer comments
    enriched: dict[str, dict[str, str]] = {}
    if to_enrich:
        with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
            for key, ctx in pool.map(enrich_cluster, to_enrich):
                enriched[key] = ctx

    recent_titles = [
        f"{e.get('koreanTitle', '')} (원문: {str(e.get('originalTitle', ''))[:80]})" for e in existing_events[:25]
    ]
    new_events: list[dict[str, Any]] = []
    warnings: list[str] = []

    # 4. Evaluate in small mini-batches (max 6 candidates per Gemini call) to prevent index confusion
    def chunked(seq: list[dict[str, Any]], size: int = 6) -> list[list[dict[str, Any]]]:
        return [seq[i : i + size] for i in range(0, len(seq), size)]

    jobs: list[tuple[str, list[dict[str, Any]]]] = []
    for ch in chunked(global_sel, 6):
        jobs.append(("global", ch))
    for ch in chunked(korea_sel, 6):
        jobs.append(("korea", ch))

    def run_judge_batch(job: tuple[str, list[dict[str, Any]]]) -> tuple[str, list[dict[str, Any]], str | None]:
        track, batch = job
        try:
            prompt = build_prompt(batch, enriched, track, recent_titles)
            raw = call_gemini(prompt, api_key)
            return track, parse_verdicts(raw, batch, enriched), None
        except Exception as exc:
            return track, [], str(exc)

    if jobs:
        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
            for track, evs, err in pool.map(run_judge_batch, jobs):
                if err:
                    label = "글로벌 트랙" if track == "global" else "국내 트랙"
                    warnings.append(f"{label} 오류: {err}")
                    print(f"{track} batch warning: {err}", file=sys.stderr)
                else:
                    new_events.extend(evs)
                    print(f"{track} batch judged: +{len(evs)} events")

    # 5. Cross-language duplicate check: one extra Gemini call folds repeats (e.g. Korean vs English
    #    articles about the same launch) into the existing story instead of adding new cards.
    if new_events:
        linked = link_duplicates_with_gemini(new_events, existing_events, api_key)
        if linked:
            print(f"Dedup pass linked {linked} duplicate event(s)")

    final_events = [sanitize_event(e) for e in merge_events(existing_events, new_events)]

    payload = {
        "schemaVersion": 1,
        "updatedAt": iso_z(now_utc()),
        "sourceCount": len(ok_sources),
        "model": GEMINI_MODEL,
        "warning": " / ".join(warnings) if warnings else None,
        "events": final_events,
    }

    with open(FEED_PATH, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)

    print(f"Saved {FEED_PATH}: {len(final_events)} total events (+{len(new_events)} evaluated)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
