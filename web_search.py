"""工作台助手的联网检索：搜索公开网页、读取网页正文。

- 主搜索源为搜狗网页搜索，结果相关性对中英文查询都较稳定；搜狗不可用或触发反爬时回退到必应 RSS。
- 读取网页复用鹰眼的安全抓取（只允许公共 HTTPS 地址，不携带任何内网凭证）。
- 结果只用于对话，不落库；请求里不附带工作台内的任何数据。
"""
import html
import json
import re
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

import radar_fetcher

_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
       "(KHTML, like Gecko) Chrome/126.0 Safari/537.36")
_HEADERS = {"User-Agent": _UA, "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
            "Accept": "text/html,application/xhtml+xml,*/*;q=0.8"}
_SOGOU_RESULT = re.compile(r'<script id="data-[^"]*"[^>]*type="application/json">(.*?)</script>', re.S)
_TAG = re.compile(r"<[^>]+>")
_PASSAGE_BUDGET = 2400


def _clean(value):
    return re.sub(r"\s+", " ", html.unescape(_TAG.sub("", str(value or "")))).strip()


def _http_get(url, timeout=10):
    req = urllib.request.Request(url, headers=_HEADERS)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read(3_000_001)
    if len(raw) > 3_000_000:
        raise RuntimeError("搜索响应过大")
    charset = resp.headers.get_content_charset() or "utf-8"
    return raw.decode(charset, errors="replace")


def _http_host(url):
    try:
        return urllib.parse.urlsplit(url).hostname or ""
    except ValueError:
        return ""


def _sogou(query):
    body = _http_get("https://www.sogou.com/web?" + urllib.parse.urlencode({"query": query}))
    if "antispider" in body or "seccode" in body:
        raise RuntimeError("搜狗触发访问验证")
    items, seen = [], set()
    for raw in _SOGOU_RESULT.findall(body):
        try:
            row = json.loads(raw)
        except ValueError:
            continue
        url = str(row.get("url") or "")
        title = _clean(row.get("title"))
        parts = urllib.parse.urlsplit(url)
        if (not url.startswith("http") or not title or url in seen
                or parts.username or parts.password):
            continue
        seen.add(url)
        items.append({
            "title": title[:120],
            "url": url,
            "snippet": _clean(row.get("content"))[:300],
            "source": row.get("showUrl") or _http_host(url),
            "date": str(row.get("date") or ""),
        })
    return items


def _bing(query):
    """备用搜索源：必应 RSS。必须带地区参数，否则会返回与查询无关的结果。"""
    markets = ["zh-CN", "en-US"] if re.search(r"[\u4e00-\u9fff]", query) else ["en-US", "zh-CN"]
    query_part = urllib.parse.urlencode({"q": query, "format": "rss"})
    for market in markets:
        try:
            root = ET.fromstring(_http_get("https://www.bing.com/search?" + query_part + "&mkt=" + market))
        except Exception:
            continue
        items = []
        for node in root.iter("item"):
            url = str(node.findtext("link") or "")
            title = _clean(node.findtext("title"))
            if url.startswith("http") and title:
                items.append({"title": title[:120], "url": url, "date": str(node.findtext("pubDate") or ""),
                              "snippet": _clean(node.findtext("description"))[:300], "source": _http_host(url)})
        if items:
            return items
    return []


def search(query, limit=6):
    """搜索公开网页，返回按相关性排序的结果列表。"""
    query = re.sub(r"\s+", " ", str(query or "")).strip()[:200]
    if not query:
        return []
    try:
        items = _sogou(query)
    except Exception:
        items = []
    if not items:
        try:
            items = _bing(query)
        except Exception:
            items = []
    return items[: max(1, min(int(limit or 6), 10))]


def _terms(text):
    words = re.findall(r"[a-z0-9]{2,}", text.lower())
    for i in range(len(text) - 1):
        if re.search(r"[\u4e00-\u9fff]{2}", text[i:i + 2]):
            words.append(text[i:i + 2])
    return set(words)


def _passages(text, question):
    """按与问题的相关度挑出正文片段，尽量少占用模型的上下文。"""
    terms = _terms(question)
    sentences = [s.strip() for s in re.split(r"(?<=[。！？!?\.])\s+|\n+", text) if len(s.strip()) > 12]
    if not terms or not sentences:
        return text[:_PASSAGE_BUDGET]
    ranked = sorted(((len(terms & _terms(s)), i, s) for i, s in enumerate(sentences)), reverse=True)
    picked, used = [], 0
    for _, i, sentence in ranked:
        if used + len(sentence) > _PASSAGE_BUDGET or used >= _PASSAGE_BUDGET:
            break
        picked.append((i, sentence))
        used += len(sentence)
    if not picked:
        return text[:_PASSAGE_BUDGET]
    return "\n".join(s for _, s in sorted(picked))


def _fetch_page(url, budget=6):
    """分块读取网页并限制总时长：单次收发的超时拦不住持续缓慢吐字的站点。"""
    if not radar_fetcher._public_url(url, resolve=True):
        raise RuntimeError("只能读取公开的 HTTPS 网页地址")
    # 独立请求，不携带任何内网凭证或用户身份。
    req = urllib.request.Request(url, headers={"User-Agent": "worktable-radar/3.0", "Accept": "*/*"})
    deadline, chunks, size = time.time() + budget, [], 0
    with urllib.request.build_opener(radar_fetcher._PublicRedirect()).open(req, timeout=min(6, budget)) as resp:
        final_url = resp.geturl()
        charset = resp.headers.get_content_charset() or "utf-8"
        while size < 2_000_000:
            if time.time() > deadline:
                raise RuntimeError("网页加载超时")
            chunk = resp.read(65536)
            if not chunk:
                break
            chunks.append(chunk)
            size += len(chunk)
    return b"".join(chunks).decode(charset, errors="replace"), final_url


def read_page(url, question=""):
    """读取公开网页正文；question 非空时只返回与问题相关的片段。"""
    body, final_url = _fetch_page(url)
    page = radar_fetcher._parse_public_page(body, final_url, "网页")
    text = page.get("text") or ""
    excerpts = _passages(text, question) if question else text[:_PASSAGE_BUDGET]
    return {"title": page.get("title", ""), "url": page.get("url", url), "date": page.get("date", ""),
            "excerpts": excerpts, "truncated": len(excerpts) < len(text)}
