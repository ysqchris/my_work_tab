"""学堂直播抓取模块：直连 QLearning MCP，拉取当前用户有权限的直播回看列表。

协议：streamable-http + JSON-RPC 2.0，鉴权 Authorization: Bearer <TAI_IT_TOKEN>
（与 beacon_fetcher.py 同一枚太湖个人令牌）。

工具：getLiveReplayList —— 分页查询已结束、有回放的直播，返回
structuredContent.courses（含 contentName / contentUrl / startTime / endTime /
labels / photoUrl / playTotalCount 等）。

用法：
    fetch_lives(size=60)  -> [{id, href, title, startTime, endTime, tags, author, cover, views, source}]
"""
import datetime
import json
import os
import urllib.request

BASE = "https://qlearning.mcp.it.woa.com/api/mcp"
TZ8 = datetime.timezone(datetime.timedelta(hours=8))
DEFAULT_SIZE = 60


def _load_env():
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    if not os.path.isfile(path):
        return
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.strip()
            v = v.strip().strip('"').strip("'")
            if k and not os.environ.get(k, "").strip():
                os.environ[k] = v


_load_env()


_SCHEDULER_LOCKS = {}


def claim_scheduler(name):
    """同一工作区的多端口/多 worker 只有一个内网资源调度器。"""
    import fcntl
    import hashlib
    import tempfile
    scope = hashlib.sha256(os.path.dirname(os.path.abspath(__file__)).encode()).hexdigest()[:16]
    handle = open(os.path.join(tempfile.gettempdir(), f"worktable-{scope}-{name}.lock"), "a")
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        handle.close()
        return False
    _SCHEDULER_LOCKS[name] = handle
    return True


def get_token():
    return os.environ.get("TAI_IT_TOKEN", "").strip()


def _post(payload, session=None):
    data = json.dumps(payload).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
        "Authorization": "Bearer " + get_token(),
    }
    if session:
        headers["Mcp-Session-Id"] = session
    req = urllib.request.Request(BASE, data=data, headers=headers, method="POST")
    with urllib.request.urlopen(req, timeout=90) as resp:
        sid = resp.headers.get("Mcp-Session-Id")
        body = resp.read().decode("utf-8")
    return sid, body


def _parse(body):
    for line in body.splitlines():
        line = line.strip()
        if line.startswith("data:"):
            return json.loads(line[5:].strip())
    return json.loads(body)


def _call_tool(name, arguments, session):
    _, body = _post({
        "jsonrpc": "2.0", "id": 2, "method": "tools/call",
        "params": {"name": name, "arguments": arguments},
    }, session)
    rpc = _parse(body)
    if rpc.get("error"):
        raise RuntimeError(str(rpc["error"])[:300])
    result = rpc.get("result", {})
    if result.get("isError"):
        raise RuntimeError("QLearning tool error: " + str(result.get("content"))[:300])
    return result


class _QLSession:
    def __init__(self):
        self.sid = None

    def ensure(self):
        if self.sid:
            return
        self.sid, _ = _post({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {"protocolVersion": "2025-03-26", "capabilities": {},
                       "clientInfo": {"name": "worktable", "version": "1.0.0"}},
        })
        _post({"jsonrpc": "2.0", "method": "notifications/initialized"}, self.sid)


def _normalize(course):
    href = course.get("contentUrl") or ""
    item_id = str(course.get("itemId") or "")
    # 优先用直播链接里的 liveId 作为 id，与现有数据格式保持一致
    live_id = ""
    if "liveId=" in href:
        live_id = href.split("liveId=", 1)[1].split("&", 1)[0]
    stable_id = live_id[:12] or __import__("hashlib").md5(href.encode()).hexdigest()[:12]
    return {
        "id": stable_id,
        "href": href,
        "title": course.get("contentName") or "",
        "author": "",
        "startTime": course.get("startTime") or "",
        "endTime": course.get("endTime") or "",
        "tags": course.get("labels") or [],
        "cover": course.get("photoUrl") or "",
        "views": course.get("playTotalCount"),
        "source": "qlearning",
    }


def live_key(item):
    """同场课程的活动页和直播页共享业务键，不把不同日期的系列课合并。"""
    import re
    import html
    import unicodedata
    title = unicodedata.normalize("NFKC", html.unescape(item.get("title") or ""))
    title = re.sub(r"<[^>]+>", "", title)
    title = re.sub(r"\s+", "", title).casefold()
    stamp = str(item.get("startTime") or "").strip()
    try:
        dt = datetime.datetime.fromisoformat(stamp.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=TZ8)
        stamp = dt.astimezone(TZ8).isoformat()
    except ValueError:
        pass
    if title and stamp:
        return ("session", title, stamp)
    return ("identity", str(item.get("href") or item.get("id") or title))


def dedupe_lives(items):
    from urllib.parse import parse_qs, urlparse
    import html
    merged = {}
    for raw in items:
        item = dict(raw)
        item["href"] = html.unescape(item.get("href") or "")
        key = live_key(item)
        old = merged.get(key)
        if old is None:
            merged[key] = item
            continue
        old_live = bool(parse_qs(urlparse(old.get("href") or "").query).get("liveId"))
        new_live = bool(parse_qs(urlparse(item["href"]).query).get("liveId"))
        base, other = (item, old) if new_live and not old_live else (old, item)
        result = dict(base)
        for field in ("author", "cover", "endTime", "status"):
            if result.get(field) in (None, ""):
                result[field] = other.get(field)
        result["tags"] = list(dict.fromkeys((old.get("tags") or []) + (item.get("tags") or [])))
        result["alternate_hrefs"] = list(dict.fromkeys(
            (old.get("alternate_hrefs") or []) + (item.get("alternate_hrefs") or []) +
            [url for url in (old.get("href"), item.get("href")) if url]))
        merged[key] = result
    return sorted(merged.values(), key=lambda item: str(item.get("startTime") or ""))


def fetch_lives(size=DEFAULT_SIZE, keyword=""):
    """拉取直播回看列表，映射为工作台 qlearning_lives 的 item 结构。"""
    if not get_token():
        raise RuntimeError("未配置 TAI_IT_TOKEN，无法抓取学堂直播")
    session = _QLSession()
    session.ensure()
    args = {"page": 1, "size": min(max(int(size), 1), 100), "orderBy": "time"}
    if keyword:
        args["keyword"] = keyword
    result = _call_tool("getLiveReplayList", args, session.sid)
    structured = result.get("structuredContent") or {}
    courses = structured.get("courses") or []
    return [_normalize(c) for c in courses]


def _normalize_course(course):
    """映射 searchQlCourse 返回的直播课程（actType=5）为工作台直播结构。"""
    href = course.get("href") or ""
    item_id = str(course.get("itemId") or "")
    live_id = ""
    if "liveId=" in href:
        live_id = href.split("liveId=", 1)[1].split("&", 1)[0]
    stable_id = live_id[:12] or item_id[:12] or __import__("hashlib").md5(href.encode()).hexdigest()[:12]
    raw_title = course.get("title") or ""
    import re
    title = re.sub(r"<[^>]+>", "", raw_title)
    tags = course.get("tags") or ""
    if isinstance(tags, str):
        tags = [t.strip() for t in tags.split(",") if t.strip()]
    return {
        "id": stable_id,
        "href": href,
        "title": title,
        "author": course.get("author") or "",
        "startTime": course.get("startTime") or "",
        "endTime": course.get("endTime") or "",
        "tags": tags,
        "cover": course.get("thumbnailUrl") or "",
        "views": course.get("playTotalCount"),
        "status": course.get("status"),
        "source": "qlearning",
    }


def fetch_recent_lives(days=14, keywords=None):
    """按时间范围抓取近 N 天的直播/活动（actType 4=预告/直播中, 5=回放），覆盖回放列表尚未收录的新直播。"""
    if not get_token():
        raise RuntimeError("未配置 TAI_IT_TOKEN，无法抓取学堂直播")
    import datetime
    tz = datetime.timezone(datetime.timedelta(hours=8))
    now = datetime.datetime.now(tz)
    start_date = (now - datetime.timedelta(days=days)).strftime("%Y-%m-%d 00:00:00")
    end_date = (now + datetime.timedelta(days=1)).strftime("%Y-%m-%d 23:59:59")
    session = _QLSession()
    session.ensure()
    merged = {}
    # 空关键词按时间范围取全量，避免关键词遗漏；再按关键词补充可能未命中的场次
    search_words = [""] + (keywords or ["AI", "Agent", "直播", "专家", "课程", "实践", "技术", "圆桌"])
    for kw in search_words:
        try:
            result = _call_tool("searchQlCourse", {
                "keyword": kw, "currentPage": 1, "pageSize": 100,
                "startTimeStart": start_date, "startTimeEnd": end_date,
            }, session.sid)
            courses = (result.get("structuredContent") or {}).get("courses") or []
            for c in courses:
                if c.get("actType") not in (4, 5):
                    continue
                item = _normalize_course(c)
                if not item["startTime"]:
                    continue
                merged[item["id"]] = item
        except Exception as exc:
            print(f"[qlearning] 课程搜索 {kw or '全量'} 失败: {exc}", flush=True)
    return dedupe_lives(merged.values())


if __name__ == "__main__":
    lives = fetch_lives()
    print(f"抓到 {len(lives)} 条直播回看：")
    for item in lives[:5]:
        print("-", item["startTime"], item["title"][:50], item["href"])
