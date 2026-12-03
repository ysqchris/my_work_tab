"""KM 好文抓取模块：按时间和热榜拉取候选，AI 两阶段每日精选五篇。

协议：streamable-http + JSON-RPC 2.0，鉴权 Authorization: Bearer <TAI_IT_TOKEN>
（与 beacon_fetcher.py、qlearning_fetcher.py 同一枚太湖个人令牌）。

端点：https://km.mcp.woa.com
工具：hot-articles —— 获取文章热榜 Top N，参数 period(1/2/3/7)、limit。
返回 result.content[0].text，每篇文章一行的结构化文本。

用法：
    fetch_hot(period=2, limit=10) -> [{title, author, date, tags, url,
                                       read_count, like_count, fav_count,
                                       comment_count, hot, group, ...}]
"""
import datetime
import json
import os
import re
import urllib.request

BASE = "https://km.mcp.woa.com"
TZ8 = datetime.timezone(datetime.timedelta(hours=8))

# AI 打分：OpenAI 兼容 chat/completions（复用工作台现有 DeepSeek 配置）
AI_API_KEY = ""
AI_BASE_URL = ""
AI_MODEL = ""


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

AI_API_KEY = (os.environ.get("AI_API_KEY", "") or "").strip()
AI_BASE_URL = (os.environ.get("AI_BASE_URL", "") or "https://api.deepseek.com").rstrip("/")
AI_MODEL = (os.environ.get("AI_MODEL", "") or "deepseek-chat").strip()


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


def _parse_sse(body):
    """解析 streamable-http 的 text/event-stream 或纯 JSON 响应。"""
    body = body.strip()
    if body.startswith("{"):
        return json.loads(body)
    for block in body.split("\n\n"):
        data_line = next((ln[5:].strip() for ln in block.splitlines()
                          if ln.startswith("data:")), None)
        if data_line and data_line != "[DONE]":
            try:
                return json.loads(data_line)
            except json.JSONDecodeError:
                continue
    raise RuntimeError("无法解析 MCP 响应: " + body[:200])


def _initialize():
    session, body = _post({
        "jsonrpc": "2.0", "id": 1, "method": "initialize",
        "params": {
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": {"name": "worktable-km-fetcher", "version": "1.0"},
        },
    })
    _parse_sse(body)
    return session


def _call_tool(name, arguments, session=None):
    payload = {
        "jsonrpc": "2.0", "id": 2, "method": "tools/call",
        "params": {"name": name, "arguments": arguments},
    }
    _, body = _post(payload, session=session)
    obj = _parse_sse(body)
    if "error" in obj:
        raise RuntimeError(f"KM MCP error: {obj['error']}")
    result = obj.get("result", {})
    texts = [c.get("text", "") for c in result.get("content", [])
             if c.get("type") == "text"]
    return "\n".join(texts)


def _split_fields(line):
    """按 ', 键名: ' 拆分单行字段；导语等含逗号需容错（用字段键名做分隔锚点）。"""
    keys = ["标题", "作者", "共同作者", "创建时间", "更新时间", "导语", "标签",
            "阅读", "点赞", "收藏", "评论", "KM推荐", "KM头条", "K吧", "热度", "链接"]
    pattern = r", (?=(?:%s): )" % "|".join(re.escape(k) for k in keys)
    parts = re.split(pattern, line.strip().lstrip("- ").strip())
    fields = {}
    for part in parts:
        if ": " in part:
            k, v = part.split(": ", 1)
            fields[k.strip()] = v.strip()
    return fields


def _to_int(value):
    try:
        return int(str(value).replace(",", ""))
    except (ValueError, TypeError):
        return 0


def _article_id(url, title=""):
    import hashlib
    m = re.search(r"/show/(\d+)", url or "")
    if m:
        return hashlib.md5(m.group(1).encode()).hexdigest()[:12]
    # URL 缺失时以标题兜底，避免所有空 URL 撞成同一个 MD5(空串)。
    source = (url or "").strip() or ("title:" + (title or ""))
    return hashlib.md5(source.encode()).hexdigest()[:12]


def _parse_article_text(text):
    """把 list-articles / hot-articles 的文本输出解析为文章列表。"""
    # 一篇 KM 文章的文本可能因导语换行而占多行：按「- 标题:」分段，
    # 段内所有行合并成一条再解析字段，避免 URL 落在后续行上被拆成两篇。
    blocks = []
    current = []
    for line in text.splitlines():
        if line.lstrip().startswith("- 标题:"):
            if current:
                blocks.append(" ".join(current))
            current = [line.strip()]
        elif current:
            current.append(line.strip())
    if current:
        blocks.append(" ".join(current))

    articles = []
    for block in blocks:
        if "标题:" not in block:
            continue
        f = _split_fields(block)
        title = f.get("标题", "")
        if not title:
            continue
        url = f.get("链接", "").split("?")[0]
        group = ""
        km = f.get("K吧", "")
        gm = re.match(r"#\d+\s+(.+?)\s+https?://", km)
        if gm:
            group = gm.group(1).strip()
        articles.append({
            "id": _article_id(url, title),
            "title": title,
            "author": f.get("作者", ""),
            "date": f.get("创建时间", "")[:10],
            "created_at": f.get("创建时间", ""),
            "updated_at": f.get("更新时间", ""),
            "url": url,
            "tags": [t.strip() for t in f.get("标签", "").split("|") if t.strip()],
            "read_count": _to_int(f.get("阅读", "0")),
            "like_count": _to_int(f.get("点赞", "0")),
            "fav_count": _to_int(f.get("收藏", "0")),
            "comment_count": _to_int(f.get("评论", "0")),
            "hot": _to_int(f.get("热度", "0")),
            "group": group,
            "headline": f.get("KM头条", "") == "是",
            "recommended": f.get("KM推荐", "") == "是",
            "summary": f.get("导语", ""),
        })
    return articles


def fetch_raw_hot(period=2, limit=30):
    """抓取 KM 热榜原始候选（热榜接口有滞后，作为补充）。"""
    if not get_token():
        print("[km] 未配置 TAI_IT_TOKEN，跳过抓取", flush=True)
        return []
    session = _initialize()
    text = _call_tool("hot-articles", {"period": period, "limit": limit},
                      session=session)
    return _parse_article_text(text)


def fetch_articles_by_time(start, end, limit=100):
    """按创建时间范围抓取文章（list-articles，RFC3339），覆盖热榜尚未收录的新稿。"""
    if not get_token():
        print("[km] 未配置 TAI_IT_TOKEN，跳过抓取", flush=True)
        return []
    session = _initialize()
    fmt = lambda dt: dt.astimezone(datetime.timezone(datetime.timedelta(hours=8))).isoformat()
    text = _call_tool("list-articles", {
        "created_after": fmt(start), "created_before": fmt(end),
        "limit": min(max(int(limit), 1), 100), "sort": "created", "is_asc": False,
    }, session=session)
    return _parse_article_text(text)


def _call_ai(messages, max_tokens=3000, timeout=90):
    """调用 OpenAI 兼容 chat/completions；失败抛异常。"""
    if not AI_API_KEY:
        raise RuntimeError("AI_API_KEY 未配置")
    payload = {
        "model": AI_MODEL,
        "messages": messages,
        "max_tokens": max_tokens,
        "temperature": 0.2,
        "response_format": {"type": "json_object"},
    }
    req = urllib.request.Request(
        AI_BASE_URL + "/chat/completions",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json",
                 "Authorization": "Bearer " + AI_API_KEY},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        data = json.loads(resp.read().decode("utf-8", errors="ignore"))
    return data["choices"][0]["message"]["content"]


KM_DAILY_LIMIT = 5
KM_MIN_SCORE = 70
KM_BATCH_SIZE = 8
KM_CURATION_VERSION = 2

AI_FILTER_SYSTEM = """你是 imate / MA 数字同事用户的私人信息过滤器。先判断文章是否有资格入围，不打分，不按热度选。
核心：Agent/多智能体协作、数字同事、MCP、AI 工作流、Agent 工程和大模型应用的产品或落地案例。
次选：AI 新技术、新产品、编程助手、多模态、推理模型，必须硬核且浅显易懂，有场景、例子、结论。
排除：纯新闻、活动通知、有奖征集、招聘、无干货宣传、纯论文/学术推导、满篇源码公式、与用户方向无关的内容。
不能只因标题含 AI/Agent 就入围；正文包含互动抽奖不代表它是纯活动，判断主体内容。
只根据提供的标题、标签、导语判断，不得编造读过正文；证据不足以确认实质内容时不入围。
逐条返回 JSON {"items":[{"id":"原样的候选id","eligible":true或false,"reason":"针对该文章的具体资格判断"}]}。
每个候选恰好返回一项，无其它文本。"""

AI_RANK_SYSTEM = """你正在给已经通过资格过滤的 KM 文章评估阅读优先级，不再筛选无关候选。
用户做 imate / MA 数字同事（Agent 协作产品）。评分优先考虑与工作的相关性、真实落地方法、可借鉴性，其次考虑易读性。
Agent 协作产品和落地案例最优先，AI 技术和产品干货次之。热度/头条只能作为辅助，不能代替相关性。
90-100：直接相关且有明确落地/可借鉴方法；80-89：相关且有实质参考；70-79：次选方向但易读有价值；低于70：不值得推荐。
不得给缺导语的文章编造实践效果，也不要凑高分。理由必须对应本篇。
返回 JSON {"items":[{"id":"原id","score":0到100的整数,"reason":"具体推荐理由"}]}。
每个候选恰好返回一项，无其它文本。"""


def _ai_batch(articles, system, stage):
    from concurrent.futures import ThreadPoolExecutor
    results = {}
    batches = [articles[offset:offset + KM_BATCH_SIZE]
               for offset in range(0, len(articles), KM_BATCH_SIZE)]
    def request(batch):
        candidates = [{key: item.get(key) for key in (
            "id", "title", "summary", "tags", "headline", "recommended",
            "read_count", "hot")} for item in batch]
        return _call_ai([
            {"role": "system", "content": system},
            {"role": "user", "content": json.dumps(candidates, ensure_ascii=False)},
        ], max_tokens=6000)
    with ThreadPoolExecutor(max_workers=3) as pool:
        contents = list(pool.map(request, batches))
    for batch, content in zip(batches, contents):
        obj = json.loads(content)
        rows = obj.get("items") if isinstance(obj, dict) else None
        if not isinstance(rows, list):
            raise ValueError(f"{stage}: 缺少 items 数组")
        expected = {str(item["id"]) for item in batch}
        received = set()
        for row in rows:
            if not isinstance(row, dict):
                raise ValueError(f"{stage}: 无效记录")
            aid = str(row.get("id"))
            if aid not in expected or aid in received:
                raise ValueError(f"{stage}: ID 错配或重复")
            reason = row.get("reason")
            if not isinstance(reason, str) or not reason.strip():
                raise ValueError(f"{stage}: 缺少具体理由")
            if stage == "filter" and type(row.get("eligible")) is not bool:
                raise ValueError("filter: eligible 必须为布尔值")
            if stage == "rank" and (type(row.get("score")) is not int or
                                    not 0 <= row["score"] <= 100):
                raise ValueError("rank: score 必须为 0-100 整数")
            received.add(aid)
            results[aid] = row
        if received != expected:
            raise ValueError(f"{stage}: 返回不完整")
    return results


def _ai_score(articles):
    """先资格过滤，再对入围文章评分，最多选五篇；失败绝不放行候选。"""
    unique = {str(a["id"]): dict(a) for a in articles}
    articles = list(unique.values())
    stat = {"total": len(articles), "eligible": 0, "kept": 0, "ok": False}
    if not articles:
        return [], {**stat, "ok": True}
    try:
        qualified = _ai_batch(articles, AI_FILTER_SYSTEM, "filter")
        eligible = [a for a in articles if qualified[str(a["id"])]["eligible"]]
        stat["eligible"] = len(eligible)
        ranked = _ai_batch(eligible, AI_RANK_SYSTEM, "rank")
        picked = []
        for article in eligible:
            rank = ranked[str(article["id"])]
            if rank["score"] < KM_MIN_SCORE:
                continue
            article["recommendation"] = {
                "score": rank["score"], "priority": rank["score"] >= 90,
                "reason": rank["reason"].strip()[:160],
                "filter_reason": qualified[str(article["id"])]["reason"].strip()[:160],
                "curation_version": KM_CURATION_VERSION,
            }
            picked.append(article)
        picked.sort(key=lambda a: (-a["recommendation"]["score"], str(a["id"])))
        picked = picked[:KM_DAILY_LIMIT]
        return picked, {**stat, "ok": True, "kept": len(picked)}
    except Exception as exc:
        print(f"[km] 两阶段精选失败 ({type(exc).__name__})，候选待重试，保留上次精选", flush=True)
        return [], stat


def curate_saved_days(store, incoming, updated_at, target_days=None):
    """候选单独归档，跨时段累计比较；所有目标日期成功后才替换精选。"""
    selected_doc = store.db_read_json("km_hot", {})
    selected_days = selected_doc.get("days", {})
    def archive(doc):
        days = dict(doc.get("days", {}))
        # 迁移旧版未筛选快照作为候选，不丢失后续重试所需资料。
        for day, items in selected_days.items():
            merged = {str(a["id"]): a for a in days.get(day, [])}
            for article in items:
                merged.setdefault(str(article["id"]), article)
            days[day] = list(merged.values())
        for article in incoming:
            day = str(article.get("date") or updated_at[:10])[:10]
            merged = {str(a["id"]): a for a in days.get(day, [])}
            merged[str(article["id"])] = article
            days[day] = list(merged.values())
        return {**doc, "days": days, "updated_at": updated_at}
    candidate_doc = store.update_json_doc("km_candidates", archive)
    if candidate_doc is None:
        raise RuntimeError("KM 候选保存失败")
    candidate_days = candidate_doc["days"]
    targets = set(target_days if target_days is not None else
                  [str(a.get("date") or updated_at[:10])[:10] for a in incoming])
    editions = {}
    stats = {}
    for day in sorted(targets):
        picked, stat = _ai_score(candidate_days.get(day, []))
        stats[day] = stat
        if not stat["ok"]:
            return False, stats
        editions[day] = [{**a, "fetched_at": a.get("fetched_at") or updated_at,
                          "curated_at": updated_at} for a in picked]
    def publish(doc):
        days = dict(doc.get("days", {}))
        days.update(editions)
        return {**doc, "days": days, "items": days.get(updated_at[:10], []),
                "updated_at": updated_at, "curation_version": KM_CURATION_VERSION}
    if store.update_json_doc("km_hot", publish) is None:
        raise RuntimeError("KM 精选发布失败")
    return True, stats


def fetch_hot(period=2, limit=30, curate=True):
    """抓取热榜，默认用 AI 按用户口味精选并打分（curate=False 可关闭）。"""
    raw = fetch_raw_hot(period=period, limit=limit)
    if not curate:
        return raw
    picked, stat = _ai_score(raw)
    if stat:
        print(f"[km] AI 精选：{stat['total']} 篇候选中保留 {stat['kept']} 篇", flush=True)
    return picked


if __name__ == "__main__":
    import sys
    arts = fetch_hot(period=2, limit=10)
    print(json.dumps(arts, ensure_ascii=False, indent=2))
    print(f"共 {len(arts)} 篇", file=sys.stderr)
