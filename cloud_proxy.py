"""with 分支专用：把操作类数据的读写转发到云端轻量服务。

云端是唯一的主库和抓取方；本服务只保存工作总结与内网 Agent 推送的数据。
启用方式：在 .env 里配置 CLOUD_BASE_URL 与 CLOUD_API_TOKEN。
不带这两个变量时（例如云端分支）本模块完全不生效。
"""
import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

_BASE = (os.environ.get("CLOUD_BASE_URL", "") or "").rstrip("/")
_TOKEN = (os.environ.get("CLOUD_API_TOKEN", "") or "").strip()

# 操作类数据：读写都转发到云端。
# 这些资源在云端使用同一套 /api/<name> CRUD 接口。
# 注意：products（鹰眼竞品配置）和 products_updates 是内网数据，留在 With 本地，不在此名单。
PROXY_NAMES = {
    "tasks", "notes", "bookmarks", "bookmark_groups", "knowledge",
    "inbox", "media", "creators",
    }

# 云端抓取的数据：本服务不抓取，读取时转发云端接口。
# 值是与 HTTP 接口名不同的资源名映射；None 表示接口名与资源名相同。
CLOUD_READ_ONLY = {
    "news": None,
    "ai_pulse": None,
    "aihot_weekly": "ai_pulse/weekly",
    "product_insights": None,  # 已下線，云端如无数据会返回空
}

# 豆瓣热榜：云端按分类提供 /api/media/douban-hot?type=xxx，需逐类拉取后拼成整份。
DOUBAN_TYPES = ("movie", "tv", "show", "music", "book")


def cloud_read_douban():
    """从云端按分类拉取豆瓣热榜，拼成 With 本地期望的 {date, items:{...}} 结构。"""
    if not enabled():
        return None
    result = {"date": "", "items": {}, "updated_at": None}
    for subtype in DOUBAN_TYPES:
        try:
            data = _request("/api/media/douban-hot?type=" + subtype)
            if isinstance(data, dict) and isinstance(data.get("items"), list):
                result["items"][subtype] = data["items"]
                result["updated_at"] = data.get("updated_at") or result["updated_at"]
        except Exception as exc:
            print(f"[cloud_proxy] 读取豆瓣 {subtype} 失败: {exc}", flush=True)
    return result if result["items"] else None


def enabled():
    return bool(_BASE and _TOKEN)


def should_proxy(name):
    return enabled() and name in PROXY_NAMES


def should_cloud_read(name):
    return enabled() and name in CLOUD_READ_ONLY


# ---- 熔断：云端不可用时快速失败，避免每个请求都阻塞到超时把线程池拖死 ----
# 连续失败后进入熔断窗口，窗口内 _request 直接抛异常（调用方走本地回退/快速报错）。
_BREAKER_LOCK = threading.Lock()
_BREAKER_FAILS = 0
_BREAKER_OPEN_UNTIL = 0.0
_BREAKER_THRESHOLD = 2        # 连续失败 2 次即熔断
_BREAKER_COOLDOWN = 20        # 熔断 20 秒后允许半开探测


def _breaker_open():
    with _BREAKER_LOCK:
        return time.time() < _BREAKER_OPEN_UNTIL


def _breaker_record(ok):
    global _BREAKER_FAILS, _BREAKER_OPEN_UNTIL
    with _BREAKER_LOCK:
        if ok:
            _BREAKER_FAILS = 0
            _BREAKER_OPEN_UNTIL = 0.0
        else:
            _BREAKER_FAILS += 1
            if _BREAKER_FAILS >= _BREAKER_THRESHOLD:
                _BREAKER_OPEN_UNTIL = time.time() + _BREAKER_COOLDOWN


def breaker_status():
    """供健康检查展示：云端当前是否被熔断。"""
    with _BREAKER_LOCK:
        return {"open": time.time() < _BREAKER_OPEN_UNTIL,
                "fails": _BREAKER_FAILS,
                "retry_in": max(0, int(_BREAKER_OPEN_UNTIL - time.time()))}


def _request(path, method="GET", body=None, timeout=6):
    if _breaker_open():
        raise RuntimeError("云端服务熔断中，暂不可用")
    url = _BASE + path
    data = None
    headers = {
        "Authorization": "Bearer " + _TOKEN,
        "Accept": "application/json",
    }
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    # 云端僵死时只读超时会让请求长时间挂起；连接 3s、整体 6s 快速失败。
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
    except Exception:
        _breaker_record(False)
        raise
    _breaker_record(True)
    if not raw:
        return None
    return json.loads(raw.decode("utf-8", errors="ignore"))


def cloud_read(name, default=None):
    """从云端读取资源；返回 (ok, data)。失败时返回 (False, default)。"""
    path_name = CLOUD_READ_ONLY.get(name)
    if path_name is None:
        path_name = name
    try:
        data = _request("/api/" + path_name)
        return True, data if data is not None else default
    except Exception as exc:
        print(f"[cloud_proxy] 读取 {name} 失败: {exc}", flush=True)
        return False, default


def cloud_list(name, default=None):
    try:
        data = _request("/api/" + name)
        return True, data if data is not None else default
    except Exception as exc:
        print(f"[cloud_proxy] 读取 {name} 失败: {exc}", flush=True)
        return False, default


def cloud_write(name, data, method="POST", path=None):
    """把整份资源写回云端：按 id 做差异同步（新增 POST / 更新 PATCH / 删除 DELETE）。

    云端只提供单条 CRUD，没有整份覆盖接口，所以这里不直接 POST 整份文档，
    否则会把整个文档当成一条 item 塞进 items 数组。
    """
    target = path or ("/api/" + name)
    items = (data or {}).get("items")
    if not isinstance(items, list):
        try:
            _request(target, method=method, body=data)
            return True
        except Exception as exc:
            print(f"[cloud_proxy] 写入 {name} 失败: {exc}", flush=True)
            return False
    try:
        remote = _request(target) or {"items": []}
        remote_items = remote.get("items", []) if isinstance(remote, dict) else []
        local_ids = {str(it.get("id")) for it in items if it.get("id")}
        remote_by_id = {str(it.get("id")): it for it in remote_items if it.get("id")}
        for item in items:
            iid = str(item.get("id") or "")
            if iid and iid in remote_by_id:
                if item != remote_by_id[iid]:
                    _request(f"{target}/{iid}", method="PATCH", body=item)
            else:
                _request(target, method="POST", body=item)
        for iid in remote_by_id:
            if iid not in local_ids:
                _request(f"{target}/{iid}", method="DELETE")
        return True
    except Exception as exc:
        print(f"[cloud_proxy] 写入 {name} 失败: {exc}", flush=True)
        return False
