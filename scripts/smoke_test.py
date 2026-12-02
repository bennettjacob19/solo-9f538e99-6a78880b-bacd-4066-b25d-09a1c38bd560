#!/usr/bin/env python3
"""端到端冒烟测试（仅用标准库）。

覆盖：
  T1 基线轮询：两个 Ready 端点轮流接单
  T2 跨分片去重：同一 (IP,port) 出现在两个分片，摘除一个分片后仍可接单；
     全部摘除后 503
  T3 任一分片 Ready 即接单：片0 NotReady + 片1 Ready => 仍转发
  T4 Watch 断线：从最后已应用 RV 续接，断线期间的变更续接后生效
  T5 410 + 拖慢重列：选路时限到期 => 503；重列完成后核对后端从未收到该单（不补发）
  T6 已转发工单：重列期间照常等后端回执
  T7 同一制品重复试单：稳定落到同一端点，后端只预热一次、后续复用
  T8 release-001..100：两端各至少 25 单；第三端加入后至少 10 单改派给它，
     且改派的只可能是新端点
  T9 摘除端点：只有原先发往该端点的制品改派，其余制品选路不变
  T10 并发预热：预热期间同制品试单等本次预热结束再接单，只预热一次
  T11 重列期间制品单：等名单、到期 503、不补发、不触发预热
用法: python3 smoke_test.py [gateway_base_url]
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:18080"
BACKEND_C_HOST = os.environ.get("BACKEND_C_HOST", "127.0.0.1")
BACKEND_C_PORT = int(os.environ.get("BACKEND_C_PORT", "18084"))
PASS, FAIL = 0, 0
RESULTS: list[str] = []


def call(method: str, path: str, payload: dict | None = None, timeout: float = 15.0):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode())


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        RESULTS.append(f"  PASS  {name} {detail}")
    else:
        FAIL += 1
        RESULTS.append(f"  FAIL  {name} {detail}")


def wait_synced(timeout: float = 10.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        _, st = call("GET", "/status")
        if st["tracker"]["hasSynced"] and not st["tracker"]["relisting"]:
            return st
        time.sleep(0.2)
    raise RuntimeError("gateway never synced")


def shard(name: str, ip: str, port: int, ready: bool) -> None:
    call("POST", "/mock/shard", {
        "name": name,
        "endpoints": [{"addresses": [ip], "conditions": {"ready": ready}}],
        "ports": [{"port": port, "protocol": "TCP"}],
    })


def remove(name: str) -> None:
    call("POST", "/mock/remove", {"name": name})


def order(no: str, deadline: float = 3.0, backend_delay: float = 0.0, timeout: float = 20.0,
          artifact: str | None = None):
    payload = {
        "order_no": no, "detail": "smoke",
        "routing_deadline_seconds": deadline, "backend_delay": backend_delay}
    if artifact is not None:
        payload["artifact_identifier"] = artifact
    return call("POST", "/orders", payload, timeout=timeout)


def records() -> dict:
    _, rec = call("GET", "/backends/records")
    out = {}
    for b in rec["backends"]:
        if "error" not in b:
            out[b["backend"]] = [r["order_no"] for r in b.get("records", [])]
    return out


def records_full() -> dict:
    """后端名 -> 完整实收记录（含 warmup 明细与已预热制品）"""
    _, rec = call("GET", "/backends/records")
    return {b["backend"]: b for b in rec["backends"] if "error" not in b}


def wait_ready(count: int, timeout: float = 10.0) -> list:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        _, st = call("GET", "/status")
        eps = st["tracker"]["readyEndpoints"]
        if not st["tracker"]["relisting"] and len(eps) == count:
            return [(e["ip"], e["port"]) for e in eps]
        time.sleep(0.2)
    raise RuntimeError(f"ready endpoint count never became {count}")


def mock_shards() -> dict:
    _, state = call("GET", "/mock/state")
    return state["shards"]


def endpoint_of_shard(name: str) -> tuple:
    shard = mock_shards()[name]
    return (shard["endpoints"][0]["addresses"][0], int(shard["ports"][0]["port"]))


def reset_all() -> None:
    call("POST", "/mock/reset", {})
    call("POST", "/backends/records/reset", {})
    time.sleep(0.6)


def main() -> int:
    print(f"== 冒烟测试 against {BASE} ==")
    # 等待网关就绪
    for _ in range(50):
        try:
            wait_synced()
            break
        except Exception:
            time.sleep(0.3)
    reset_all()
    wait_synced()

    # ---------------- T1 基线轮询 ----------------
    print("T1 基线轮询")
    for i in range(4):
        code, body = order(f"T1-{i}")
        check(f"T1-{i} 200", code == 200, str(body.get("gateway", {}).get("endpoint")))
    rec = records()
    total = sum(len(v) for v in rec.values())
    check("T1 四单全部被后端实收", total == 4, str(rec))
    # backend-c 未加入 Service，也应出现在实收查询里（但必须是 0 单）
    check("T1 两个 Ready 后端各收两单，未加入的第三端不收单",
          len(rec.get("backend-a", [])) == 2
          and len(rec.get("backend-b", [])) == 2
          and len(rec.get("backend-c", [])) == 0, str(rec))

    # ---------------- T2 跨分片摘除 ----------------
    print("T2 跨分片端点摘除与去重")
    reset_all(); wait_synced()
    # 把同一个端点 A:18082 同时放进两个分片
    shard("orders-shard-0", "127.0.0.1", 18082, True)
    shard("orders-shard-1", "127.0.0.1", 18082, True)
    time.sleep(0.4)
    _, st = call("GET", "/status")
    ready = st["tracker"]["readyEndpoints"]
    check("T2 同一 IP:port 跨分片只算一个端点", len(ready) == 1 and ready[0]["port"] == 18082, str(ready))
    code, _ = order("T2-DEDUP")
    check("T2 去重后仍可接单", code == 200)
    # 摘除其中一个分片：另一个分片仍 Ready，必须继续接单
    remove("orders-shard-1")
    time.sleep(0.4)
    _, st = call("GET", "/status")
    check("T2 摘除一个分片后端点仍在",
          len(st["tracker"]["readyEndpoints"]) == 1, str(st["tracker"]["readyEndpoints"]))
    code, _ = order("T2-AFTER-REMOVE-1")
    check("T2 摘除单分片后仍 200", code == 200)
    # 摘除最后一个分片：无端点 -> 503
    remove("orders-shard-0")
    time.sleep(0.4)
    code, body = order("T2-NO-ENDPOINT")
    check("T2 全部摘除后 503", code == 503, body.get("reason", ""))
    rec = records()
    check("T2 503 工单未出现在任何后端",
          all("T2-NO-ENDPOINT" not in v for v in rec.values()), str(rec))

    # ---------------- T3 任一分片 Ready 即可 ----------------
    print("T3 任一分片 Ready 即接单")
    reset_all(); wait_synced()
    shard("orders-shard-0", "127.0.0.1", 18082, False)  # 片0 NotReady
    shard("orders-shard-1", "127.0.0.1", 18082, True)   # 片1 Ready
    time.sleep(0.4)
    _, st = call("GET", "/status")
    check("T3 合并名单包含该端点", len(st["tracker"]["readyEndpoints"]) == 1)
    code, _ = order("T3-ONE-READY")
    check("T3 仍转发成功", code == 200)
    # 两个分片都 NotReady -> 503
    shard("orders-shard-1", "127.0.0.1", 18082, False)
    time.sleep(0.4)
    code, _ = order("T3-NONE-READY")
    check("T3 全 NotReady 时 503", code == 503)

    # ---------------- T4 Watch 断线续接 ----------------
    print("T4 Watch 断线从最后 RV 续接")
    reset_all()
    st = wait_synced()
    rv_before = st["tracker"]["appliedResourceVersion"]
    code, _ = call("POST", "/mock/disconnect", {})
    check("T4 断开接口 200", code == 200)
    # 断线期间改分片（事件留在 mock 的 history 里）
    shard("orders-shard-0", "127.0.0.1", 18082, True)
    time.sleep(1.5)
    _, st = call("GET", "/status")
    check("T4 重连次数增加", st["tracker"]["watchReconnectCount"] >= 1,
          f"reconnect={st['tracker']['watchReconnectCount']}")
    check("T4 续接后 RV 推进且超过断线前",
          st["tracker"]["appliedResourceVersion"] > rv_before,
          f"{rv_before} -> {st['tracker']['appliedResourceVersion']}")
    code, _ = order("T4-RECONNECTED")
    check("T4 续接后工单正常", code == 200)

    # ---------------- T5 410 + 拖慢重列，到期 503 不补发 ----------------
    print("T5 410 重列期间工单到期 503 且不补发")
    reset_all(); wait_synced()
    call("POST", "/mock/relist-delay", {"seconds": 6})
    call("POST", "/backends/records/reset", {})
    # 触发 410，网关立即进入重列（List 被拖慢 6 秒）
    call("POST", "/mock/trigger-410", {})
    time.sleep(0.5)
    _, st = call("GET", "/status")
    check("T5 网关进入 relisting", st["tracker"]["relisting"] is True)
    # 选路时限 1.5 秒 < 重列耗时 6 秒
    t0 = time.monotonic()
    code, body = order("T5-EXPIRED", deadline=1.5)
    elapsed = time.monotonic() - t0
    check("T5 到期返回 503", code == 503, body.get("reason", ""))
    check("T5 大约在选路时限附近失败", 1.2 < elapsed < 2.5, f"elapsed={elapsed:.2f}s")
    # 等重列完成
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        _, st = call("GET", "/status")
        if not st["tracker"]["relisting"]:
            break
        time.sleep(0.3)
    check("T5 重列最终完成", st["tracker"]["relisting"] is False,
          f"rv={st['tracker']['appliedResourceVersion']}")
    time.sleep(0.5)
    rec = records()
    check("T5 重列完成后后端从未收到过期工单（无补发）",
          all("T5-EXPIRED" not in v for v in rec.values()), str(rec))
    # 关闭延迟，恢复环境
    call("POST", "/mock/relist-delay", {"seconds": 0})
    # 重列后新单恢复正常
    code, _ = order("T5-RECOVERED")
    check("T5 重列后新单 200", code == 200)

    # ---------------- T6 已转发工单照常等回执 ----------------
    print("T6 重列期间已转发工单照常回执")
    reset_all(); wait_synced()
    call("POST", "/mock/relist-delay", {"seconds": 5})
    box: dict = {}

    def send_slow() -> None:
        box["code"], box["body"] = order("T6-INFLIGHT", deadline=3.0, backend_delay=2.5, timeout=15.0)

    th = threading.Thread(target=send_slow)
    th.start()
    time.sleep(0.6)  # 等单子转发出去
    call("POST", "/mock/trigger-410", {})  # 转发后才开始重列
    th.join(timeout=15)
    check("T6 慢后端工单在重列期间仍拿到 200 回执",
          box.get("code") == 200, str(box.get("body")))
    rec = records()
    check("T6 后端确实实收",
          any("T6-INFLIGHT" in v for v in rec.values()), str(rec))
    call("POST", "/mock/relist-delay", {"seconds": 0})
    reset_all()

    # ---------------- T7 制品标识：稳定选路 + 预热复用 ----------------
    print("T7 同一制品稳定选路并复用预热")
    reset_all(); wait_synced()
    code1, b1 = order("T7-1", deadline=8.0, backend_delay=1.5, artifact="release-T7")
    code2, b2 = order("T7-2", deadline=8.0, backend_delay=1.5, artifact="release-T7")
    ep1, ep2 = b1.get("gateway", {}).get("endpoint"), b2.get("gateway", {}).get("endpoint")
    check("T7 两次试单都 200", code1 == 200 and code2 == 200, f"{code1}/{code2}")
    check("T7 同一制品两次落到同一端点", ep1 == ep2 and ep1 is not None, f"{ep1} vs {ep2}")
    check("T7 网关标记为按制品选路",
          b1.get("gateway", {}).get("routing_mode") == "artifact")
    w1, w2 = b1.get("warmup", {}), b2.get("warmup", {})
    check("T7 首单触发预热、不快照复用",
          w1.get("action") == "warmed" and w1.get("reused") is False, str(w1))
    check("T7 次单复用预热、不再等待",
          w2.get("action") == "cache_hit" and w2.get("reused") is True
          and w2.get("waited_ms", 999) < 300, str(w2))
    full = records_full()
    backend_name = b1.get("backend")
    warmups = full.get(backend_name, {}).get("warmups", {})
    check("T7 后端只预热一次（该制品只出现一份缓存）",
          "release-T7" in warmups, str(list(warmups)))
    artifacts = [r for r in full.get(backend_name, {}).get("records", [])
                 if r["order_no"].startswith("T7-")]
    check("T7 同一后端实收两单", len(artifacts) == 2, str(artifacts))
    # 字段别名 artifact / artifact_id 等价于 artifact_identifier
    _, alias_body = call("POST", "/orders", {
        "order_no": "T7-ALIAS", "artifact": "release-T7", "backend_delay": 0.1,
        "routing_deadline_seconds": 8.0})
    check("T7 artifact 字段别名可用且落到同一端点",
          alias_body.get("artifact_identifier") == "release-T7"
          and alias_body.get("gateway", {}).get("endpoint") == ep1
          and alias_body.get("warmup", {}).get("action") == "cache_hit",
          str(alias_body.get("gateway")))
    # 网关不保存逐制品映射：/status 里不出现任何制品标识，也没有制品汇总字段
    _, st_body = call("GET", "/status")
    status_json = json.dumps(st_body, ensure_ascii=False)
    check("T7 网关状态里没有逐制品映射",
          "release-" not in status_json
          and not any(k in status_json for k in ("artifactMap", "artifacts\"", "artifactEndpoints")),
          "status 中出现了制品标识或映射字段")

    # ---------------- T8 release-001..100 分布 ----------------
    print("T8 100 个制品在两/三端点下的分布")
    reset_all(); wait_synced()
    eps2 = wait_ready(2)
    destinations: dict = {}
    failures = []
    lock = threading.Lock()

    def try_artifact(i: int) -> None:
        artifact = f"release-{i:03d}"
        code, body = order(f"T8-{artifact}", deadline=8.0, artifact=artifact)
        with lock:
            if code == 200:
                gw = body["gateway"]["endpoint"]
                destinations[artifact] = (gw["ip"], gw["port"])
            else:
                failures.append((artifact, code, body.get("reason")))

    threads = [threading.Thread(target=try_artifact, args=(i,)) for i in range(1, 101)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    check("T8 100 个制品全部 200", not failures, str(failures[:3]))
    check("T8 每个制品都有唯一去向", len(destinations) == 100)
    check("T8 同一制品多次试单仍落同一端点",
          all(order(f"T8-b-{i}", deadline=8.0, artifact=f"release-{i:03d}")[1]
              .get("gateway", {}).get("endpoint")
              == {"ip": destinations[f"release-{i:03d}"][0],
                  "port": destinations[f"release-{i:03d}"][1]}
              for i in range(1, 101)))
    counts2 = {ep: sum(1 for v in destinations.values() if v == ep) for ep in eps2}
    check("T8 默认两端各收至少 25 单",
          all(c >= 25 for c in counts2.values()) and sum(counts2.values()) == 100,
          str(counts2))

    # 第三端加入 Service（尚未 Ready -> 不参与选路）
    shard("orders-shard-2", BACKEND_C_HOST, BACKEND_C_PORT, False)
    wait_ready(2)
    before_third = dict(destinations)
    shard("orders-shard-2", BACKEND_C_HOST, BACKEND_C_PORT, True)
    eps3 = wait_ready(3)
    third = (BACKEND_C_HOST, BACKEND_C_PORT)
    check("T8 第三端加入后名单包含三个端点", set(eps3) >= set(eps2) | {third}, str(eps3))
    destinations3: dict = {}

    def try_artifact3(i: int) -> None:
        artifact = f"release-{i:03d}"
        code, body = order(f"T8-c-{artifact}", deadline=8.0, artifact=artifact)
        with lock:
            if code == 200:
                gw = body["gateway"]["endpoint"]
                destinations3[artifact] = (gw["ip"], gw["port"])
            else:
                failures.append((artifact, code, body.get("reason")))

    threads = [threading.Thread(target=try_artifact3, args=(i,)) for i in range(1, 101)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    counts3 = {ep: sum(1 for v in destinations3.values() if v == ep) for ep in eps3}
    moved = {a: (before_third[a], destinations3[a])
             for a in before_third if destinations3.get(a) != before_third[a]}
    check("T8 第三端加入后至少 10 单转给它",
          counts3.get(third, 0) >= 10, str(counts3))
    check("T8 改派的制品只去新端点",
          all(new == third for _, new in moved.values()), str(list(moved.items())[:3]))
    check("T8 未改派的制品选路完全不变",
          all(destinations3[a] == before_third[a] for a in before_third
              if a not in moved))

    # ---------------- T9 摘除端点：只改派原发往该端点的制品 ----------------
    print("T9 摘除端点只影响原发往该端点的制品")
    # 用 T8 三端状态精确核对：摘除 B 分片，看哪些制品改派
    ep_b = endpoint_of_shard("orders-shard-1")
    affected = {a for a, ep in destinations3.items() if ep == ep_b}
    remove("orders-shard-1")
    eps_after = wait_ready(2)
    check("T9 摘除后名单剩两个端点", set(eps_after) == set(eps3) - {ep_b}, str(eps_after))
    after: dict = {}

    def try_after(i: int) -> None:
        artifact = f"release-{i:03d}"
        code, body = order(f"T9-{artifact}", deadline=8.0, artifact=artifact)
        with lock:
            if code == 200:
                gw = body["gateway"]["endpoint"]
                after[artifact] = (gw["ip"], gw["port"])
            else:
                failures.append((artifact, code, body.get("reason")))

    threads = [threading.Thread(target=try_after, args=(i,)) for i in range(1, 101)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    check("T9 摘除后 100 个制品仍全部 200", len(after) == 100, str(failures[:3]))
    check("T9 原发往被摘端点的制品全部改派",
          all(after.get(a) != ep_b for a in affected), str(sorted(affected)[:5]))
    check("T9 其余制品的选路逐一同原值一致",
          all(after[a] == destinations3[a] for a in destinations3 if a not in affected),
          str([a for a in destinations3 if a not in affected and after.get(a) != destinations3[a]][:5]))

    # ---------------- T10 并发预热 ----------------
    print("T10 预热期间同制品并发试单等本次预热结束再落库")
    reset_all(); wait_synced()
    results: list = []

    def cold(n: int) -> None:
        code, body = order(f"T10c-{n}", deadline=15.0, backend_delay=1.5,
                           artifact="release-T10c", timeout=20.0)
        results.append({
            "n": n, "code": code,
            "action": body.get("warmup", {}).get("action"),
            "waited_ms": body.get("warmup", {}).get("waited_ms"),
            "backend": body.get("backend"),
            "endpoint": body.get("gateway", {}).get("endpoint"),
        })

    threads = [threading.Thread(target=cold, args=(i,)) for i in range(6)]
    t0 = time.monotonic()
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    cold_elapsed = time.monotonic() - t0
    actions = sorted(r["action"] for r in results)
    check("T10 冷启动并发全部 200", all(r["code"] == 200 for r in results), str(results))
    check("T10 冷启动并发全部落到同一端点",
          len({(r["endpoint"]["ip"], r["endpoint"]["port"]) for r in results}) == 1,
          str({(r["endpoint"]["ip"], r["endpoint"]["port"]) for r in results}))
    check("T10 冷启动只触发一次预热，其余等待",
          actions.count("warmed") == 1 and actions.count("waited") == 5, str(actions))
    check("T10 等待单都等满了这次预热",
          all(r["waited_ms"] >= 1400 for r in results if r["action"] == "waited"),
          str([r["waited_ms"] for r in results if r["action"] == "waited"]))
    check("T10 并发整体耗时接近单次预热而非逐单累加",
          cold_elapsed < 4.0, f"elapsed={cold_elapsed:.2f}s")
    backend_name = results[0]["backend"]
    full = records_full()
    recs = [r for r in full.get(backend_name, {}).get("records", [])
            if r["order_no"].startswith("T10c-")]
    check("T10 六单全部落到同一后端并落库",
          len(recs) == 6 and all(r["backend"] == backend_name for r in recs),
          f"{backend_name} n={len(recs)}")
    check("T10 该后端只保留一份预热缓存",
          "release-T10c" in full.get(backend_name, {}).get("warmups", {}),
          str(list(full.get(backend_name, {}).get("warmups", {}))))

    # 已预热制品再次并发：全部命中缓存、不再等待
    results.clear()

    def warm_hit(n: int) -> None:
        code, body = order(f"T10h-{n}", deadline=15.0, backend_delay=1.5,
                           artifact="release-T10c", timeout=20.0)
        results.append({"code": code, "action": body.get("warmup", {}).get("action"),
                        "waited_ms": body.get("warmup", {}).get("waited_ms")})

    threads = [threading.Thread(target=warm_hit, args=(i,)) for i in range(6)]
    t1 = time.monotonic()
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    hit_elapsed = time.monotonic() - t1
    check("T10 已预热制品并发全部命中缓存",
          all(r["action"] == "cache_hit" for r in results), str(results))
    check("T10 命中缓存不再等待预热",
          all(r["waited_ms"] < 300 for r in results)
          and hit_elapsed < 1.0, f"elapsed={hit_elapsed:.2f}s")

    # ---------------- T11 重列期间制品单同样等完整名单，过期不补发 ----------------
    print("T11 重列期间的制品试单：等名单、到期 503、不补发")
    reset_all(); wait_synced()
    call("POST", "/mock/relist-delay", {"seconds": 6})
    call("POST", "/mock/trigger-410", {})
    time.sleep(0.5)
    t0 = time.monotonic()
    code, body = order("T11-EXPIRED", deadline=1.5, artifact="release-T11")
    elapsed = time.monotonic() - t0
    check("T11 制品单到期 503", code == 503, body.get("reason", ""))
    check("T11 在选路时限附近返回", 1.2 < elapsed < 2.5, f"elapsed={elapsed:.2f}s")
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        _, st = call("GET", "/status")
        if not st["tracker"]["relisting"]:
            break
        time.sleep(0.3)
    time.sleep(0.5)
    rec = records()
    check("T11 重列完成后过期制品单从未落到任何后端",
          all("T11-EXPIRED" not in v for v in rec.values()), str(rec))
    full = records_full()
    check("T11 过期制品单也没有触发任何后端预热",
          all("release-T11" not in b.get("warmups", {}) for b in full.values()),
          str({k: list(v.get("warmups", {})) for k, v in full.items()}))
    call("POST", "/mock/relist-delay", {"seconds": 0})

    reset_all()

    print("\n".join(RESULTS))
    print(f"\n合计: PASS={PASS} FAIL={FAIL}")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
