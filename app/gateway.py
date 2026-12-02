"""发布入口（网关）：把工单转发给 Kubernetes Service 的 Ready 后端。

关键规则（本演练的考核点）：
  * 名单来源是 EndpointSlice 的 List/Watch；同一 (IP, port) 跨分片去重，
    在任一分片 Ready 即为可用端点。
  * Watch 断线从最后已应用的 resourceVersion 续接；410 则重新 List。
  * 重列期间没有“完整名单”，新工单必须等待；选路时限到期 -> 503，
    且事后绝不补发（网关不缓存、不重试 503 的工单）。
  * 已经转发出去的工单照常等待后端回执，不受重列影响。
"""
from __future__ import annotations

import asyncio
import logging
import os
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

import httpx
from fastapi import FastAPI
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import AliasChoices, BaseModel, Field

from .tracker import EndpointTracker

MOCK_APISERVER = os.environ.get("MOCK_APISERVER_URL", "http://mock-apiserver:8000")


def _extra_record_targets() -> List[tuple]:
    """实收记录查询要覆盖的后端，兜底那些当前不在任何 EndpointSlice 里的后端。

    格式：逗号分隔的 host:port，未配置时为空。配置里通常列出全部后端
    （含尚未加入 Service 的第三端），这样摘除分片后仍能核对实收。
    """
    raw = os.environ.get("BACKEND_RECORD_TARGETS", "")
    out: List[tuple] = []
    for item in raw.split(","):
        item = item.strip()
        if not item or ":" not in item:
            continue
        host, _, port = item.rpartition(":")
        try:
            out.append((host, int(port)))
        except ValueError:
            continue
    return out

app = FastAPI(title="order-ingress-gateway")
tracker = EndpointTracker(MOCK_APISERVER)

_watch_task: Optional[asyncio.Task] = None
_forward_client: Optional[httpx.AsyncClient] = None
# 503 工单只做计数留痕，绝不保留单据本身用于补发。
# 注意：这里也不保存「制品 -> 端点」映射；制品选路是临场对当前 Ready 名单做 HRW。
_metrics = {
    "accepted": 0,
    "accepted_with_artifact": 0,
    "rejected_relist_timeout": 0,
    "rejected_no_endpoint": 0,
    "forward_errors": 0,
}


class OrderRequest(BaseModel):
    order_no: str
    detail: str = ""
    # 发布制品标识（例如 release-001）：同一制品反复试单时必须落到同一 Ready 端点，
    # 这样原后端的预热结果可以复用。留空则仍按轮询选路。
    # 兼容 artifact / artifact_id 等常见字段名，统一规范化为 artifact_identifier。
    artifact_identifier: Optional[str] = Field(
        default=None,
        validation_alias=AliasChoices(
            "artifact_identifier", "artifact", "artifact_id"),
    )
    # 选路时限（秒）：从网关收到单子开始计时，仅用于“等名单/选端点”阶段
    routing_deadline_seconds: float = Field(default=3.0, gt=0, le=60.0)
    # 让后端慢处理，验证已转发工单照常等回执
    backend_delay: float = 0.0


def _artifact_of(order: OrderRequest) -> Optional[str]:
    """规范化制品标识：去首尾空白，空串视为未填。"""
    if order.artifact_identifier is None:
        return None
    artifact = order.artifact_identifier.strip()
    return artifact or None


@app.on_event("startup")
async def _startup() -> None:
    global _watch_task, _forward_client
    _forward_client = httpx.AsyncClient()

    async def _run_tracker() -> None:
        try:
            await tracker.run()
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 - 后台循环必须留痕，不能静默死掉
            logging.getLogger("gateway").exception("endpoint tracker 任务异常退出")

    _watch_task = asyncio.create_task(_run_tracker())


@app.on_event("shutdown")
async def _shutdown() -> None:
    await tracker.stop()
    if _watch_task:
        _watch_task.cancel()
    if _forward_client:
        await _forward_client.aclose()


# ---------------------------------------------------------------------------
# 工单入口
# ---------------------------------------------------------------------------
@app.post("/orders")
async def submit_order(order: OrderRequest) -> JSONResponse:
    deadline = time.monotonic() + order.routing_deadline_seconds

    # 1) 重列期间：等待完整名单。到期即 503，不缓存、不补发。
    remaining = deadline - time.monotonic()
    if remaining <= 0 or not await tracker.wait_until_usable(remaining):
        _metrics["rejected_relist_timeout"] += 1
        return JSONResponse(
            status_code=503,
            content={
                "accepted": False,
                "order_no": order.order_no,
                "reason": "endpoint list unavailable (relisting) before routing deadline",
                "hint": "工单未转发，网关不缓存，不会事后补发",
            },
        )

    # 2) 选路：填了制品标识 -> 该制品稳定落到同一端点（只在名单变化时改派）；
    #    未填 -> 合并去重后的 Ready 端点轮询
    artifact = _artifact_of(order)
    if artifact is not None:
        selected_ep = await tracker.endpoint_for_artifact(artifact)
        routing_mode = "artifact"
    else:
        selected_ep = await tracker.pick_endpoint()
        routing_mode = "round_robin"
    if selected_ep is None:
        _metrics["rejected_no_endpoint"] += 1
        return JSONResponse(
            status_code=503,
            content={
                "accepted": False,
                "order_no": order.order_no,
                "reason": "no ready endpoint",
            },
        )

    # 3) 转发。选路已完成，之后即使进入重列也照常等回执；失败不重试、不补发。
    ip, port = selected_ep
    url = f"http://{ip}:{port}/orders"
    payload = {
        "order_no": order.order_no,
        "detail": order.detail,
        "artifact_identifier": artifact,
        "delay": order.backend_delay,
    }
    started = time.monotonic()
    assert _forward_client is not None
    try:
        resp = await _forward_client.post(url, json=payload, timeout=httpx.Timeout(30.0))
        body = resp.json()
    except httpx.HTTPError as exc:
        _metrics["forward_errors"] += 1
        return JSONResponse(
            status_code=502,
            content={
                "accepted": False,
                "order_no": order.order_no,
                "endpoint": {"ip": ip, "port": port},
                "reason": f"forward failed: {exc!r}",
                "hint": "转发失败不重试、不补发",
            },
        )
    _metrics["accepted"] += 1
    if artifact is not None:
        _metrics["accepted_with_artifact"] += 1
    return JSONResponse(
        status_code=resp.status_code,
        content={
            **body,
            "gateway": {
                "endpoint": {"ip": ip, "port": port},
                "routing_mode": routing_mode,
                "artifact_identifier": artifact,
                "routing_elapsed_ms": round((time.monotonic() - started) * 1000, 1),
            },
        },
    )


# ---------------------------------------------------------------------------
# 观测与控制面（网页使用；控制面只是代理到 mock-apiserver）
# ---------------------------------------------------------------------------
@app.get("/status")
async def status() -> Dict[str, Any]:
    snap = await tracker.snapshot()
    return {"tracker": snap, "metrics": dict(_metrics)}


@app.get("/config")
async def config() -> Dict[str, Any]:
    """给网页用的部署信息：实收查询覆盖的后端列表（含尚未加入 Service 的）。"""
    targets = sorted(set(_extra_record_targets()))
    return {
        "mockApiserver": MOCK_APISERVER,
        "recordTargets": [{"ip": ip, "port": port} for ip, port in targets],
        "artifactRouting": "rendezvous-hash",
    }


@app.get("/mock/state")
async def mock_state() -> Dict[str, Any]:
    assert _forward_client is not None
    resp = await _forward_client.get(f"{MOCK_APISERVER}/control/state", timeout=10.0)
    return resp.json()


async def _proxy_control(path: str, payload: Dict[str, Any]) -> JSONResponse:
    assert _forward_client is not None
    resp = await _forward_client.post(
        f"{MOCK_APISERVER}/control/{path}", json=payload, timeout=15.0
    )
    return JSONResponse(status_code=resp.status_code, content=resp.json())


@app.post("/mock/shard")
async def ctl_shard(payload: Dict[str, Any]):
    return await _proxy_control("shard", payload)


@app.post("/mock/remove")
async def ctl_remove(payload: Dict[str, Any]):
    return await _proxy_control("remove", payload)


@app.post("/mock/disconnect")
async def ctl_disconnect():
    return await _proxy_control("disconnect", {})


@app.post("/mock/trigger-410")
async def ctl_410():
    return await _proxy_control("trigger-410", {})


@app.post("/mock/relist-delay")
async def ctl_delay(payload: Dict[str, Any]):
    return await _proxy_control("relist-delay", payload)


@app.post("/mock/reset")
async def ctl_reset():
    return await _proxy_control("reset", {})


# ---------------------------------------------------------------------------
# 后端实收记录（按 EndpointSlice 里出现过的后端地址抓取）
# ---------------------------------------------------------------------------
@app.get("/backends/records")
async def backend_records() -> Dict[str, Any]:
    snap = await tracker.snapshot()
    # 收集所有出现过的 (ip, port)，非 Ready / 已摘除的后端也尽量查一次；
    # 再补上名单外配置的第三后端，未加入时也能看到它是否收到过单。
    targets = sorted(
        {(ep["ip"], ep["port"]) for shard in snap["shards"].values() for ep in shard}
        | set(_extra_record_targets())
    )
    assert _forward_client is not None
    results: List[Dict[str, Any]] = []

    async def fetch(target: tuple) -> None:
        host, port = target
        try:
            resp = await _forward_client.get(f"http://{host}:{port}/records", timeout=5.0)
            results.append(resp.json())
        except httpx.HTTPError as exc:
            results.append({"backend": f"{host}:{port}", "error": repr(exc)})

    await asyncio.gather(*(fetch(t) for t in targets))
    return {"backends": results}


@app.post("/backends/records/reset")
async def backend_records_reset() -> Dict[str, Any]:
    snap = await tracker.snapshot()
    targets = sorted(
        {(ep["ip"], ep["port"]) for shard in snap["shards"].values() for ep in shard}
        | set(_extra_record_targets())
    )
    assert _forward_client is not None

    async def reset(target: tuple) -> Dict[str, Any]:
        host, port = target
        try:
            resp = await _forward_client.post(
                f"http://{host}:{port}/records/reset", timeout=5.0
            )
            return resp.json()
        except httpx.HTTPError as exc:
            return {"backend": f"{host}:{port}", "error": repr(exc)}

    done = await asyncio.gather(*(reset(t) for t in targets))
    for key in _metrics:
        _metrics[key] = 0
    return {"ok": True, "results": list(done)}


# ---------------------------------------------------------------------------
# 静态网页
# ---------------------------------------------------------------------------
_STATIC_DIR = Path(__file__).resolve().parent.parent / "static"


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(_STATIC_DIR / "index.html")


app.mount("/static", StaticFiles(directory=str(_STATIC_DIR)), name="static")
