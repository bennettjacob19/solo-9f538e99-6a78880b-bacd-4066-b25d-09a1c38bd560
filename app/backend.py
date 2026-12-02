"""模拟 Service 后面的一个真实后端 Pod。

职责：
  POST /orders        收下工单，落一条实收记录，返回回执
  GET  /records       返回本后端实收的全部工单
  POST /records/reset 清空实收记录与预热缓存

同一发布制品（artifact_identifier）在该后端进程内只预热一次：
  * 首次带该制品的试单用 `delay` 秒模拟预热；
  * 预热期间到达的同制品试单排队等这次预热结束，再落库接单；
  * 预热完成后的同制品试单直接复用缓存，不再等待。
回执里的 warmup 字段说明本单是「触发预热 / 等待预热 / 复用预热」。
"""
from __future__ import annotations

import asyncio
import os
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from pydantic import AliasChoices, BaseModel, Field

BACKEND_NAME = os.environ.get("BACKEND_NAME", "unknown-backend")

app = FastAPI(title=f"backend-{BACKEND_NAME}")

_records: List[Dict[str, Any]] = []
_records_lock = asyncio.Lock()
_seq = 0


@dataclass
class Warmup:
    """一次进行中的制品预热。同制品并发试单共享 task 与 waiters 计数。"""
    artifact: str
    seconds: float
    task: asyncio.Task = field(init=False)
    waiters: int = 0


# 制品标识 -> 已预热完成时间；只在本进程内存活
_warmed_at: Dict[str, float] = {}
# 制品标识 -> 正在进行中的预热（同制品并发试单共享同一个任务）
_warmups: Dict[str, Warmup] = {}
_warmup_lock = asyncio.Lock()
# 每次 reset 递增：被重置取消的预热即使晚一步醒来也不许写回缓存
_warm_epoch = 0


class OrderIn(BaseModel):
    order_no: str
    # 工单内容，演练里只是透传的字符串
    detail: str = ""
    # 可选：制品标识。填了才走「预热一次 + 稳定复用」
    artifact_identifier: Optional[str] = Field(
        default=None,
        validation_alias=AliasChoices(
            "artifact_identifier", "artifact", "artifact_id"),
    )
    # 试单延迟：带制品时模拟该制品的预热耗时；不带制品时模拟后端慢处理
    delay: float = 0.0


async def _do_warm(artifact: str, seconds: float, epoch: int) -> None:
    if seconds > 0:
        await asyncio.sleep(seconds)
    async with _warmup_lock:
        if _warm_epoch != epoch:
            return  # 预热期间环境被重置，丢弃结果
        _warmed_at[artifact] = time.time()
        _warmups.pop(artifact, None)


async def _ensure_warmed(artifact: str, delay: float) -> Dict[str, Any]:
    """确保该制品已预热，返回本单动作与共享情况：

    * "cache_hit"：进函数时预热已完成，直接复用；
    * "warmed"：本单触发了预热，并等到预热完成；
    * "waited"：进函数时同制品预热正在进行，等它结束后再接单。
    """
    async with _warmup_lock:
        if artifact in _warmed_at:
            return {"action": "cache_hit", "warmup_seconds": 0.0, "shared_with": 0}
        entry = _warmups.get(artifact)
        if entry is not None:
            # 预热进行中：等同一次预热结束再接单，并记一次共享
            entry.waiters += 1
            action = "waited"
        else:
            action = "warmed"
            entry = Warmup(artifact=artifact, seconds=max(0.0, delay))
            entry.task = asyncio.create_task(
                _do_warm(artifact, entry.seconds, _warm_epoch))
            _warmups[artifact] = entry
    try:
        await entry.task
    except asyncio.CancelledError:
        # 预热被「重置环境」取消：本单直接失败，不落库
        raise
    return {
        "action": action,
        "warmup_seconds": entry.seconds if action == "warmed" else 0.0,
        "shared_with": entry.waiters,
    }




@app.post("/orders")
async def receive_order(order: OrderIn):
    global _seq
    artifact = (order.artifact_identifier or "").strip() or None
    warmup: Dict[str, Any] = {
        "reused": False, "action": "none", "waited_ms": 0.0,
        "warmup_ms": 0.0, "shared_with": 0,
    }

    if artifact is None:
        # 未填标识：保持旧的「后端慢处理」语义
        if order.delay > 0:
            await asyncio.sleep(order.delay)
    else:
        t0 = time.monotonic()
        try:
            outcome = await _ensure_warmed(artifact, max(0.0, order.delay))
        except asyncio.CancelledError:
            return JSONResponse(
                status_code=503,
                content={
                    "accepted": False,
                    "backend": BACKEND_NAME,
                    "order_no": order.order_no,
                    "artifact_identifier": artifact,
                    "warmup": {"reused": False, "action": "cancelled", "waited_ms": 0.0},
                    "reason": "warmup cancelled by reset",
                },
            )
        elapsed_ms = round((time.monotonic() - t0) * 1000, 1)
        warmup = {
            # 复用 = 没有重新做预热：已预热过（cache_hit）或共享了进行中的预热（waited）
            "reused": outcome["action"] in ("cache_hit", "waited"),
            "action": outcome["action"],
            "waited_ms": elapsed_ms,
            # 本单实际触发的预热耗时（复用/等待时为 0）
            "warmup_ms": round(outcome["warmup_seconds"] * 1000, 1),
            # 与多少张并发试单共享了这一次预热
            "shared_with": outcome["shared_with"],
        }

    async with _records_lock:
        _seq += 1
        record = {
            "seq": _seq,
            "received_at": time.time(),
            "backend": BACKEND_NAME,
            "order_no": order.order_no,
            "detail": order.detail,
            "artifact_identifier": artifact,
            "warmup": warmup,
        }
        _records.append(record)
    return {
        "accepted": True,
        "backend": BACKEND_NAME,
        "order_no": order.order_no,
        "artifact_identifier": artifact,
        "warmup": warmup,
        "received_at": record["received_at"],
    }


@app.get("/records")
async def get_records() -> Dict[str, Any]:
    async with _warmup_lock:
        warmups = {
            artifact: {"warmed_at": at, "in_progress": False, "waiters": 0}
            for artifact, at in _warmed_at.items()
        }
        for artifact, entry in _warmups.items():
            warmups[artifact] = {
                "warmed_at": None,
                "in_progress": True,
                "waiters": entry.waiters,
            }
        in_progress = sorted(_warmups)
    async with _records_lock:
        return {
            "backend": BACKEND_NAME,
            "count": len(_records),
            "records": list(_records),
            "warmups": warmups,
            "warmupsInProgress": in_progress,
        }


@app.post("/records/reset")
async def reset_records():
    """清空实收记录与预热缓存（演练台“重置环境与记录”）。"""
    global _warm_epoch
    async with _warmup_lock:
        _warm_epoch += 1
        entries = list(_warmups.values())
        _warmups.clear()
        _warmed_at.clear()
    for entry in entries:
        entry.task.cancel()
    async with _records_lock:
        _records.clear()
    return {"ok": True, "backend": BACKEND_NAME}


@app.get("/healthz")
async def healthz() -> Dict[str, str]:
    return {"status": "ok", "backend": BACKEND_NAME}
