"""发布值班发送端。

职责：登记“部署完成通知”，调用审计接收端接口，并仅凭接收端回执确认送达。
原则：
- 发送前先把“已发出、结果未知（待核）”落库，进程崩溃也不会丢失该事实；
- 只有拿到接收端内容一致的回执才置为“已确认”，绝不虚报成功；
- 丢回执 / 接收端不可达 / 发送端重启后，均可凭接收端回执核对补账；
- 数据卷损坏后可从接收端「同一已提交快照」恢复：核实回执内容后按（环境, 发布号）
  补建或确认本地记录并保留原回执号；同键异内容整次拒绝；任何失败都不留半份恢复；
- 恢复与新登记/在途发送交错时：不覆盖较新的本地更新，迟到的发送结果不得撤销已核实回执。
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import httpx
from fastapi import FastAPI, Query
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel

DB_PATH = os.environ.get("DB_PATH", "/data/sender.db")
RECEIVER_URL = os.environ.get("RECEIVER_URL", "http://localhost:8001").rstrip("/")
HTTP_TIMEOUT = float(os.environ.get("HTTP_TIMEOUT", "3"))
STARTUP_RECONCILE = os.environ.get("STARTUP_RECONCILE", "1") == "1"
STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")

STATUS_PENDING = "PENDING"        # 待发送：已登记，尚未发送或已确认对方未记账
STATUS_UNCERTAIN = "UNCERTAIN"    # 待核：已发出但回执缺失/对方不可达，是否送达未知
STATUS_ACKED = "ACKED"            # 已确认：收到接收端内容一致的回执
STATUS_CONFLICT = "CONFLICT"      # 冲突：同环境同发布号在接收端已存在不同内容

VALID_SIMULATE = {"lose_response", "slow"}
VALID_RECOVER_SIMULATE = {"incomplete_snapshot", "write_failure"}  # 演示用故障注入
ALLOW_RESET = os.environ.get("ALLOW_RESET", "0") == "1"  # 演示/自测专用：允许清空本地台账


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def content_hash(env: str, release_no: str, result: str) -> str:
    canonical = json.dumps(
        {"env": env, "release_no": release_no, "result": result},
        ensure_ascii=False,
        sort_keys=True,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, isolation_level=None, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


def init_db() -> None:
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    conn = connect()
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS notifications (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                env TEXT NOT NULL,
                release_no TEXT NOT NULL,
                result TEXT NOT NULL,
                content_hash TEXT NOT NULL,
                status TEXT NOT NULL,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                receipt_id INTEGER,
                receipt_at TEXT,
                last_error TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                UNIQUE(env, release_no)
            )
            """
        )
    finally:
        conn.close()


def row_to_dict(row: sqlite3.Row) -> dict:
    return {k: row[k] for k in row.keys()}


def fetch_dict(conn: sqlite3.Connection, nid: int) -> dict:
    row = conn.execute("SELECT * FROM notifications WHERE id=?", (nid,)).fetchone()
    return row_to_dict(row)


def set_fields(conn: sqlite3.Connection, nid: int, **fields) -> None:
    cols = ", ".join(f"{k}=?" for k in fields)
    conn.execute(
        f"UPDATE notifications SET {cols}, updated_at=? WHERE id=?",
        (*fields.values(), now_iso(), nid),
    )


def set_fields_unless_acked(conn: sqlite3.Connection, nid: int, **fields) -> bool:
    """仅当记录尚未凭回执确认时才更新，返回是否生效。

    恢复/核对可能已凭接收端回执把记录确认为「已确认」；此后迟到的发送/核对
    失败结果不得撤销该已核实回执（回执是送达的唯一凭据）。
    """
    cols = ", ".join(f"{k}=?" for k in fields)
    cur = conn.execute(
        f"UPDATE notifications SET {cols}, updated_at=? WHERE id=? AND status<>?",
        (*fields.values(), now_iso(), nid, STATUS_ACKED),
    )
    return cur.rowcount > 0


# ---------------- 核心动作 ----------------

def do_send(nid: int, simulate: str | None = None) -> tuple[int, dict]:
    """发送（或重发）一条通知。只有拿到接收端内容一致的回执才置为已确认。"""
    conn = connect()
    try:
        row = conn.execute("SELECT * FROM notifications WHERE id=?", (nid,)).fetchone()
        if row is None:
            return 404, {"detail": "通知不存在"}
        if row["status"] == STATUS_ACKED:
            out = row_to_dict(row)
            out["note"] = "已确认，无需重复发送"
            return 200, out

        # 1) 先把“已发出、结果未知”落库：即使此刻进程崩溃，
        #    重启后也知道必须核对，而不是误以为未发或误报成功。
        #    若并发恢复已凭接收端回执确认本条，则不覆盖、也不再发送。
        cur = conn.execute(
            "UPDATE notifications SET status=?, attempt_count=attempt_count+1, updated_at=?"
            " WHERE id=? AND status<>?",
            (STATUS_UNCERTAIN, now_iso(), nid, STATUS_ACKED),
        )
        if cur.rowcount == 0:
            out = fetch_dict(conn, nid)
            out["note"] = "已凭接收端回执确认，本次发送取消"
            return 200, out

        # 2) 调用接收端
        payload = {"env": row["env"], "release_no": row["release_no"], "result": row["result"]}
        if simulate:
            payload["simulate"] = simulate
        try:
            resp = httpx.post(f"{RECEIVER_URL}/api/receipts", json=payload, timeout=HTTP_TIMEOUT)
        except httpx.HTTPError as exc:
            # 迟到的失败结果不得撤销恢复期间已核实的回执
            if set_fields_unless_acked(conn, nid, status=STATUS_UNCERTAIN,
                                       last_error=f"接收端不可达或回执丢失（{exc.__class__.__name__}）"):
                return 200, fetch_dict(conn, nid)
            out = fetch_dict(conn, nid)
            out["note"] = "发送结果迟到：记录已凭接收端回执确认，保持已确认"
            return 200, out

        # 3) 只有接收端 2xx 回执且内容一致才算送达
        ignored_late = False
        if resp.status_code in (200, 201):
            receipt = resp.json()
            if receipt.get("content_hash") == row["content_hash"]:
                set_fields(conn, nid, status=STATUS_ACKED, last_error=None,
                           receipt_id=receipt.get("id"), receipt_at=receipt.get("received_at"))
            else:
                ignored_late = not set_fields_unless_acked(
                    conn, nid, status=STATUS_CONFLICT, last_error="回执内容与本地登记不一致")
        elif resp.status_code == 409:
            detail = resp.json().get("detail", "接收端已存在不同内容")
            ignored_late = not set_fields_unless_acked(conn, nid, status=STATUS_CONFLICT, last_error=detail)
        else:
            ignored_late = not set_fields_unless_acked(
                conn, nid, status=STATUS_UNCERTAIN, last_error=f"接收端返回 {resp.status_code}，回执缺失")
        out = fetch_dict(conn, nid)
        if ignored_late:
            out["note"] = "发送结果迟到：记录已凭接收端回执确认，保持已确认"
        return 200, out
    finally:
        conn.close()


def do_reconcile(nid: int) -> tuple[int, dict]:
    """凭接收端回执核对一条通知的真实状态。"""
    conn = connect()
    try:
        row = conn.execute("SELECT * FROM notifications WHERE id=?", (nid,)).fetchone()
        if row is None:
            return 404, {"detail": "通知不存在"}
        try:
            resp = httpx.get(
                f"{RECEIVER_URL}/api/receipts",
                params={"env": row["env"], "release_no": row["release_no"]},
                timeout=HTTP_TIMEOUT,
            )
        except httpx.HTTPError:
            # 接收端暂不可查：保持现状（待核仍为待核），绝不虚报成功；
            # 已凭回执确认的记录不被迟到/失败的核对结果改动
            set_fields_unless_acked(conn, nid, last_error="核对待定：接收端暂不可达")
            out = fetch_dict(conn, nid)
            out["note"] = "接收端暂不可达，状态保持不变"
            return 200, out

        if resp.status_code == 404:
            # 接收端明确无此记录：未送达，可安全重发（已核实回执不在此列）
            if row["status"] == STATUS_UNCERTAIN:
                set_fields_unless_acked(conn, nid, status=STATUS_PENDING, last_error=None)
            out = fetch_dict(conn, nid)
            if out["status"] == STATUS_ACKED:
                out["note"] = "已凭接收端回执确认，保持已确认"
            else:
                out["note"] = "接收端无此记录，可安全重发"
            return 200, out
        if resp.status_code == 200:
            receipt = resp.json()
            if receipt.get("content_hash") == row["content_hash"]:
                set_fields(conn, nid, status=STATUS_ACKED, last_error=None,
                           receipt_id=receipt.get("id"), receipt_at=receipt.get("received_at"))
                return 200, fetch_dict(conn, nid)
            ignored = not set_fields_unless_acked(
                conn, nid, status=STATUS_CONFLICT,
                last_error="接收端已存在同环境同发布号的不同内容")
            out = fetch_dict(conn, nid)
            if ignored:
                out["note"] = "已凭接收端回执确认；接收端现存内容与之相悖，需人工核查"
            return 200, out

        set_fields_unless_acked(conn, nid, last_error=f"核对失败：接收端返回 {resp.status_code}")
        return 200, fetch_dict(conn, nid)
    finally:
        conn.close()


def reconcile_all_open() -> int:
    """核对所有未结案（待核/待发送）记录，返回处理条数。"""
    conn = connect()
    try:
        rows = conn.execute(
            "SELECT id FROM notifications WHERE status IN (?, ?)",
            (STATUS_UNCERTAIN, STATUS_PENDING),
        ).fetchall()
    finally:
        conn.close()
    for r in rows:
        do_reconcile(r["id"])
    return len(rows)


# ---------------- 灾后恢复：从接收端回执快照重建本地台账 ----------------

def fetch_receiver_snapshot(simulate: str | None) -> tuple[int, dict]:
    """读取接收端同一已提交快照。返回 (HTTP 状态, 快照或错误体)。"""
    params = {}
    if simulate == "incomplete_snapshot":
        params["simulate"] = "incomplete"  # 演示用故障注入：让接收端给出不完整快照
    try:
        resp = httpx.get(f"{RECEIVER_URL}/api/receipts/snapshot",
                         params=params, timeout=HTTP_TIMEOUT + 5)
    except httpx.HTTPError as exc:
        return 502, {"detail": f"接收端不可达（{exc.__class__.__name__}），未做任何恢复", "changed": 0}
    if resp.status_code != 200:
        return 502, {"detail": f"接收端快照接口返回 {resp.status_code}，未做任何恢复", "changed": 0}
    try:
        snap = resp.json()
    except ValueError:
        return 422, {"detail": "回执快照无法解析，未做任何恢复", "changed": 0}
    return 200, snap


def _is_int(v) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def validate_snapshot(snap) -> tuple[list | None, str | None]:
    """核实回执快照的完整性与内容：完整才允许恢复，否则整次拒绝。"""
    if not isinstance(snap, dict):
        return None, "快照格式非法"
    items, max_id, count = snap.get("items"), snap.get("max_receipt_id"), snap.get("count")
    if not isinstance(items, list) or not _is_int(max_id) or not _is_int(count):
        return None, "快照缺少必要字段（items / max_receipt_id / count）"
    if count != len(items):
        return None, f"快照不完整：声明 {count} 条，实收 {len(items)} 条"
    seen_ids, seen_keys = set(), set()
    computed_max = 0
    for it in items:
        if not isinstance(it, dict):
            return None, "快照内含非法回执条目"
        rid, env, rel = it.get("id"), it.get("env"), it.get("release_no")
        result, ch, at = it.get("result"), it.get("content_hash"), it.get("received_at")
        if (not _is_int(rid) or rid <= 0 or not isinstance(env, str) or not env
                or not isinstance(rel, str) or not rel or not isinstance(result, str) or not result
                or not isinstance(ch, str) or not ch or not isinstance(at, str) or not at):
            return None, f"回执 #{rid} 字段缺失或非法"
        if rid in seen_ids:
            return None, f"回执号 #{rid} 重复"
        if (env, rel) in seen_keys:
            return None, f"同键回执重复：{env}/{rel}"
        if content_hash(env, rel, result) != ch:
            return None, f"回执 #{rid}（{env}/{rel}）内容校验失败"
        seen_ids.add(rid)
        seen_keys.add((env, rel))
        computed_max = max(computed_max, rid)
    if computed_max != max_id:
        return None, f"快照不完整：最大回执号 {max_id} 与实收内容不符"
    return items, None


def apply_recovery(items: list, simulate: str | None) -> tuple[int, dict]:
    """把已核实的快照事务性应用到本地库：全部生效或整体回滚，不留半份恢复。

    - 本地无记录 → 按回执补建（状态已确认，保留原回执号）；
    - 本地同内容 → 确认（补齐回执号；不触碰 attempt_count 等较新的本地更新）；
    - 同键异内容 → 整次拒绝，不覆盖原记录。
    """
    conn = connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        inserted = confirmed = unchanged = 0
        conflicts = []
        try:
            for it in items:
                row = conn.execute(
                    "SELECT * FROM notifications WHERE env=? AND release_no=?",
                    (it["env"], it["release_no"]),
                ).fetchone()
                if row is None:
                    now = now_iso()
                    conn.execute(
                        """INSERT INTO notifications
                           (env, release_no, result, content_hash, status, attempt_count,
                            receipt_id, receipt_at, last_error, created_at, updated_at)
                           VALUES (?,?,?,?,?,0,?,?,NULL,?,?)""",
                        (it["env"], it["release_no"], it["result"], it["content_hash"],
                         STATUS_ACKED, it["id"], it["received_at"], now, now),
                    )
                    inserted += 1
                elif row["content_hash"] == it["content_hash"]:
                    if row["status"] != STATUS_ACKED or row["receipt_id"] != it["id"]:
                        conn.execute(
                            """UPDATE notifications SET status=?, receipt_id=?, receipt_at=?,
                               last_error=NULL, updated_at=? WHERE id=?""",
                            (STATUS_ACKED, it["id"], it["received_at"], now_iso(), row["id"]),
                        )
                        confirmed += 1
                    else:
                        unchanged += 1
                else:
                    conflicts.append({
                        "env": it["env"], "release_no": it["release_no"], "receipt_id": it["id"],
                        "local_result": row["result"], "receipt_result": it["result"],
                    })
            if conflicts:
                conn.execute("ROLLBACK")
                return 409, {
                    "detail": f"发现 {len(conflicts)} 条同键异内容，整次恢复已拒绝，未改动任何记录",
                    "conflicts": conflicts, "changed": 0,
                }
            if simulate == "write_failure":
                # 演示用故障注入：提交前本地写入失败，验证整体回滚
                raise sqlite3.OperationalError("模拟故障：本地写入失败")
            conn.execute("COMMIT")
        except sqlite3.Error:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        return 200, {
            "ok": True, "inserted": inserted, "confirmed": confirmed,
            "unchanged": unchanged, "recovered": inserted + confirmed,
        }
    except sqlite3.Error as exc:
        return 500, {"detail": f"本地写入失败，已整体回滚，未留下部分恢复：{exc}", "changed": 0}
    finally:
        conn.close()


def _startup_reconcile() -> None:
    """发送端重启后主动核对所有待核记录：只凭接收端回执定案。"""
    time.sleep(2)  # 等待接收端就绪
    try:
        n = reconcile_all_open()
        print(f"[startup] 重启核对完成，共处理 {n} 条待核/待发送记录", flush=True)
    except Exception as exc:  # noqa: BLE001 - 启动核对失败不致命，可稍后手动核对
        print(f"[startup] 重启核对失败（可稍后手动核对）: {exc}", flush=True)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    if STARTUP_RECONCILE:
        threading.Thread(target=_startup_reconcile, daemon=True).start()
    yield


app = FastAPI(title="发布值班发送端", lifespan=lifespan)


class NotificationIn(BaseModel):
    env: str
    release_no: str
    result: str


@app.get("/api/health")
def health():
    return {"ok": True}


@app.post("/api/notifications")
def create_notification(body: NotificationIn):
    """登记通知。同 (env, release_no) 同内容幂等去重，内容不同报 409 冲突。"""
    env, release_no, result = body.env.strip(), body.release_no.strip(), body.result.strip()
    if not env or not release_no or not result:
        return JSONResponse(status_code=400, content={"detail": "env / release_no / result 均不能为空"})
    if len(env) > 64 or len(release_no) > 64 or len(result) > 64:
        return JSONResponse(status_code=400, content={"detail": "字段长度不能超过 64 字符"})

    ch = content_hash(env, release_no, result)
    conn = connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute(
                "SELECT * FROM notifications WHERE env=? AND release_no=?", (env, release_no)
            ).fetchone()
            if row is not None:
                conn.execute("COMMIT")
                if row["content_hash"] == ch:
                    out = row_to_dict(row)
                    out["deduplicated"] = True
                    return JSONResponse(status_code=200, content=out)
                return JSONResponse(status_code=409, content={
                    "detail": "相同环境与发布号已存在不同内容",
                    "existing": row_to_dict(row),
                })
            now = now_iso()
            cur = conn.execute(
                """INSERT INTO notifications
                   (env, release_no, result, content_hash, status, attempt_count, created_at, updated_at)
                   VALUES (?,?,?,?,?,0,?,?)""",
                (env, release_no, result, ch, STATUS_PENDING, now, now),
            )
            nid = cur.lastrowid
            conn.execute("COMMIT")
        except sqlite3.Error:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        return JSONResponse(status_code=201, content=fetch_dict(conn, nid))
    except sqlite3.Error as exc:
        return JSONResponse(status_code=500, content={"detail": f"本地写入失败：{exc}"})
    finally:
        conn.close()


@app.get("/api/notifications")
def list_notifications():
    conn = connect()
    try:
        rows = conn.execute("SELECT * FROM notifications ORDER BY id DESC").fetchall()
        return {"items": [row_to_dict(r) for r in rows]}
    finally:
        conn.close()


@app.post("/api/notifications/{nid}/send")
def send_notification(nid: int, simulate: str | None = Query(default=None)):
    if simulate is not None and simulate not in VALID_SIMULATE:
        return JSONResponse(status_code=400, content={"detail": f"simulate 仅支持：{sorted(VALID_SIMULATE)}"})
    code, payload = do_send(nid, simulate)
    return JSONResponse(status_code=code, content=payload)


@app.post("/api/notifications/{nid}/reconcile")
def reconcile_notification(nid: int):
    code, payload = do_reconcile(nid)
    return JSONResponse(status_code=code, content=payload)


@app.post("/api/reconcile-all")
def reconcile_all_endpoint():
    n = reconcile_all_open()
    return {"reconciled": n}


@app.post("/api/recover")
def recover_from_receiver(simulate: str | None = Query(default=None)):
    """灾后恢复：读取接收端同一已提交快照，核实回执内容后补建/确认本地记录。

    - 同键异内容 → 409，整次拒绝，不覆盖原记录；
    - 接收端不可达 / 回执不完整 / 本地写入失败 → 不留下半份恢复；
    - 幂等：重跑可补入后来入账的回执且不重复。
    simulate（仅演示故障注入）：incomplete_snapshot（接收端给不完整快照）/
    write_failure（本地写入在提交前失败）。
    """
    if simulate is not None and simulate not in VALID_RECOVER_SIMULATE:
        return JSONResponse(status_code=400,
                            content={"detail": f"simulate 仅支持：{sorted(VALID_RECOVER_SIMULATE)}"})
    code, snap = fetch_receiver_snapshot(simulate)
    if code != 200:
        return JSONResponse(status_code=code, content=snap)
    items, err = validate_snapshot(snap)
    if err:
        return JSONResponse(status_code=422,
                            content={"detail": f"回执快照未通过校验：{err}；未做任何恢复", "changed": 0})
    code, result = apply_recovery(items, simulate)
    if code == 200:
        result["max_receipt_id"] = snap["max_receipt_id"]
        result["snapshot_count"] = snap["count"]
    return JSONResponse(status_code=code, content=result)


@app.post("/api/admin/reset")
def admin_reset():
    """清空本地台账（演示/自测专用，需 ALLOW_RESET=1）。用于模拟数据卷损坏后的空库。"""
    if not ALLOW_RESET:
        return JSONResponse(status_code=403, content={"detail": "未启用重置：请设 ALLOW_RESET=1（仅演示/自测）"})
    conn = connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("DELETE FROM notifications")
        conn.execute("COMMIT")
    except sqlite3.Error as exc:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        return JSONResponse(status_code=500, content={"detail": f"重置失败：{exc}"})
    finally:
        conn.close()
    return {"ok": True}


@app.get("/")
def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))
