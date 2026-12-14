#!/usr/bin/env python3
"""Wildberries Seller MCP server (stdio, stdlib only).

Read + guarded write access to a Wildberries seller cabinet through the
official Seller API (dev.wildberries.ru).

Design rules:
  * every write tool defaults to DRY RUN and only writes with apply=True;
  * the token is read from a file, never from argv, and never logged;
  * all write attempts are recorded in a local SQLite audit log.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import sqlite3
import sys
import threading
import time
import traceback
import urllib.error
import urllib.request

SERVER_NAME = "wbseller"
SERVER_VERSION = "0.1.0"
PROTOCOL_VERSION = "2024-11-05"

HOME = os.path.join(os.path.expanduser("~"), ".wb-seller")
TOKEN_FILE = os.environ.get("WB_SELLER_TOKEN_FILE") or os.path.join(HOME, "token")
STATE_DB = os.environ.get("WB_SELLER_STATE") or os.path.join(HOME, "state.db")

HOST_COMMON = "https://common-api.wildberries.ru"
HOST_CONTENT = "https://content-api.wildberries.ru"
HOST_PRICES = "https://discounts-prices-api.wildberries.ru"
HOST_MARKET = "https://marketplace-api.wildberries.ru"
HOST_FEEDBACKS = "https://feedbacks-api.wildberries.ru"
HOST_STAT = "https://statistics-api.wildberries.ru"

# Verified against the live cabinet: the discounts-prices API returns whole
# RUBLES (an order whose priceWithDisc was 700 came back as price=700), so no
# kopecks conversion must be applied on read or write.
RUB = 1.0

_log_lock = threading.Lock()


def log(msg: str) -> None:
    with _log_lock:
        sys.stderr.write("[wbseller] %s\n" % msg)
        sys.stderr.flush()


# --------------------------------------------------------------------------
# HTTP
# --------------------------------------------------------------------------

class WBError(Exception):
    def __init__(self, status: int, payload):
        self.status = status
        self.payload = payload
        super().__init__("HTTP %s: %s" % (status, _short(payload)))

    def as_dict(self) -> dict:
        return {"http_status": self.status, "detail": self.payload}


def _short(value, limit: int = 400) -> str:
    try:
        text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    except Exception:
        text = str(value)
    text = " ".join(text.split())
    return text[:limit]


def _token() -> str:
    token = os.environ.get("WB_SELLER_TOKEN")
    if token:
        return token.strip()
    try:
        with open(TOKEN_FILE, "r", encoding="utf-8") as handle:
            token = handle.read().strip()
    except FileNotFoundError:
        raise WBError(0, "Токен не найден: создай файл %s или задай WB_SELLER_TOKEN" % TOKEN_FILE)
    if not token:
        raise WBError(0, "Файл токена пуст: %s" % TOKEN_FILE)
    return token


_host_gate: dict[str, float] = {}
_gate_lock = threading.Lock()


def _pace(url: str, min_gap: float = 0.25) -> None:
    host = url.split("/")[2]
    with _gate_lock:
        now = time.monotonic()
        last = _host_gate.get(host, 0.0)
        wait = last + min_gap - now
        if wait > 0:
            time.sleep(min(wait, 5.0))
        _host_gate[host] = time.monotonic()


def request(method: str, url: str, body=None, timeout: float = 60.0, retries: int = 2):
    data = None
    headers = {"Authorization": _token(), "Accept": "application/json"}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"

    for attempt in range(retries + 1):
        _pace(url)
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read()
                return json.loads(raw) if raw else None
        except urllib.error.HTTPError as exc:
            raw = exc.read()
            try:
                payload = json.loads(raw)
            except Exception:
                payload = raw.decode("utf-8", "replace")
            if exc.code in (429, 500, 502, 503, 504) and attempt < retries:
                time.sleep(1.5 * (attempt + 1))
                continue
            raise WBError(exc.code, payload)
        except urllib.error.URLError as exc:
            if attempt < retries:
                time.sleep(1.5 * (attempt + 1))
                continue
            raise WBError(0, "Сеть недоступна: %s" % exc)
    raise WBError(0, "Запрос не выполнен")


def get_json(url: str):
    return request("GET", url)


def post_json(url: str, body):
    return request("POST", url, body)


def put_json(url: str, body):
    return request("PUT", url, body)


# --------------------------------------------------------------------------
# Local state
# --------------------------------------------------------------------------

def db() -> sqlite3.Connection:
    os.makedirs(HOME, exist_ok=True)
    conn = sqlite3.connect(STATE_DB, timeout=15)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    with db() as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS costs (
                nm_id      INTEGER PRIMARY KEY,
                cost_rub   REAL NOT NULL,
                extra_rub  REAL NOT NULL DEFAULT 0,
                note       TEXT,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS audit (
                ts      TEXT NOT NULL,
                tool    TEXT NOT NULL,
                payload TEXT,
                outcome TEXT
            );
            CREATE TABLE IF NOT EXISTS kv (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS price_history (
                nm_id      INTEGER NOT NULL,
                ts         TEXT NOT NULL,
                price_rub  REAL,
                discount   REAL,
                source     TEXT
            );
            CREATE INDEX IF NOT EXISTS price_history_nm ON price_history(nm_id, ts);
            """
        )


def kv_get(key: str, default=None):
    with db() as conn:
        row = conn.execute("SELECT value FROM kv WHERE key = ?", (key,)).fetchone()
    if row is None:
        return default
    try:
        return json.loads(row["value"])
    except Exception:
        return row["value"]


def kv_set(key: str, value) -> None:
    with db() as conn:
        conn.execute(
            "INSERT INTO kv(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, json.dumps(value, ensure_ascii=False)),
        )


def audit(tool: str, payload, outcome: str) -> None:
    try:
        with db() as conn:
            conn.execute(
                "INSERT INTO audit(ts, tool, payload, outcome) VALUES(?,?,?,?)",
                (dt.datetime.now().isoformat(timespec="seconds"), tool, _short(payload, 2000), outcome),
            )
    except Exception as exc:  # never fail a tool because the audit log is broken
        log("audit write failed: %s" % exc)


# --------------------------------------------------------------------------
# API helpers
# --------------------------------------------------------------------------

def seller_info() -> dict:
    return get_json(HOST_COMMON + "/api/v1/seller-info")


def warehouses() -> list:
    return get_json(HOST_MARKET + "/api/v3/warehouses") or []


def commission_map() -> dict:
    """subjectID -> commission percent (marketplace model)."""
    payload = get_json(HOST_COMMON + "/api/v1/tariffs/commission?locale=ru")
    result = {}
    for row in (payload or {}).get("report") or []:
        subject = row.get("subjectID")
        value = row.get("kgvpMarketplace")
        if subject is not None and value is not None:
            result[int(subject)] = float(value)
    return result


def price_for(nm_id: int) -> dict | None:
    """Current price row for one nmID (kopecks as returned by the API)."""
    payload = get_json("%s/api/v2/list/goods/filter?limit=1&offset=0&filterNmID=%d" % (HOST_PRICES, int(nm_id)))
    goods = ((payload or {}).get("data") or {}).get("listGoods") or []
    for item in goods:
        if int(item.get("nmID") or 0) == int(nm_id):
            sizes = item.get("sizes") or []
            return {
                "vendor_code": item.get("vendorCode"),
                "price": sizes[0].get("price") if sizes else None,
                "discounted": sizes[0].get("discountedPrice") if sizes else None,
                "discount": item.get("discount"),
            }
    return None


def find_card(nm_id: int, vendor_code: str | None = None) -> dict | None:
    """Read one card by nmID (the content API filters on nmID directly)."""
    payload = post_json(
        HOST_CONTENT + "/content/v2/get/cards/list",
        {"settings": {"cursor": {"limit": 10}, "filter": {"withPhoto": -1, "nmID": int(nm_id)}}},
    )
    for card in (payload or {}).get("cards") or []:
        if int(card.get("nmID") or 0) == int(nm_id):
            return card
    return None


def card_label(card: dict) -> str:
    return card.get("vendorCode") or str(card.get("nmID"))


# --------------------------------------------------------------------------
# Tools: account / catalogue
# --------------------------------------------------------------------------

def tool_wb_account(args: dict) -> dict:
    info = seller_info()
    whs = warehouses()
    counts = get_json(HOST_FEEDBACKS + "/api/v1/feedbacks/count-unanswered")
    unanswered = ((counts or {}).get("data") or {}).get("countUnanswered")
    return {
        "seller": info,
        "warehouses": [
            {
                "id": w.get("id"),
                "name": w.get("name"),
                "office_id": w.get("officeId"),
                "delivery_type": w.get("deliveryType"),
            }
            for w in whs
        ],
        "unanswered_feedbacks": unanswered,
    }


def tool_wb_warehouses(args: dict) -> dict:
    return {"warehouses": warehouses()}


def tool_wb_cards_list(args: dict) -> dict:
    limit = max(1, min(int(args.get("limit") or 20), 100))
    settings: dict = {"cursor": {"limit": limit}, "filter": {"withPhoto": int(args.get("with_photo", -1))}}
    if args.get("text_search"):
        settings["filter"]["textSearch"] = str(args["text_search"])
    if args.get("cursor_updated_at") and args.get("cursor_nm_id"):
        settings["cursor"]["updatedAt"] = str(args["cursor_updated_at"])
        settings["cursor"]["nmID"] = int(args["cursor_nm_id"])

    payload = post_json(HOST_CONTENT + "/content/v2/get/cards/list", {"settings": settings}) or {}
    cards = payload.get("cards") or []
    rows = []
    for card in cards:
        rows.append(
            {
                "nm_id": card.get("nmID"),
                "vendor_code": card.get("vendorCode"),
                "title": card.get("title"),
                "brand": card.get("brand"),
                "subject": card.get("subjectName"),
                "updated_at": card.get("updatedAt"),
                "barcodes": [s.get("skus") or [] for s in (card.get("sizes") or [])],
            }
        )
    return {"count": len(rows), "cards": rows, "cursor": payload.get("cursor")}


def _card_public(card: dict) -> dict:
    return {
        "nm_id": card.get("nmID"),
        "vendor_code": card.get("vendorCode"),
        "title": card.get("title"),
        "description": card.get("description"),
        "brand": card.get("brand"),
        "dimensions": card.get("dimensions"),
        "characteristics": card.get("characteristics"),
        "sizes": card.get("sizes"),
    }


def tool_wb_card_get(args: dict) -> dict:
    nm_id = int(args["nm_id"])
    card = find_card(nm_id)
    if card is None:
        raise WBError(404, "Карточка nmID=%s не найдена в кабинете" % nm_id)
    return _card_public(card)


def tool_wb_card_update(args: dict) -> dict:
    nm_id = int(args["nm_id"])
    apply_change = bool(args.get("apply"))
    card = find_card(nm_id)
    if card is None:
        raise WBError(404, "Карточка nmID=%s не найдена" % nm_id)

    patch = {}
    for field in ("title", "description", "brand", "dimensions", "characteristics"):
        if args.get(field) is not None:
            patch[field] = args[field]
    if not patch:
        raise WBError(400, "Нечего менять: укажи title/description/brand/dimensions/characteristics")

    before = {key: card.get(key) for key in patch}
    body = [dict({"nmID": nm_id, "vendorCode": card.get("vendorCode")}, **patch)]

    if not apply_change:
        return {
            "mode": "dry_run",
            "nm_id": nm_id,
            "vendor_code": card.get("vendorCode"),
            "changes": {key: {"before": before[key], "after": patch[key]} for key in patch},
            "payload": body,
            "note": "Ничего не отправлено. Повтори с apply=true, чтобы записать.",
        }

    audit("wb_card_update", {"nm_id": nm_id, "fields": list(patch)}, "apply")
    result = post_json(HOST_CONTENT + "/content/v2/cards/update", body)
    rows = (result or {}).get("data") or (result if isinstance(result, list) else [])
    return {
        "mode": "applied",
        "nm_id": nm_id,
        "api_response": result,
        "updated": [r for r in rows if not r.get("errorText")] if isinstance(rows, list) else [],
        "failed": [r for r in rows if r.get("errorText")] if isinstance(rows, list) else [],
    }


# --------------------------------------------------------------------------
# Tools: prices
# --------------------------------------------------------------------------

def tool_wb_prices_list(args: dict) -> dict:
    limit = max(1, min(int(args.get("limit") or 100), 1000))
    offset = max(0, int(args.get("offset") or 0))
    wanted = args.get("nm_ids")

    if wanted:
        rows = []
        for nm_id in [int(x) for x in wanted][:50]:
            item = price_for(nm_id)
            if not item:
                continue
            price, discounted = item.get("price"), item.get("discounted")
            rows.append(
                {
                    "nm_id": nm_id,
                    "vendor_code": item.get("vendor_code"),
                    "price_rub": None if price is None else round(price / RUB, 2),
                    "discount_percent": item.get("discount"),
                    "final_price_rub": None if discounted is None else round(discounted / RUB, 2),
                }
            )
        return {"count": len(rows), "prices": rows, "filter": "nm_ids"}

    payload = get_json("%s/api/v2/list/goods/filter?limit=%d&offset=%d" % (HOST_PRICES, limit, offset))
    goods = ((payload or {}).get("data") or {}).get("listGoods") or []

    rows = []
    for item in goods:
        sizes = item.get("sizes") or []
        price = sizes[0].get("price") if sizes else None
        discounted = sizes[0].get("discountedPrice") if sizes else None
        rows.append(
            {
                "nm_id": item.get("nmID"),
                "vendor_code": item.get("vendorCode"),
                "price_rub": None if price is None else round(price / RUB, 2),
                "discount_percent": item.get("discount"),
                "final_price_rub": None if discounted is None else round(discounted / RUB, 2),
            }
        )
    return {"count": len(rows), "prices": rows, "offset": offset, "limit": limit}


def tool_wb_prices_set(args: dict) -> dict:
    items = args.get("items") or []
    if not items:
        raise WBError(400, "items пуст")
    apply_change = bool(args.get("apply"))
    allow_big = bool(args.get("allow_big_change"))

    plan, problems = [], []
    for item in items:
        nm_id = int(item["nm_id"])
        price_rub = item.get("price_rub")
        discount = item.get("discount")
        current = price_for(nm_id)
        if current is None:
            problems.append({"nm_id": nm_id, "problem": "не найден в списке цен кабинета"})
            continue
        if price_rub is None and discount is None:
            problems.append({"nm_id": nm_id, "problem": "не указаны ни price_rub, ни discount"})
            continue
        new_price_rub = float(price_rub) if price_rub is not None else (current["price"] or 0) / RUB
        if new_price_rub <= 0:
            problems.append({"nm_id": nm_id, "problem": "цена должна быть больше нуля"})
            continue
        old_price_rub = (current["price"] or 0) / RUB
        delta_percent = round((new_price_rub - old_price_rub) / old_price_rub * 100, 1) if old_price_rub else None
        if delta_percent is not None and abs(delta_percent) > 50 and not allow_big:
            problems.append(
                {
                    "nm_id": nm_id,
                    "problem": "изменение %.1f%% больше 50%%; нужен allow_big_change=true" % delta_percent,
                }
            )
            continue
        plan.append(
            {
                "nm_id": nm_id,
                "vendor_code": current.get("vendor_code"),
                "old_price_rub": round(old_price_rub, 2),
                "new_price_rub": round(new_price_rub, 2),
                "delta_percent": delta_percent,
                "discount": discount if discount is not None else current.get("discount"),
                "payload": {
                    "nmID": nm_id,
                    "price": int(round(new_price_rub * RUB)),
                    "discount": int(discount if discount is not None else (current.get("discount") or 0)),
                },
            }
        )

    if problems:
        return {"mode": "refused", "problems": problems, "plan": plan}
    if not apply_change:
        return {"mode": "dry_run", "count": len(plan), "changes": plan, "note": "Ничего не отправлено. apply=true — записать."}

    audit("wb_prices_set", plan, "apply")
    payload = [p["payload"] for p in plan]
    try:
        result = post_json(HOST_PRICES + "/api/v2/upload/task", {"data": payload})
    except WBError as exc:
        text = exc.payload if isinstance(exc.payload, str) else json.dumps(exc.payload, ensure_ascii=False)
        if "already set" in text.lower():
            return {"mode": "no_changes", "count": len(plan), "changes": plan, "api_response": exc.payload}
        raise
    return {"mode": "applied", "count": len(plan), "changes": plan, "api_response": result}


def tool_wb_prices_task_status(args: dict) -> dict:
    upload_id = int(args["upload_id"])
    payload = get_json("%s/api/v2/history/tasks?uploadID=%d" % (HOST_PRICES, upload_id))
    return {"upload_id": upload_id, "api_response": payload}


# --------------------------------------------------------------------------
# Tools: stocks
# --------------------------------------------------------------------------

def _resolve_barcodes(nm_ids: list[int], limit: int = 1000) -> tuple[list[str], list[int]]:
    barcodes, missing = [], []
    for nm_id in nm_ids[:limit]:
        card = find_card(int(nm_id))
        if card is None:
            missing.append(nm_id)
            continue
        for size in card.get("sizes") or []:
            barcodes.extend(size.get("skus") or [])
    return barcodes, missing


def _stocks_read(warehouse_id: int, skus: list[str]) -> list:
    rows = []
    for start in range(0, len(skus), 1000):
        chunk = skus[start:start + 1000]
        payload = post_json(
            "%s/api/v3/stocks/%d" % (HOST_MARKET, warehouse_id), {"skus": chunk}
        )
        rows.extend((payload or {}).get("stocks") or [])
    return rows


def tool_wb_stocks_get(args: dict) -> dict:
    warehouse_id = args.get("warehouse_id")
    skus = [str(s) for s in (args.get("skus") or [])]
    nm_ids = [int(n) for n in (args.get("nm_ids") or [])]
    missing: list[int] = []
    if nm_ids:
        resolved, missing = _resolve_barcodes(nm_ids)
        skus.extend(resolved)
    if not skus:
        raise WBError(400, "Нужны skus (штрихкоды) или nm_ids")
    if warehouse_id is None:
        whs = warehouses()
        if not whs:
            raise WBError(404, "В кабинете нет складов")
        warehouse_id = whs[0].get("id")
    rows = _stocks_read(int(warehouse_id), skus)
    return {
        "warehouse_id": int(warehouse_id),
        "count": len(rows),
        "stocks": rows,
        "unresolved_nm_ids": missing,
    }


def tool_wb_stocks_set(args: dict) -> dict:
    items = args.get("items") or []
    if not items:
        raise WBError(400, "items пуст")
    if len(items) > 1000:
        raise WBError(400, "Не больше 1000 позиций за запрос")
    warehouse_id = args.get("warehouse_id")
    if warehouse_id is None:
        whs = warehouses()
        if not whs:
            raise WBError(404, "В кабинете нет складов")
        warehouse_id = whs[0].get("id")
    apply_change = bool(args.get("apply"))

    resolved_map: dict[int, list[str]] = {}
    missing: list[int] = []
    for item in items:
        if not item.get("sku") and item.get("nm_id"):
            nm = int(item["nm_id"])
            got, _miss = _resolve_barcodes([nm])
            resolved_map[nm] = got
            if not got:
                missing.append(nm)

    payload, plan = [], []
    for item in items:
        sku = item.get("sku")
        if not sku and item.get("nm_id"):
            skus = resolved_map.get(int(item["nm_id"])) or []
            sku = skus[0] if skus else None
            if not sku:
                continue
        amount = int(item.get("amount", 0))
        if amount < 0:
            raise WBError(400, "amount не может быть отрицательным")
        payload.append({"sku": str(sku), "amount": amount})
        plan.append({"sku": str(sku), "amount": amount})

    if not payload:
        raise WBError(400, "Ни одна позиция не разрешилась в штрихкод (skus/unresolved_nm_ids=%s)" % missing)
    current = {row.get("sku"): row.get("amount") for row in _stocks_read(int(warehouse_id), [p["sku"] for p in payload])}
    for row in plan:
        row["current_amount"] = current.get(row["sku"])

    if not apply_change:
        return {
            "mode": "dry_run",
            "warehouse_id": int(warehouse_id),
            "changes": plan,
            "unresolved_nm_ids": missing,
            "note": "Ничего не отправлено. apply=true — записать.",
        }

    audit("wb_stocks_set", {"warehouse_id": warehouse_id, "plan": plan}, "apply")
    put_json("%s/api/v3/stocks/%d" % (HOST_MARKET, int(warehouse_id)), {"stocks": payload})
    return {"mode": "applied", "warehouse_id": int(warehouse_id), "count": len(payload), "changes": plan}


# --------------------------------------------------------------------------
# Tools: feedbacks
# --------------------------------------------------------------------------

def feedbacks_fetch(is_answered: bool = False, take: int = 20, skip: int = 0, order: str = "dateDesc",
                    date_from: str | None = None, date_to: str | None = None) -> dict:
    url = "%s/api/v1/feedbacks?isAnswered=%s&take=%d&skip=%d&order=%s" % (
        HOST_FEEDBACKS, "true" if is_answered else "false", take, skip, order)
    if date_from:
        url += "&dateFrom=%s" % date_from
    if date_to:
        url += "&dateTo=%s" % date_to
    return get_json(url) or {}


def feedback_row(fb: dict) -> dict:
    details = fb.get("productDetails") or {}
    return {
        "id": fb.get("id"),
        "created": fb.get("createdDate"),
        "rating": fb.get("productValuation"),
        "text": fb.get("text"),
        "pros": fb.get("pros"),
        "cons": fb.get("cons"),
        "nm_id": details.get("nmId"),
        "product": details.get("productName"),
        "article": details.get("supplierArticle"),
        "answered": bool(fb.get("answer")),
        "answer_text": (fb.get("answer") or {}).get("text"),
    }


def _norm(value) -> str:
    return str(value or "").strip().lower()


def _matches_feedback(fb: dict, article: str, nm_id) -> bool:
    details = fb.get("productDetails") or {}
    if article and _norm(details.get("supplierArticle")) != article:
        return False
    if nm_id is not None and int(details.get("nmId") or 0) != int(nm_id):
        return False
    return True


def tool_wb_feedbacks_list(args: dict) -> dict:
    take = max(1, min(int(args.get("take") or 20), 100))
    skip = max(0, int(args.get("skip") or 0))
    order = str(args.get("order") or "dateDesc")
    is_answered = bool(args.get("is_answered", False))
    valuation = args.get("rating")
    article = _norm(args.get("article"))
    nm_id = args.get("nm_id")

    if article or nm_id is not None:
        scan_limit = max(100, min(int(args.get("scan_limit") or 1000), 5000))
        matched, scanned, offset = [], 0, 0
        counts: dict = {}
        while scanned < scan_limit and len(matched) < take + skip:
            payload = feedbacks_fetch(
                is_answered=is_answered,
                take=100,
                skip=offset,
                order=order,
                date_from=args.get("date_from"),
                date_to=args.get("date_to"),
            )
            data = payload.get("data") or {}
            counts = data
            batch = data.get("feedbacks") or []
            if not batch:
                break
            for fb in batch:
                scanned += 1
                if _matches_feedback(fb, article, nm_id):
                    matched.append(fb)
            offset += len(batch)
            if len(batch) < 100:
                break
        page = matched[skip:skip + take]
        rows = [feedback_row(fb) for fb in page]
        if valuation is not None:
            rows = [r for r in rows if r["rating"] == int(valuation)]
        return {
            "filter": {"article": args.get("article"), "nm_id": nm_id},
            "scanned": scanned,
            "matched": len(matched),
            "count_unanswered": counts.get("countUnanswered"),
            "count_archive": counts.get("countArchive"),
            "count": len(rows),
            "feedbacks": rows,
        }

    payload = feedbacks_fetch(
        is_answered=is_answered,
        take=take,
        skip=skip,
        order=order,
        date_from=args.get("date_from"),
        date_to=args.get("date_to"),
    )
    data = payload.get("data") or {}
    rows = [feedback_row(fb) for fb in data.get("feedbacks") or []]
    if valuation is not None:
        rows = [r for r in rows if r["rating"] == int(valuation)]
    return {
        "count_unanswered": data.get("countUnanswered"),
        "count_archive": data.get("countArchive"),
        "count": len(rows),
        "feedbacks": rows,
    }


def tool_wb_feedback_reply(args: dict) -> dict:
    feedback_id = args["feedback_id"]
    text = (args.get("text") or "").strip()
    if len(text) < 5:
        raise WBError(400, "Текст ответа слишком короткий")
    apply_change = bool(args.get("apply"))
    target = feedbacks_fetch(is_answered=bool(args.get("is_answered", False)), take=100, skip=0)
    found = None
    for fb in ((target.get("data") or {}).get("feedbacks") or []):
        if fb.get("id") == feedback_id:
            found = fb
            break
    if not apply_change:
        return {
            "mode": "dry_run",
            "feedback": feedback_row(found) if found else None,
            "reply": text,
            "note": "Ничего не отправлено. apply=true — опубликовать ответ.",
        }
    audit("wb_feedback_reply", {"feedback_id": feedback_id, "text": text}, "apply")
    result = post_json(HOST_FEEDBACKS + "/api/v1/feedbacks/answer", {"id": feedback_id, "text": text})
    return {"mode": "applied", "feedback_id": feedback_id, "api_response": result}


def tool_wb_feedback_reply_batch(args: dict) -> dict:
    """Answer many reviews in one call; dry run unless apply is true."""
    items = args.get("items") or []
    if not items:
        raise WBError(400, "items пуст")
    if len(items) > 50:
        raise WBError(400, "Не больше 50 ответов за один вызов")
    apply_change = bool(args.get("apply"))

    planned, sent, errors = [], 0, []
    for item in items:
        feedback_id = item.get("feedback_id")
        text = (item.get("text") or "").strip()
        if not feedback_id or len(text) < 5:
            errors.append({"feedback_id": feedback_id, "error": "пустой или слишком короткий текст"})
            continue
        planned.append({"feedback_id": feedback_id, "text": text})
        if apply_change:
            try:
                post_json(HOST_FEEDBACKS + "/api/v1/feedbacks/answer", {"id": feedback_id, "text": text})
                sent += 1
                audit("wb_feedback_reply", {"feedback_id": feedback_id}, "sent")
            except WBError as exc:
                errors.append({"feedback_id": feedback_id, "error": exc.as_dict()})
            time.sleep(0.5)

    if not apply_change:
        return {
            "mode": "dry_run",
            "count": len(planned),
            "planned": planned,
            "errors": errors,
            "note": "Ничего не отправлено. apply=true — опубликовать все ответы.",
        }
    return {"mode": "applied", "count": len(planned), "sent": sent, "errors": errors}


# --------------------------------------------------------------------------
# Tools: automatic replies
# --------------------------------------------------------------------------

DEFAULT_RULES = {
    "enabled": False,
    "mode": "dry_run",
    "max_per_run": 10,
    "since_days": 30,
    "since_ts": None,
    "skip_keywords": ["верните деньги", "суд", "роспотребнадзор", "брак", "обман"],
    "templates": {
        "positive": "Спасибо за отзыв и высокую оценку! Рады, что всё подошло. Если появятся вопросы по товару — напишите нам, поможем.",
        "neutral": "Спасибо за отзыв! Подскажите, что можно улучшить, — передадим в работу и постараемся учесть.",
        "negative": "Спасибо, что написали. Жаль, что товар не оправдал ожиданий. Напишите нам в чат поддержки — разберёмся и предложим решение.",
    },
    "signature": "",
}


def get_rules() -> dict:
    rules = kv_get("autoreply_rules", None)
    if not isinstance(rules, dict):
        return json.loads(json.dumps(DEFAULT_RULES))
    merged = json.loads(json.dumps(DEFAULT_RULES))
    merged.update(rules)
    merged["templates"] = dict(DEFAULT_RULES["templates"], **(rules.get("templates") or {}))
    return merged


def tool_wb_autoreply_rules_get(args: dict) -> dict:
    return {"rules": get_rules(), "schedule": kv_get("autoreply_schedule", {"enabled": False})}


def tool_wb_autoreply_rules_set(args: dict) -> dict:
    rules = get_rules()
    for key in ("enabled", "mode", "max_per_run", "since_days", "since_ts", "skip_keywords", "signature"):
        if args.get(key) is not None:
            rules[key] = args[key]
    if args.get("templates") is not None:
        rules["templates"] = dict(rules["templates"], **args["templates"])
    kv_set("autoreply_rules", rules)
    return {"rules": rules}


def _compose_reply(rules: dict, fb: dict) -> str:
    rating = int(fb.get("productValuation") or 0)
    key = "positive" if rating >= 4 else ("neutral" if rating == 3 else "negative")
    template = (rules.get("templates") or {}).get(key) or ""
    details = fb.get("productDetails") or {}
    text = template.replace("{product}", str(details.get("productName") or "товар"))
    signature = (rules.get("signature") or "").strip()
    if signature:
        text = text.rstrip() + "\n\n" + signature
    return text


def autoreply_run(limit: int | None = None, force_apply: bool | None = None, source: str = "tool") -> dict:
    rules = get_rules()
    if not rules.get("enabled") and source != "tool":
        return {"skipped": "autoreply disabled"}
    apply_change = rules.get("mode") == "apply" if force_apply is None else bool(force_apply)
    max_per_run = int(limit or rules.get("max_per_run") or 10)
    since_ts = rules.get("since_ts")
    if since_ts:
        try:
            cutoff = dt.datetime.fromisoformat(str(since_ts).replace("Z", "+00:00")).replace(tzinfo=None)
        except Exception:
            cutoff = dt.datetime.now() - dt.timedelta(days=int(rules.get("since_days") or 30))
    else:
        cutoff = dt.datetime.now() - dt.timedelta(days=int(rules.get("since_days") or 30))
    skip_words = [w.lower() for w in (rules.get("skip_keywords") or [])]

    payload = feedbacks_fetch(is_answered=False, take=100, skip=0, order="dateDesc")
    candidates = (payload.get("data") or {}).get("feedbacks") or []

    planned, sent, skipped, errors = [], 0, [], []
    for fb in candidates:
        if len(planned) + len(skipped) >= max_per_run:
            break
        created = str(fb.get("createdDate") or "")
        try:
            created_dt = dt.datetime.fromisoformat(created.replace("Z", "+00:00")).replace(tzinfo=None)
        except Exception:
            created_dt = None
        if created_dt and created_dt < cutoff:
            continue
        text = (fb.get("text") or "").lower()
        hit = next((w for w in skip_words if w and w in text), None)
        if hit:
            skipped.append({"id": fb.get("id"), "reason": "skip_keyword:%s" % hit})
            continue
        reply = _compose_reply(rules, fb)
        entry = {"id": fb.get("id"), "rating": fb.get("productValuation"), "reply": reply}
        planned.append(entry)
        if apply_change:
            try:
                post_json(HOST_FEEDBACKS + "/api/v1/feedbacks/answer", {"id": entry["id"], "text": reply})
                sent += 1
                audit("autoreply", entry, "sent")
            except WBError as exc:
                errors.append({"id": entry["id"], "error": exc.as_dict()})
        time.sleep(0.4)

    return {
        "mode": "apply" if apply_change else "dry_run",
        "source": source,
        "unanswered_total": (payload.get("data") or {}).get("countUnanswered"),
        "planned": planned,
        "sent": sent,
        "skipped": skipped,
        "errors": errors,
    }


def tool_wb_autoreply_run(args: dict) -> dict:
    return autoreply_run(
        limit=args.get("limit"),
        force_apply=bool(args["apply"]) if args.get("apply") is not None else None,
        source="tool",
    )


def tool_wb_autoreply_schedule(args: dict) -> dict:
    schedule = kv_get("autoreply_schedule", {"enabled": False, "time": "10:00", "days": [1, 2, 3, 4, 5, 6, 7]})
    for key in ("enabled", "time", "days", "interval_hours"):
        if args.get(key) is not None:
            schedule[key] = args[key]
    kv_set("autoreply_schedule", schedule)
    return {"schedule": schedule, "note": "Расписание работает, пока запущен DSH (поток внутри MCP-сервера)."}


# --------------------------------------------------------------------------
# Tools: statistics and unit economics
# --------------------------------------------------------------------------

def tool_wb_stats_orders(args: dict) -> dict:
    date_from = args.get("date_from") or (dt.date.today() - dt.timedelta(days=7)).isoformat()
    url = "%s/api/v1/supplier/orders?dateFrom=%s" % (HOST_STAT, date_from)
    rows = get_json(url) or []
    total = sum(float(r.get("finishedPrice") or 0) for r in rows)
    return {
        "date_from": date_from,
        "rows": len(rows),
        "revenue_finished_rub": round(total, 2),
        "orders": [
            {
                "date": r.get("date"),
                "nm_id": r.get("nmId"),
                "article": r.get("supplierArticle"),
                "barcode": r.get("barcode"),
                "price_rub": r.get("priceWithDisc"),
                "finished_rub": r.get("finishedPrice"),
                "spp": r.get("spp"),
                "warehouse": r.get("warehouseName"),
                "region": r.get("regionName"),
            }
            for r in rows[: int(args.get("limit") or 50)]
        ],
    }


def tool_wb_stats_sales(args: dict) -> dict:
    date_from = args.get("date_from") or (dt.date.today() - dt.timedelta(days=7)).isoformat()
    rows = get_json("%s/api/v1/supplier/sales?dateFrom=%s" % (HOST_STAT, date_from)) or []
    total = sum(float(r.get("forPay") or 0) for r in rows)
    by_nm: dict[int, dict] = {}
    for r in rows:
        nm = r.get("nmId")
        bucket = by_nm.setdefault(nm, {"nm_id": nm, "article": r.get("supplierArticle"), "qty": 0, "for_pay_rub": 0.0})
        bucket["qty"] += 1
        bucket["for_pay_rub"] = round(bucket["for_pay_rub"] + float(r.get("forPay") or 0), 2)
    top = sorted(by_nm.values(), key=lambda x: x["for_pay_rub"], reverse=True)[: int(args.get("limit") or 20)]
    return {
        "date_from": date_from,
        "sales": len(rows),
        "for_pay_rub": round(total, 2),
        "by_nm_id": top,
    }


def tool_wb_finance_report(args: dict) -> dict:
    date_from = args.get("date_from")
    date_to = args.get("date_to") or dt.date.today().isoformat()
    if not date_from:
        raise WBError(400, "Нужен date_from (первый день недели, например 2026-11-02)")
    url = "%s/api/v5/supplier/reportDetailByPeriod?dateFrom=%s&dateTo=%s&limit=%d&rrdid=0" % (
        HOST_STAT, date_from, date_to, int(args.get("limit") or 100000))
    rows = get_json(url) or []
    agg = {
        "rows": len(rows),
        "retail_amount_rub": 0.0,
        "for_pay_rub": 0.0,
        "commission_rub": 0.0,
        "logistics_rub": 0.0,
        "storage_rub": 0.0,
        "penalty_rub": 0.0,
        "acquiring_rub": 0.0,
    }
    for r in rows:
        agg["retail_amount_rub"] += float(r.get("retail_amount") or 0)
        agg["for_pay_rub"] += float(r.get("ppvz_for_pay") or 0)
        agg["logistics_rub"] += float(r.get("delivery_rub") or 0)
        agg["storage_rub"] += float(r.get("storage_fee") or 0)
        agg["penalty_rub"] += float(r.get("penalty") or 0)
        agg["acquiring_rub"] += float(r.get("acquiring_fee") or 0)
        agg["commission_rub"] += float(r.get("ppvz_vw") or 0) + float(r.get("ppvz_vw_nds") or 0)
    for key in ("retail_amount_rub", "for_pay_rub", "commission_rub", "logistics_rub", "storage_rub",
                "penalty_rub", "acquiring_rub"):
        agg[key] = round(agg[key], 2)
    return {"date_from": date_from, "date_to": date_to, "totals": agg}


def tool_wb_cost_set(args: dict) -> dict:
    nm_id = int(args["nm_id"])
    cost = float(args["cost_rub"])
    extra = float(args.get("extra_rub") or 0)
    with db() as conn:
        conn.execute(
            """INSERT INTO costs(nm_id, cost_rub, extra_rub, note, updated_at) VALUES(?,?,?,?,?)
               ON CONFLICT(nm_id) DO UPDATE SET cost_rub=excluded.cost_rub, extra_rub=excluded.extra_rub,
                                                note=excluded.note, updated_at=excluded.updated_at""",
            (nm_id, cost, extra, args.get("note"), dt.datetime.now().isoformat(timespec="seconds")),
        )
    return {"nm_id": nm_id, "cost_rub": cost, "extra_rub": extra}


def tool_wb_cost_list(args: dict) -> dict:
    with db() as conn:
        rows = conn.execute(
            "SELECT nm_id, cost_rub, extra_rub, note, updated_at FROM costs ORDER BY updated_at DESC LIMIT ?",
            (int(args.get("limit") or 100),),
        ).fetchall()
    return {"count": len(rows), "costs": [dict(r) for r in rows]}


def tool_wb_economics(args: dict) -> dict:
    """Unit economics: price, WB commission, cost, margin, breakeven."""
    limit = int(args.get("limit") or 20)
    nm_ids = args.get("nm_ids")
    with db() as conn:
        costs = {int(r["nm_id"]): dict(r) for r in conn.execute("SELECT * FROM costs").fetchall()}
    commissions = commission_map()

    wanted = [int(n) for n in nm_ids] if nm_ids else list(costs.keys())[:limit]
    rows = []
    for nm_id in wanted:
        price = price_for(nm_id)
        if not price:
            continue
        card = find_card(nm_id)
        subject_id = card.get("subjectID") if card else None
        commission = commissions.get(int(subject_id)) if subject_id is not None else None
        price_rub = (price.get("price") or 0) / RUB
        final_rub = (price.get("discounted") or 0) / RUB
        cost = costs.get(nm_id)
        cost_rub = float(cost["cost_rub"]) if cost else None
        extra_rub = float(cost["extra_rub"]) if cost else 0.0
        commission_rub = round(final_rub * commission / 100, 2) if commission is not None else None
        margin = None
        margin_percent = None
        if commission_rub is not None and cost_rub is not None:
            margin = round(final_rub - commission_rub - cost_rub - extra_rub, 2)
            margin_percent = round(margin / final_rub * 100, 1) if final_rub else None
        breakeven = None
        if commission is not None and cost_rub is not None and commission < 100:
            breakeven = round((cost_rub + extra_rub) / (1 - commission / 100), 2)
        rows.append(
            {
                "nm_id": nm_id,
                "vendor_code": price.get("vendor_code"),
                "subject_id": subject_id,
                "price_rub": round(price_rub, 2),
                "after_discount_rub": round(final_rub, 2),
                "discount_percent": price.get("discount"),
                "wb_commission_percent": commission,
                "commission_rub": commission_rub,
                "cost_rub": cost_rub,
                "extra_rub": extra_rub,
                "margin_rub": margin,
                "margin_percent": margin_percent,
                "breakeven_price_rub": breakeven,
            }
        )
    return {
        "count": len(rows),
        "note": "Комиссия — по категории из тарифов WB; логистика, хранение и эквайринг в margin не входят.",
        "rows": rows,
    }


# --------------------------------------------------------------------------
# Tool registry
# --------------------------------------------------------------------------

TOOLS = [
    {
        "name": "wb_account",
        "description": "Кабинет WB: продавец, склады, число SKU в списке цен, неотвеченные отзывы. Начни с этого.",
        "inputSchema": {"type": "object", "properties": {}},
        "handler": tool_wb_account,
    },
    {
        "name": "wb_warehouses",
        "description": "Склады продавца (id нужен для работы с остатками).",
        "inputSchema": {"type": "object", "properties": {}},
        "handler": tool_wb_warehouses,
    },
    {
        "name": "wb_cards_list",
        "description": "Список карточек товаров (nmID, артикул, название, бренд, категория, штрихкоды). Постранично через cursor.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "limit": {"type": "integer", "minimum": 1, "maximum": 100, "description": "Сколько карточек (по умолчанию 20)"},
                "text_search": {"type": "string", "description": "Поиск по артикулу продавца или названию"},
                "with_photo": {"type": "integer", "description": "-1 все, 0 без фото, 1 с фото"},
                "cursor_updated_at": {"type": "string", "description": "Курсор: updatedAt предыдущей страницы"},
                "cursor_nm_id": {"type": "integer", "description": "Курсор: nmID предыдущей страницы"},
            },
        },
        "handler": tool_wb_cards_list,
    },
    {
        "name": "wb_card_get",
        "description": "Полная карточка по nmID: название, описание, бренд, габариты, характеристики, размеры и штрихкоды.",
        "inputSchema": {
            "type": "object",
            "properties": {"nm_id": {"type": "integer", "description": "nmID карточки"}},
            "required": ["nm_id"],
        },
        "handler": tool_wb_card_get,
    },
    {
        "name": "wb_card_update",
        "description": "Правка карточки: title, description, brand, dimensions, characteristics. По умолчанию только показывает diff; запись — с apply=true.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "nm_id": {"type": "integer"},
                "title": {"type": "string"},
                "description": {"type": "string"},
                "brand": {"type": "string"},
                "dimensions": {"type": "object", "description": "width, height, length, weightBrutto"},
                "characteristics": {"type": "array", "description": "Список характеристик как в текущей карточке"},
                "apply": {"type": "boolean", "description": "true — записать изменения"},
            },
            "required": ["nm_id"],
        },
        "handler": tool_wb_card_update,
    },
    {
        "name": "wb_prices_list",
        "description": "Текущие цены и скидки кабинета (в рублях) с пагинацией.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "limit": {"type": "integer", "maximum": 1000},
                "offset": {"type": "integer"},
                "nm_ids": {"type": "array", "items": {"type": "integer"}, "description": "Оставить только эти nmID"},
            },
        },
        "handler": tool_wb_prices_list,
    },
    {
        "name": "wb_prices_set",
        "description": "Изменить цены и/или скидки. Dry-run по умолчанию: показывает старую и новую цену, дельту. Запись — apply=true. Скачок больше 50%% требует allow_big_change=true.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "items": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "nm_id": {"type": "integer"},
                            "price_rub": {"type": "number", "description": "Цена до скидки, рубли"},
                            "discount": {"type": "integer", "description": "Скидка продавца, %"},
                        },
                        "required": ["nm_id"],
                    },
                },
                "apply": {"type": "boolean"},
                "allow_big_change": {"type": "boolean"},
            },
            "required": ["items"],
        },
        "handler": tool_wb_prices_set,
    },
    {
        "name": "wb_prices_task_status",
        "description": "Статус задания на загрузку цен по его upload_id.",
        "inputSchema": {
            "type": "object",
            "properties": {"upload_id": {"type": "integer"}},
            "required": ["upload_id"],
        },
        "handler": tool_wb_prices_task_status,
    },
    {
        "name": "wb_stocks_get",
        "description": "Остатки FBS по складу. Принимает штрихкоды (skus) или nmID (тогда штрихкод подставляется сам).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "warehouse_id": {"type": "integer", "description": "id склада; по умолчанию первый"},
                "skus": {"type": "array", "items": {"type": "string"}},
                "nm_ids": {"type": "array", "items": {"type": "integer"}},
            },
        },
        "handler": tool_wb_stocks_get,
    },
    {
        "name": "wb_stocks_set",
        "description": "Перезаписать остатки FBS на складе (amount). Dry-run по умолчанию, запись — apply=true.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "warehouse_id": {"type": "integer"},
                "items": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "sku": {"type": "string"},
                            "nm_id": {"type": "integer"},
                            "amount": {"type": "integer", "minimum": 0},
                        },
                        "required": ["amount"],
                    },
                },
                "apply": {"type": "boolean"},
            },
            "required": ["items"],
        },
        "handler": tool_wb_stocks_set,
    },
    {
        "name": "wb_feedbacks_list",
        "description": "Отзывы: неотвеченные или архив, с оценкой, текстом, товаром. Фильтр по оценке и датам.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "is_answered": {"type": "boolean", "description": "true — архив отвеченных"},
                "take": {"type": "integer", "maximum": 100},
                "skip": {"type": "integer"},
                "order": {"type": "string", "enum": ["dateDesc", "dateAsc"]},
                "date_from": {"type": "string"},
                "date_to": {"type": "string"},
                "rating": {"type": "integer", "minimum": 1, "maximum": 5},
                "article": {"type": "string", "description": "Артикул продавца (supplierArticle), например S-IN-LEON-C2171"},
                "nm_id": {"type": "integer", "description": "Фильтр по nmID товара"},
                "scan_limit": {"type": "integer", "description": "Сколько отзывов просмотреть при фильтре по артикулу (по умолчанию 1000)"},
            },
        },
        "handler": tool_wb_feedbacks_list,
    },
    {
        "name": "wb_feedback_reply",
        "description": "Ответ на один отзыв. Dry-run по умолчанию, публикация — apply=true.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "feedback_id": {"type": "string"},
                "text": {"type": "string"},
                "apply": {"type": "boolean"},
                "is_answered": {"type": "boolean"},
            },
            "required": ["feedback_id", "text"],
        },
        "handler": tool_wb_feedback_reply,
    },
    {
        "name": "wb_feedback_reply_batch",
        "description": "Ответить сразу на несколько отзывов одним вызовом (до 50). Dry-run по умолчанию: показывает все тексты. Публикация — apply=true.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "items": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "feedback_id": {"type": "string"},
                            "text": {"type": "string"},
                        },
                        "required": ["feedback_id", "text"],
                    },
                },
                "apply": {"type": "boolean"},
            },
            "required": ["items"],
        },
        "handler": tool_wb_feedback_reply_batch,
    },
    {
        "name": "wb_autoreply_rules_get",
        "description": "Текущие правила автоответов и расписание.",
        "inputSchema": {"type": "object", "properties": {}},
        "handler": tool_wb_autoreply_rules_get,
    },
    {
        "name": "wb_autoreply_rules_set",
        "description": "Задать правила автоответов: шаблоны по оценкам, стоп-слова, лимит за прогон, режим dry_run/apply, подпись.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "enabled": {"type": "boolean"},
                "mode": {"type": "string", "enum": ["dry_run", "apply"]},
                "max_per_run": {"type": "integer"},
                "since_days": {"type": "integer"},
                "skip_keywords": {"type": "array", "items": {"type": "string"}},
                "signature": {"type": "string"},
                "templates": {
                    "type": "object",
                    "properties": {
                        "positive": {"type": "string"},
                        "neutral": {"type": "string"},
                        "negative": {"type": "string"},
                    },
                },
            },
        },
        "handler": tool_wb_autoreply_rules_set,
    },
    {
        "name": "wb_autoreply_run",
        "description": "Прогнать автоответы по неотвеченным отзывам: показывает, что будет отправлено. apply=true — отправить.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "limit": {"type": "integer"},
                "apply": {"type": "boolean"},
            },
        },
        "handler": tool_wb_autoreply_run,
    },
    {
        "name": "wb_autoreply_schedule",
        "description": "Расписание автоответов: enabled, время HH:MM, дни недели (1=Пн..7=Вс) или interval_hours для запуска каждые N часов.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "enabled": {"type": "boolean"},
                "time": {"type": "string", "description": "HH:MM по локальному времени"},
                "days": {"type": "array", "items": {"type": "integer", "minimum": 1, "maximum": 7}},
                "interval_hours": {"type": "number", "description": "Запускать каждые N часов вместо фиксированного времени"},
            },
        },
        "handler": tool_wb_autoreply_schedule,
    },
    {
        "name": "wb_stats_orders",
        "description": "Заказы за период: выручка, штуки, по товарам и регионам.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "date_from": {"type": "string", "description": "YYYY-MM-DD"},
                "limit": {"type": "integer"},
            },
        },
        "handler": tool_wb_stats_orders,
    },
    {
        "name": "wb_stats_sales",
        "description": "Продажи (выкупы) за период: выручка к перечислению, топ товаров.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "date_from": {"type": "string"},
                "limit": {"type": "integer"},
            },
        },
        "handler": tool_wb_stats_sales,
    },
    {
        "name": "wb_finance_report",
        "description": "Финансовый отчёт за закрытую неделю: к перечислению, комиссия, логистика, хранение, штрафы, эквайринг.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "date_from": {"type": "string", "description": "первый день недели"},
                "date_to": {"type": "string"},
                "limit": {"type": "integer"},
            },
            "required": ["date_from"],
        },
        "handler": tool_wb_finance_report,
    },
    {
        "name": "wb_cost_set",
        "description": "Записать себестоимость и доп. расходы на единицу для nmID (для расчёта маржи).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "nm_id": {"type": "integer"},
                "cost_rub": {"type": "number"},
                "extra_rub": {"type": "number", "description": "упаковка/логистика на единицу, если хочешь учесть вручную"},
                "note": {"type": "string"},
            },
            "required": ["nm_id", "cost_rub"],
        },
        "handler": tool_wb_cost_set,
    },
    {
        "name": "wb_cost_list",
        "description": "Сохранённые себестоимости.",
        "inputSchema": {"type": "object", "properties": {"limit": {"type": "integer"}}},
        "handler": tool_wb_cost_list,
    },
    {
        "name": "wb_economics",
        "description": "Юнит-экономика: цена, скидка, комиссия WB по категории, себестоимость, маржа в рублях и %, цена безубыточности.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "nm_ids": {"type": "array", "items": {"type": "integer"}},
                "limit": {"type": "integer"},
            },
        },
        "handler": tool_wb_economics,
    },
]

TOOL_MAP = {tool["name"]: tool for tool in TOOLS}


# --------------------------------------------------------------------------
# Scheduler thread (runs while the MCP server is alive)
# --------------------------------------------------------------------------

_scheduler_stop = threading.Event()


def _last_run() -> dt.datetime | None:
    raw = kv_get("autoreply_last_run")
    if not raw:
        return None
    try:
        return dt.datetime.fromisoformat(str(raw))
    except Exception:
        return None


def _schedule_due(schedule: dict) -> bool:
    if not schedule.get("enabled"):
        return False
    now = dt.datetime.now()
    last = _last_run()

    interval = schedule.get("interval_hours")
    if interval:
        if last and (now - last).total_seconds() < float(interval) * 3600:
            return False
        return True

    try:
        hour, minute = [int(x) for x in str(schedule.get("time") or "10:00").split(":")]
    except Exception:
        return False
    days = schedule.get("days") or [1, 2, 3, 4, 5, 6, 7]
    if now.isoweekday() not in {int(d) for d in days}:
        return False
    target = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
    if now < target:
        return False
    return not (last and last.date() == now.date())


def scheduler_loop() -> None:
    while not _scheduler_stop.is_set():
        try:
            schedule = kv_get("autoreply_schedule", {"enabled": False})
            if _schedule_due(schedule):
                kv_set("autoreply_last_run", dt.datetime.now().isoformat(timespec="seconds"))
                log("scheduled autoreply run")
                result = autoreply_run(source="schedule")
                log("scheduled autoreply: sent=%s planned=%s" % (result.get("sent"), len(result.get("planned") or [])))
        except Exception as exc:
            log("scheduler error: %s" % exc)
        _scheduler_stop.wait(60)


# --------------------------------------------------------------------------
# MCP stdio protocol
# --------------------------------------------------------------------------

def send(message: dict) -> None:
    data = json.dumps(message, ensure_ascii=False).encode("utf-8")
    sys.stdout.buffer.write(data + b"\n")
    sys.stdout.buffer.flush()


def error_response(msg_id, code: int, message: str) -> dict:
    return {"jsonrpc": "2.0", "id": msg_id, "error": {"code": code, "message": message}}


def handle_tools_call(params: dict) -> dict:
    name = params.get("name")
    args = params.get("arguments") or {}
    tool = TOOL_MAP.get(name)
    if tool is None:
        return error_response(params.get("_id"), -32602, "Unknown tool: %s" % name)
    try:
        result = tool["handler"](args)
        return {
            "content": [{"type": "text", "text": json.dumps(result, ensure_ascii=False, indent=2, default=str)}],
            "isError": False,
        }
    except WBError as exc:
        audit(name, args, "error:%s" % exc.status)
        return {
            "content": [
                {
                    "type": "text",
                    "text": json.dumps({"error": str(exc), **exc.as_dict()}, ensure_ascii=False, default=str),
                }
            ],
            "isError": True,
        }
    except Exception as exc:
        log("tool %s failed: %s" % (name, traceback.format_exc()))
        return {
            "content": [{"type": "text", "text": json.dumps({"error": "%s: %s" % (type(exc).__name__, exc)}, ensure_ascii=False)}],
            "isError": True,
        }


def serve() -> None:
    init_db()
    threading.Thread(target=scheduler_loop, daemon=True, name="autoreply-scheduler").start()
    log("ready (token file: %s)" % TOKEN_FILE)

    for raw in sys.stdin.buffer:
        line = raw.decode("utf-8", "replace").strip()
        if not line:
            continue
        try:
            message = json.loads(line)
        except Exception:
            send(error_response(None, -32700, "Parse error"))
            continue

        msg_id = message.get("id")
        method = message.get("method")
        params = message.get("params") or {}

        try:
            if method == "initialize":
                requested = (params.get("protocolVersion") or PROTOCOL_VERSION)
                send({
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {
                        "protocolVersion": requested,
                        "capabilities": {"tools": {"listChanged": False}},
                        "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION},
                    },
                })
            elif method in ("notifications/initialized", "initialized"):
                continue
            elif method == "ping":
                send({"jsonrpc": "2.0", "id": msg_id, "result": {}})
            elif method == "tools/list":
                send({
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {
                        "tools": [
                            {k: t[k] for k in ("name", "description", "inputSchema")} for t in TOOLS
                        ]
                    },
                })
            elif method == "tools/call":
                result = handle_tools_call(params)
                if "error" in result:
                    result["id"] = msg_id
                else:
                    result = {"jsonrpc": "2.0", "id": msg_id, "result": result}
                send(result)
            elif method in ("resources/list", "prompts/list"):
                send({"jsonrpc": "2.0", "id": msg_id, "result": {"resources": [], "prompts": []}
                      if method == "resources/list" else {"prompts": []}})
            elif msg_id is not None:
                send(error_response(msg_id, -32601, "Method not found: %s" % method))
        except Exception as exc:
            log("handler error: %s" % traceback.format_exc())
            if msg_id is not None:
                send(error_response(msg_id, -32603, "Internal error: %s" % exc))


if __name__ == "__main__":
    try:
        serve()
    except KeyboardInterrupt:
        pass
