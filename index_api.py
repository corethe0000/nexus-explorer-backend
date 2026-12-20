"""Read-only /explorer/... routes over the indexer database (see indexer.py)"""
import json
import os
import sqlite3
import time

import requests

from flask import Blueprint, jsonify, request

from indexer import LARGEST_PERIODS, LARGEST_ROWS, REWARD_OPS, TX_KINDS, api, get_meta, legacy_inputs_low

INDEX_DB = os.getenv("INDEX_DB", "explorer_index.sqlite")
MAX_LIMIT = 100

bp = Blueprint("explorer_index", __name__, url_prefix="/explorer")


def db():
    if not os.path.exists(INDEX_DB):
        return None
    con = sqlite3.connect(f"file:{INDEX_DB}?mode=ro", uri=True, timeout=10)
    con.row_factory = sqlite3.Row
    return con


def unavailable():
    return jsonify({"error": {"code": 503, "message": "index not available"}}), 503


def arg_int(name, default, lo=0, hi=None):
    try:
        v = int(request.args.get(name, default))
    except (TypeError, ValueError):
        v = default
    v = max(lo, v)
    return min(v, hi) if hi is not None else v


@bp.route("/status")
def status():
    con = db()
    if not con:
        #no index is an answer here, not an error: the frontend asks this first
        return jsonify({"result": None})
    with con:
        high = con.execute("SELECT MAX(height) FROM blocks").fetchone()[0]
        low = con.execute("SELECT value FROM meta WHERE key='backfill_low'").fetchone()
        caches = {r["key"]: r["updated"] for r in con.execute("SELECT key, updated FROM cache")}
    return jsonify({"result": {"high": high, "low": int(low[0]) if low else None,
                               "caches": caches, "now": int(time.time())}})


def tx_rows(con, where, params, limit):
    rows = con.execute(
        f"SELECT * FROM txs WHERE {where} ORDER BY height DESC, txid LIMIT ?",
        (*params, limit)).fetchall()
    ids = [r["txid"] for r in rows]
    moves = {}
    if ids:
        for m in con.execute(f"SELECT * FROM moves WHERE txid IN ({marks(ids)}) ORDER BY idx", ids):
            moves.setdefault(m["txid"], []).append(dict(m))
    return [{**dict(r), "moves": moves.get(r["txid"], [])} for r in rows]


@bp.route("/transactions")
def transactions():
    """Newest first; transfers=1 hides mining/staking rewards; before=<height> pages down"""
    con = db()
    if not con:
        return unavailable()
    limit = arg_int("limit", 25, 1, MAX_LIMIT)
    before = arg_int("before", 2 ** 31, 0, 2 ** 31)
    where, params = "height < ?", [before]
    if request.args.get("transfers") == "1":
        where += " AND is_reward = 0 AND type != 'unreadable'"
    #kind=payment|token|register|ownership|legacy|reward|other, index txs_kind
    kind = request.args.get("kind")
    if kind in TX_KINDS:
        where += " AND kind = ?"
        params.append(kind)
    with con:
        rows = tx_rows(con, where, params, limit)
        #finish the last block so before=<lowest height> never skips part of a block
        if len(rows) == limit:
            last = rows[-1]["height"]
            seen = {r["txid"] for r in rows}
            rest = tx_rows(con, where.replace("height < ?", "height = ?"), [last, *params[1:]], 10000)
            rows += [r for r in rest if r["txid"] not in seen]
    nxt = rows[-1]["height"] if len(rows) >= limit else None
    return jsonify({"result": rows, "next": nxt})


def marks(values):
    return ",".join("?" * len(values))


@bp.route("/largest")
def largest():
    """Largest NXS payments of the last 7, 30 or 365 days or of all time (days=0), from the
    indexer cache (largest_payments, every 10 minutes)"""
    con = db()
    if not con:
        return unavailable()
    days = arg_int("days", 30)
    if days not in LARGEST_PERIODS:
        days = 30
    limit = arg_int("limit", 25, 1, LARGEST_ROWS)
    with con:
        row = con.execute("SELECT updated, data FROM cache WHERE key = 'largest'").fetchone()
    if not row:
        return jsonify({"result": None, "days": days, "updated": None})
    rows = json.loads(row["data"]).get(str(days), [])
    return jsonify({"result": rows[:limit], "days": days, "updated": row["updated"]})


def moves_page(con, addrs, before, limit, ops=None, skip_ops=None, match=None):
    """Transactions moving value to or from any of addrs below height `before`, newest first:
    (rows, next cursor). One ordered index walk per address and side reads only limit + 1
    rows each; one IN / OR query would read every move of a busy account before sorting"""
    where, extra = "", ()
    if ops:
        where, extra = f" AND op IN ({marks(ops)})", tuple(ops)
    elif skip_ops:
        where, extra = f" AND op NOT IN ({marks(skip_ops)})", tuple(skip_ops)
    if match:
        where += f" AND {match}"
    found = []
    for col in ("from_addr", "to_addr"):
        for a in addrs:
            #DISTINCT: the limit counts transactions, one legacy tx can spend dozens of inputs of one address
            found += con.execute(
                f"SELECT DISTINCT txid, height FROM moves WHERE {col} = ? AND height < ?{where} "
                "ORDER BY height DESC LIMIT ?", (a, before, *extra, limit + 1)).fetchall()
    found = sorted(set(found), key=lambda r: r[1], reverse=True)
    full = len(found) > limit
    found = found[:limit]
    #finish the last block so before=<lowest height> never skips part of a block
    if full:
        last = found[-1][1]
        for col in ("from_addr", "to_addr"):
            for a in addrs:
                found += con.execute(
                    f"SELECT txid, height FROM moves WHERE {col} = ? AND height = ?{where}",
                    (a, last, *extra)).fetchall()
    ids = list(dict.fromkeys(r[0] for r in found))
    id_marks = marks(ids) or "''"
    rows = tx_rows(con, f"txid IN ({id_marks})", ids, len(ids) or 1)
    return rows, (rows[-1]["height"] if full else None)


#operations on a register itself, for its history
REGISTER_OPS = ("CREATE", "WRITE", "APPEND", "TRANSFER", "CLAIM")


@bp.route("/address/<addr>/transactions")
def address_transactions(addr):
    """registers=1 = only operations on the register itself (created, changed, transferred)"""
    con = db()
    if not con:
        return unavailable()
    limit = arg_int("limit", 25, 1, MAX_LIMIT)
    before = arg_int("before", 2 ** 31, 0, 2 ** 31)
    ops = REGISTER_OPS if request.args.get("registers") == "1" else None
    with con:
        rows, nxt = moves_page(con, [addr], before, limit, ops=ops)
    return jsonify({"result": rows, "next": nxt})


INCOMING_MAX_ADDRS = 20
HEX_CHARS = set("0123456789abcdef")
ADDRESS_CHARS = set("123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz")


@bp.route("/incoming")
def incoming():
    """what was sent to a wallet, newest first: payments (DEBIT) to its accounts addr=A&addr=B and registers
    (TRANSFER: assets, invoices) to its profile genesis=G; a wallet that holds no login on a node asks the
    node per txid whether each is still open. "transfers" is false while the index has no recipients yet"""
    addrs = [a for a in request.args.getlist("addr") if len(a) == 51 and set(a) <= ADDRESS_CHARS][:INCOMING_MAX_ADDRS]
    genesis = request.args.get("genesis", "").lower()
    if len(genesis) != 64 or not set(genesis) <= HEX_CHARS:
        genesis = None
    if not addrs and not genesis:
        return jsonify({"error": {"code": -1, "message": "give account addresses as addr or a profile as genesis"}}), 400
    con = db()
    if not con:
        return unavailable()
    limit = arg_int("limit", 100, 1, MAX_LIMIT)
    before = arg_int("before", 2 ** 31, 0, 2 ** 31)
    cols = "op, txid, idx, height, time, from_addr, from_name, to_addr, to_name, amount, ticker"
    rows = []
    with con:
        transfers = bool(get_meta(con, "transfer_recipients_filled"))
        if addrs:
            marks = ",".join("?" * len(addrs))
            rows += con.execute(
                f"SELECT {cols} FROM moves WHERE op = 'DEBIT' AND to_addr IN ({marks}) AND height < ? "
                "ORDER BY height DESC LIMIT ?", (*addrs, before, limit + 1)).fetchall()
        if genesis and transfers:
            rows += con.execute(
                f"SELECT {cols}, recipient FROM moves WHERE recipient = ? AND op = 'TRANSFER' AND height < ? "
                "ORDER BY height DESC LIMIT ?", (genesis, before, limit + 1)).fetchall()
        rows = sorted((dict(r) for r in rows), key=lambda r: (r["height"], r["idx"]), reverse=True)
        more = len(rows) > limit
        rows = rows[:limit]
        #finish the last block so before=<lowest height> never skips part of a block
        if more:
            last = rows[-1]["height"]
            seen = {(r["txid"], r["idx"]) for r in rows}
            rest = []
            if addrs:
                rest += con.execute(
                    f"SELECT {cols} FROM moves WHERE op = 'DEBIT' AND to_addr IN ({marks}) AND height = ?",
                    (*addrs, last)).fetchall()
            if genesis and transfers:
                rest += con.execute(
                    f"SELECT {cols}, recipient FROM moves WHERE recipient = ? AND op = 'TRANSFER' AND height = ?",
                    (genesis, last)).fetchall()
            rest = sorted((dict(r) for r in rest), key=lambda r: r["idx"], reverse=True)
            rows += [r for r in rest if (r["txid"], r["idx"]) not in seen]
    return jsonify({"result": rows, "next": rows[-1]["height"] if more else None, "transfers": transfers})


@bp.route("/address/<addr>/rewards")
def address_rewards(addr):
    """Staking rewards of a trust account per UTC month: [month, rewards, NXS]"""
    con = db()
    if not con:
        return unavailable()
    with con:
        rows = con.execute(
            "SELECT strftime('%Y-%m', time, 'unixepoch') AS m, COUNT(*), SUM(amount) FROM moves "
            f"WHERE to_addr = ? AND op IN ({marks(REWARD_OPS)}) GROUP BY m ORDER BY m",
            (addr, *REWARD_OPS)).fetchall()
        last = con.execute(
            f"SELECT COUNT(*), SUM(amount) FROM moves WHERE to_addr = ? AND op IN ({marks(REWARD_OPS)}) "
            "AND time >= ?", (addr, *REWARD_OPS, int(time.time()) - 30 * 86400)).fetchone()
    return jsonify({"result": [[m, n, round(s or 0, 6)] for m, n, s in rows],
                    "last30": {"count": last[0], "amount": round(last[1] or 0, 6)}})


#most moves an account page sums; bigger accounts get the newest ones
FLOW_MAX_MOVES = 200000
FLOW_TOP = 8


def is_legacy(addr):
    return bool(addr) and not addr.startswith("8")


TOKEN_MAX_ACCOUNTS = 500


@bp.route("/address/<addr>/summary")
def address_summary(addr):
    """First and last value move, the UTC days with one, the largest payment in and out,
    payment counts and how many other addresses paid or were paid"""
    con = db()
    if not con:
        return unavailable()
    with con:
        #txid is not in the address indexes: read it only for the two largest payments below
        rows = con.execute(
            "SELECT height, time, op, from_addr, to_addr, amount, ticker FROM ("
            "SELECT height, time, op, from_addr, to_addr, amount, ticker FROM moves WHERE from_addr = ? "
            "UNION ALL SELECT height, time, op, from_addr, to_addr, amount, ticker FROM moves "
            "WHERE to_addr = ? AND (from_addr IS NULL OR from_addr <> ?)) "
            "WHERE amount > 0 ORDER BY height DESC LIMIT ?",
            (addr, addr, addr, FLOW_MAX_MOVES + 1)).fetchall()
    cut = len(rows) > FLOW_MAX_MOVES
    rows = rows[:FLOW_MAX_MOVES]
    if not rows:
        return jsonify({"result": None})
    days, parties = set(), set()
    count_in = count_out = 0
    big_in = big_out = None
    for h, t, op, frm, to, amount, ticker in rows:
        days.add(t // 86400)
        move = {"height": h, "op": op, "from": frm, "to": to, "time": t, "amount": amount,
                "ticker": ticker}
        if op == "CREDIT" and to == addr and frm and frm != addr:
            count_in += 1
            parties.add(frm)
            if not big_in or amount > big_in["amount"]:
                big_in = {**move, "address": frm}
        elif op == "DEBIT" and frm == addr:
            count_out += 1
            if to and to != addr:
                parties.add(to)
            if not big_out or amount > big_out["amount"]:
                big_out = {**move, "address": to}
    with con:
        for big in (big_in, big_out):
            if big:
                row = con.execute(
                    "SELECT txid FROM moves WHERE height = ? AND op = ? AND from_addr IS ? "
                    "AND to_addr IS ? AND amount = ? LIMIT 1",
                    (big.pop("height"), big.pop("op"), big.pop("from"), big.pop("to"),
                     big["amount"])).fetchone()
                big["txid"] = row[0] if row else None
    return jsonify({"result": {
        "first": min(r[1] for r in rows), "last": max(r[1] for r in rows),
        "days": sorted(days), "in": count_in, "out": count_out, "parties": len(parties),
        "biggestIn": big_in, "biggestOut": big_out, "cut": cut}})


#value moves that can bring funds into an account from outside
FUNDING_OPS = ("DEBIT", "CREDIT", "LEGACY", "MIGRATE")


@bp.route("/address/<addr>/funded")
def address_funded(addr):
    """First value that reached an account from another address: the payment that funded it.
    from_addr is null when it came in from a legacy address (LEGACY / MIGRATE)"""
    con = db()
    if not con:
        return unavailable()
    with con:
        row = con.execute(
            "SELECT txid, height, time, op, from_addr, amount, ticker FROM moves "
            f"WHERE to_addr = ? AND op IN ({marks(FUNDING_OPS)}) AND amount > 0 "
            "AND (from_addr IS NULL OR from_addr <> ?) ORDER BY height LIMIT 1",
            (addr, *FUNDING_OPS, addr)).fetchone()
    if not row:
        return jsonify({"result": None})
    keys = ("txid", "height", "time", "op", "from_addr", "amount", "ticker")
    return jsonify({"result": dict(zip(keys, row))})


TRANSFER_MATCH = "(op = 'DEBIT' OR (op = 'CREDIT' AND from_addr = to_addr))"


@bp.route("/token/<addr>/transfers")
def token_transfers(addr):
    """Payments of one token, newest first: DEBITs from the token itself or any of its accounts,
    and payments the sender took back (CREDIT to itself)"""
    con = db()
    if not con:
        return unavailable()
    limit = arg_int("limit", 25, 1, MAX_LIMIT)
    before = arg_int("before", 2 ** 31, 0, 2 ** 31)
    with con:
        accounts = [r[0] for r in con.execute(
            "SELECT address FROM registers WHERE kind = 'account' AND token = ? LIMIT ?",
            (addr, TOKEN_MAX_ACCOUNTS)).fetchall()]
        rows, nxt = moves_page(con, [addr, *accounts], before, limit, match=TRANSFER_MATCH)
    return jsonify({"result": rows, "next": nxt, "accounts": len(accounts)})


@bp.route("/address/<addr>/flow")
def address_flow(addr):
    """Sent, received and rewards per UTC month and ticker, and the addresses dealt with most.
    Counted like the explorer's netForAddresses: a payment counts on the sender's DEBIT and on
    the receiver's CREDIT, a payment taken back (CREDIT to itself) counts as received"""
    con = db()
    if not con:
        return unavailable()
    with con:
        rows = con.execute(
            "SELECT time, op, from_addr, to_addr, amount, ticker FROM ("
            "SELECT time, op, from_addr, to_addr, amount, ticker, height FROM moves WHERE from_addr = ? "
            "UNION ALL SELECT time, op, from_addr, to_addr, amount, ticker, height FROM moves "
            "WHERE to_addr = ? AND (from_addr IS NULL OR from_addr <> ?)) "
            "WHERE amount IS NOT NULL ORDER BY height DESC LIMIT ?",
            (addr, addr, addr, FLOW_MAX_MOVES + 1)).fetchall()
    cut = len(rows) > FLOW_MAX_MOVES
    months, parties = {}, {}
    for t, op, frm, to, amount, ticker in rows[:FLOW_MAX_MOVES]:
        mine_to, mine_from = to == addr, frm == addr
        if mine_to and mine_from:
            if op != "CREDIT":
                continue
            side, other = "received", None
        elif op in REWARD_OPS:
            if not mine_to:
                continue
            side, other = "rewards", None
        elif mine_to:
            #the receiver gains on the CREDIT that claims the payment
            if op == "DEBIT" or (op == "LEGACY" and not is_legacy(to)):
                continue
            side, other = "received", frm
        else:
            #the sender's CREDIT is the receiver claiming, already counted on the DEBIT
            if op == "CREDIT":
                continue
            side, other = "sent", to
        month = time.strftime("%Y-%m", time.gmtime(t))
        key = (month, ticker or "")
        m = months.setdefault(key, {"month": month, "ticker": ticker or "", "sent": 0.0,
                                    "received": 0.0, "rewards": 0.0, "count": 0})
        m[side] += amount
        m["count"] += 1
        if other and other != addr:
            p = parties.setdefault((other, ticker or ""), {"address": other, "ticker": ticker or "",
                                                         "sent": 0.0, "received": 0.0, "count": 0})
            p[side] += amount
            p["count"] += 1
    top = sorted(parties.values(), key=lambda p: (p["count"], p["sent"] + p["received"]), reverse=True)
    return jsonify({"result": {"months": sorted(months.values(), key=lambda m: m["month"]),
                               "parties": top[:FLOW_TOP], "partyCount": len(parties),
                               "partial": cut}})


@bp.route("/legacy/<addr>")
def legacy_address(addr):
    """Received, spent and balance of a legacy (pre Tritium) address from its outputs and
    the inputs that spent them; complete = the legacy inputs are indexed down to genesis"""
    con = db()
    if not con:
        return unavailable()
    with con:
        got = con.execute("SELECT COUNT(*), SUM(amount), MIN(time), MAX(time) FROM moves "
                          "WHERE to_addr = ? AND op = 'LEGACY'", (addr,)).fetchone()
        spent = con.execute("SELECT COUNT(*), SUM(amount), MIN(time), MAX(time) FROM moves "
                            "WHERE from_addr = ? AND op = 'LEGACY_IN'", (addr,)).fetchone()
        low = legacy_inputs_low(con)
    received, spent_amount = got[1] or 0, spent[1] or 0
    times = [t for t in (got[2], got[3], spent[2], spent[3]) if t]
    return jsonify({"result": {
        "address": addr, "outputs": got[0], "inputs": spent[0],
        "received": round(received, 6), "spent": round(spent_amount, 6),
        "balance": round(received - spent_amount, 6),
        "first": min(times) if times else None, "last": max(times) if times else None,
        "complete": low <= 1}})


@bp.route("/register/<register_id>")
def register_by_id(register_id):
    """Base58 address of a register given in its 64 hex form (owner of a tokenized register)"""
    con = db()
    if not con:
        return unavailable()
    try:
        with con:
            row = con.execute("SELECT address, kind, name, ticker FROM registers WHERE id = ?",
                              (register_id.lower(),)).fetchone()
    except sqlite3.OperationalError:
        return unavailable()
    if not row:
        return jsonify({"error": {"code": 404, "message": "register not in the owner index"}}), 404
    return jsonify({"result": dict(row)})


OWNER_LIMIT = 1000


@bp.route("/owner/<genesis>")
def owner_registers(genesis):
    """Registers owned by one signature chain, from the hourly owner index"""
    con = db()
    if not con:
        return unavailable()
    try:
        with con:
            total = con.execute("SELECT COUNT(*) FROM registers WHERE owner = ?", (genesis,)).fetchone()[0]
            rows = con.execute(
                "SELECT * FROM registers WHERE owner = ? "
                "ORDER BY kind, COALESCE(balance, 0) DESC, modified DESC LIMIT ?",
                (genesis, OWNER_LIMIT)).fetchall()
            updated = con.execute("SELECT updated FROM cache WHERE key = 'tokenholders'").fetchone()
            nxs = con.execute(
                "SELECT COUNT(*), SUM(balance > 0), SUM(balance) FROM registers "
                "WHERE owner = ? AND kind IN ('account', 'trust') AND ticker = 'NXS'",
                (genesis,)).fetchone()
    except sqlite3.OperationalError:
        #index made by an indexer without the owner table
        return unavailable()
    regs = [{**dict(r), "info": json.loads(r["info"]) if r["info"] else None} for r in rows]
    return jsonify({"result": {"registers": regs, "total": total,
                               "nxs": {"accounts": nxs[0], "funded": nxs[1] or 0,
                                       "balance": round(nxs[2] or 0, 6)},
                               "updated": updated[0] if updated else None}})


#registers whose value moves count as the chain's own
VALUE_KINDS = ("account", "trust", "token")
#two small queries per address; a chain with more registers gets its largest balances only
MAX_OWNER_ADDRESSES = 500


@bp.route("/owner/<genesis>/transactions")
def owner_transactions(genesis):
    """Value moves to or from any account, trust account or token of one signature chain;
    transfers=1 leaves out mining and staking rewards"""
    con = db()
    if not con:
        return unavailable()
    limit = arg_int("limit", 25, 1, MAX_LIMIT)
    before = arg_int("before", 2 ** 31, 0, 2 ** 31)
    skip = REWARD_OPS if request.args.get("transfers") == "1" else None
    try:
        with con:
            addrs = [r[0] for r in con.execute(
                f"SELECT address FROM registers WHERE owner = ? AND kind IN ({marks(VALUE_KINDS)}) "
                "ORDER BY COALESCE(balance, 0) DESC",
                (genesis, *VALUE_KINDS))]
            if not addrs:
                return jsonify({"result": [], "addresses": [], "next": None})
            addrs = addrs[:MAX_OWNER_ADDRESSES]
            rows, nxt = moves_page(con, addrs, before, limit, skip_ops=skip)
    except sqlite3.OperationalError:
        return unavailable()
    return jsonify({"result": rows, "addresses": addrs, "next": nxt})


#claims of one payment: the index keeps no link from a CREDIT to its DEBIT, so the CREDITs
#between the same two accounts after it are asked from the node, oldest first
CLAIM_CANDIDATES = 12
CLAIM_CACHE_MAX = 5000
claim_cache = {}


def debit_claims(con, txid):
    debits = con.execute(
        "SELECT idx, height, from_addr, to_addr, amount FROM moves WHERE txid = ? AND op = 'DEBIT' "
        "AND from_addr IS NOT NULL AND to_addr IS NOT NULL", (txid,)).fetchall()
    found = []
    for d in debits:
        cands = con.execute(
            "SELECT txid FROM moves WHERE from_addr = ? AND height >= ? AND op = 'CREDIT' AND to_addr = ? "
            "ORDER BY height LIMIT ?", (d["from_addr"], d["height"], d["to_addr"], CLAIM_CANDIDATES)).fetchall()
        claimed = 0.0
        for (cand,) in cands:
            tx = api("ledger/get/transaction", _timeout=15, hash=cand) or {}
            for c in tx.get("contracts") or []:
                if c.get("OP") == "CREDIT" and c.get("txid") == txid and c.get("contract", 0) == d["idx"]:
                    found.append({"contract": d["idx"], "txid": cand, "time": tx.get("timestamp"),
                                  "amount": c.get("amount"), "by": (c.get("to") or {}).get("address")})
                    claimed += c.get("amount") or 0
            if d["amount"] and claimed >= d["amount"]:
                break
    return found


@bp.route("/tx/<txid>/claims")
def tx_claims(txid):
    """CREDITs that claimed the DEBITs of one transaction: [{contract, txid, time, amount, by}]"""
    txid = txid.lower()
    if len(txid) != 128 or not set(txid) <= HEX_CHARS:
        return jsonify({"result": []})
    if txid in claim_cache:
        return jsonify({"result": claim_cache[txid]})
    con = db()
    if not con:
        return unavailable()
    try:
        with con:
            found = debit_claims(con, txid)
    except Exception:
        #node or index trouble: no answer, the page shows the claim status only
        return jsonify({"result": []})
    #a claim never goes away, an empty answer may change later
    if found:
        if len(claim_cache) >= CLAIM_CACHE_MAX:
            claim_cache.clear()
        claim_cache[txid] = found
    return jsonify({"result": found})


SEARCH_LIMIT = 50
SEARCH_MAX_LEN = 64
#searchable by name: tokens (ticker), global names, namespaces, assets; local names are
#only unique inside one signature chain, and most are "default" or "trust"


@bp.route("/search")
def search_names():
    """Registers whose name starts with q (any case), exact matches first"""
    con = db()
    if not con:
        return unavailable()
    q = (request.args.get("q") or "").strip()[:SEARCH_MAX_LEN]
    if len(q) < 2:
        return jsonify({"result": []})
    like = q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
    try:
        with con:
            rows = con.execute(
                "SELECT address, owner, kind, name, token, ticker, info, modified FROM registers "
                "WHERE name LIKE ? ESCAPE '\\' COLLATE NOCASE "
                "AND (kind IN ('token', 'namespace', 'asset') "
                "OR (kind = 'name' AND json_extract(info, '$.global') = 1)) "
                "ORDER BY lower(name) = lower(?) DESC, "
                "CASE kind WHEN 'token' THEN 0 WHEN 'name' THEN 1 WHEN 'namespace' THEN 2 ELSE 3 END, "
                "length(name), name LIMIT ?", (like, q, SEARCH_LIMIT)).fetchall()
    except sqlite3.OperationalError:
        return unavailable()
    return jsonify({"result": [{**dict(r), "info": json.loads(r["info"]) if r["info"] else None}
                               for r in rows]})


@bp.route("/cache/<key>")
def cached(key):
    con = db()
    if not con:
        return unavailable()
    with con:
        row = con.execute("SELECT updated, data FROM cache WHERE key = ?", (key,)).fetchone()
    if not row:
        #a cache the indexer makes later (legacyrich waits for the legacy inputs) is not an error
        if key in KNOWN_CACHES:
            return jsonify({"result": None, "updated": None})
        return jsonify({"error": {"code": 404, "message": f"no cache for {key}"}}), 404
    return jsonify({"result": json.loads(row["data"]), "updated": row["updated"]})


KNOWN_CACHES = {"richlist", "trustlist", "globalnames", "namespaces", "tokens", "ledgermetrics",
                "markets", "assets", "tokenholders", "daily", "richchains", "legacyrich",
                "staking", "supplyfix", "sysmetrics"}
USER_ACCOUNTS = (("finance/get/account", "default"), ("finance/get/trust", "trust"))


#username lookups cost the node up to two calls each, answers are kept a few minutes
USER_CACHE_SECONDS = 300
USER_CACHE_MAX = 5000
user_cache = {}


@bp.route("/user/<username>")
def find_user(username):
    """Signature chain of a username: the chain keeps no plain usernames, but every profile
    has username:default and username:trust. Unknown names answer null, not a node error"""
    name = username.strip()
    if not name or ":" in name or len(name) > SEARCH_MAX_LEN:
        return jsonify({"result": None})
    hit = user_cache.get(name)
    if hit and time.time() - hit[0] < USER_CACHE_SECONDS:
        return jsonify({"result": hit[1]})
    result, failed = None, False
    for path, account in USER_ACCOUNTS:
        try:
            owner = (api(path, _timeout=15, name=f"{name}:{account}") or {}).get("owner")
        except requests.HTTPError:
            #the node answers an error for a name it does not know
            owner = None
        except Exception:
            owner, failed = None, True
        if owner:
            result = {"username": name, "genesis": owner}
            break
    #a node that did not answer is no proof the name is unknown
    if failed and not result:
        return jsonify({"result": None})
    if len(user_cache) >= USER_CACHE_MAX:
        user_cache.clear()
    user_cache[name] = (time.time(), result)
    return jsonify({"result": result})


#account names (user:account) to addresses, for the explorer's address labels; kept a day
ACCOUNT_NAMES_MAX = 50
ACCOUNT_CACHE_SECONDS = 86400
account_cache = {}


@bp.route("/accounts")
def account_addresses():
    """Address of each name in names=a:b,c:d (at most 50); unknown names answer null"""
    names = [n.strip() for n in (request.args.get("names") or "").split(",") if n.strip()]
    result = {}
    for name in names[:ACCOUNT_NAMES_MAX]:
        if ":" not in name or len(name) > 2 * SEARCH_MAX_LEN:
            result[name] = None
            continue
        hit = account_cache.get(name)
        if hit and time.time() - hit[0] < ACCOUNT_CACHE_SECONDS:
            result[name] = hit[1]
            continue
        try:
            address = (api("finance/get/account", _timeout=15, name=name) or {}).get("address")
        except requests.HTTPError:
            address = None
        except Exception:
            #no answer is no proof the name is unknown, ask again next time
            result[name] = None
            continue
        if len(account_cache) >= USER_CACHE_MAX:
            account_cache.clear()
        account_cache[name] = (time.time(), address)
        result[name] = address
    return jsonify({"result": result})
