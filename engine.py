"""Night Watch core: validation, features, rule evaluation and the bank pipeline (pure, no I/O)."""
import json
import re
import unicodedata
from datetime import datetime, timedelta, timezone, date

DHAKA = timezone(timedelta(hours=6))
OUT_TYPES = {"TRANSFER", "MFS_CASHOUT", "CARD_TXN", "BILL_PAY"}
IN_TYPES = {"SALARY_CREDIT", "REMITTANCE_IN"}
MONEY_TYPES = OUT_TYPES | IN_TYPES
SEVERITY = {"APPROVE": 0, "HOLD": 1, "DECLINE": 2}
DECISIONS = set(SEVERITY)
REASONS = {"ACCOUNT_TAKEOVER", "MULE_ACTIVITY", "SOCIAL_ENGINEERING_SCAM", "CARD_TESTING",
           "DORMANT_REACTIVATION", "NONE"}

# ---------------------------------------------------------------- validation
TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(Z|[+-]\d{2}:\d{2})$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
ENUMS = {
    "rail": {"NPSB", "BEFTN", "RTGS", "INTERNAL"},
    "entry_mode": {"ONLINE", "POS"},
    "verdict": {"FRAUD", "LEGIT"},
    "segment": {"STUDENT", "SALARIED", "BUSINESS", "ELDERLY", "EXPAT_FAMILY", "GENERAL"},
    "age_band": {"18-25", "26-35", "36-45", "46-59", "60+"},
}
CUSTOMER = {"id": "str", "segment": "segment", "age_band": "age_band", "account_age_days": "int",
            "last_active_days": "int", "avg_monthly_out": "int", "home_geo": "str"}
COUNTERPARTY = {"account_id": "str", "bank": "str", "name": "str", "first_seen": "date?"}
MERCHANT = {"id": "str", "category": "str", "country": "str"}
BENEFICIARY = {"account_id": "str", "bank": "str", "name": "str"}
TYPE_FIELDS = {
    "ANALYST_VERDICT": {"ref_seq": "pint", "verdict": "verdict"},
    "BENEFICIARY_ADD": {"customer": CUSTOMER, "beneficiary": BENEFICIARY},
    "BILL_PAY": {"customer": CUSTOMER, "account_id": "str", "amount": "amount", "biller_category": "str"},
    "CARD_TXN": {"customer": CUSTOMER, "account_id": "str", "amount": "amount", "card_id": "str",
                 "merchant": MERCHANT, "entry_mode": "entry_mode"},
    "DEVICE_CHANGE": {"customer": CUSTOMER, "old_device_id": "str", "new_device_id": "str"},
    "LOGIN": {"customer": CUSTOMER, "device_id": "str", "geo": "str", "success": "bool"},
    "MFS_CASHOUT": {"customer": CUSTOMER, "account_id": "str", "amount": "amount", "agent_id": "str",
                    "geo": "str", "memo": "str?"},
    "PASSWORD_RESET": {"customer": CUSTOMER, "device_id": "str", "method": "str"},
    "REMITTANCE_IN": {"customer": CUSTOMER, "account_id": "str", "amount": "amount", "source_country": "str"},
    "RULES_UPDATE": {"rules": "ruleset"},
    "SALARY_CREDIT": {"customer": CUSTOMER, "account_id": "str", "amount": "amount", "source": "str"},
    "SESSION_END": {},
    "SESSION_START": {"config": "config"},
    "SIM_SWAP": {"customer": CUSTOMER},
    "TRANSFER": {"customer": CUSTOMER, "account_id": "str", "amount": "amount", "rail": "rail",
                 "device_id": "str", "geo": "str", "counterparty": COUNTERPARTY, "memo": "str?"},
}


class Invalid(Exception):
    def __init__(self, status, code):
        self.status, self.code = status, code


def is_int(v):
    return isinstance(v, int) and not isinstance(v, bool)


def parse_ts(s):
    """Epoch seconds of a timestamp string, or None if malformed."""
    if not isinstance(s, str) or not TS_RE.match(s):
        return None
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _check_ruleset(rs):
    if not isinstance(rs, dict):
        raise Invalid(400, "INVALID_FIELD")
    for k in ("version", "default", "rules"):
        if rs.get(k) is None:
            raise Invalid(400, "MISSING_FIELD")
    d = rs["default"]
    if not isinstance(d, dict) or not isinstance(rs["rules"], list):
        raise Invalid(400, "INVALID_FIELD")
    for r in rs["rules"]:
        if not isinstance(r, dict):
            raise Invalid(400, "INVALID_FIELD")
        for k in ("id", "priority", "enabled", "text"):
            if r.get(k) is None:
                raise Invalid(400, "MISSING_FIELD")
        if not isinstance(r["id"], str) or not is_int(r["priority"]) or not isinstance(r["enabled"], bool) \
                or not isinstance(r["text"], str):
            raise Invalid(400, "INVALID_FIELD")


def _check(value, spec, allow_none=False):
    """Raise Invalid if value does not satisfy spec."""
    if isinstance(spec, dict):
        if not isinstance(value, dict):
            raise Invalid(400, "INVALID_FIELD")
        for k, sub in spec.items():
            opt = isinstance(sub, str) and sub.endswith("?")
            if k not in value or (value[k] is None and not opt):
                if opt and (sub == "str?" or k in value):
                    continue  # memo may be absent; first_seen key must exist but may be null
                raise Invalid(400, "MISSING_FIELD")
            _check(value[k], sub)
        return
    if value is None and spec.endswith("?"):
        return
    base = spec.rstrip("?")
    ok = {
        "str": lambda v: isinstance(v, str),
        "int": is_int,
        "pint": lambda v: is_int(v) and v >= 1,
        "amount": lambda v: is_int(v) and v > 0,
        "bool": lambda v: isinstance(v, bool),
        "date": lambda v: isinstance(v, str) and bool(DATE_RE.match(v)) and _valid_date(v),
    }
    if base in ENUMS:
        good = value in ENUMS[base] if isinstance(value, str) else False
    elif base == "ruleset":
        _check_ruleset(value)
        return
    elif base == "config":
        _check_config(value)
        return
    else:
        good = ok[base](value)
    if not good:
        raise Invalid(400, "INVALID_FIELD")


def _valid_date(s):
    try:
        date.fromisoformat(s)
        return True
    except ValueError:
        return False


def _check_config(c):
    if not isinstance(c, dict):
        raise Invalid(400, "INVALID_FIELD")
    for k in ("night_start", "night_end", "hold_capacity_per_hour", "gap_timeout_ms", "accounts", "rules"):
        if c.get(k) is None:
            raise Invalid(400, "MISSING_FIELD")
    if parse_ts(c["night_start"]) is None or parse_ts(c["night_end"]) is None:
        raise Invalid(400, "INVALID_FIELD")
    if not is_int(c["hold_capacity_per_hour"]) or c["hold_capacity_per_hour"] < 0 \
            or not is_int(c["gap_timeout_ms"]) or c["gap_timeout_ms"] < 0 or not isinstance(c["accounts"], list):
        raise Invalid(400, "INVALID_FIELD")
    for a in c["accounts"]:
        _check(a, {"account_id": "str", "customer_id": "str", "balance": "int"})
    _check_ruleset(c["rules"])


def validate_envelope(ev):
    """Envelope + type checks that do not need session state. Returns parsed ts."""
    if not isinstance(ev, dict):
        raise Invalid(400, "MALFORMED_JSON")
    for k in ("session_id", "seq", "type", "ts", "received_at"):
        if ev.get(k) is None:
            raise Invalid(400, "MISSING_FIELD")
    if not isinstance(ev["session_id"], str) or not is_int(ev["seq"]) or ev["seq"] < 1 \
            or not isinstance(ev["type"], str):
        raise Invalid(400, "INVALID_FIELD")
    ts = parse_ts(ev["ts"])
    if ts is None or parse_ts(ev["received_at"]) is None:
        raise Invalid(400, "INVALID_FIELD")
    if ev["type"] not in TYPE_FIELDS:
        raise Invalid(400, "UNKNOWN_TYPE")
    return ts


def validate_fields(ev, accounts):
    _check(ev, TYPE_FIELDS[ev["type"]])
    if ev["type"] in MONEY_TYPES:
        if ev["account_id"] not in accounts:
            raise Invalid(400, "UNKNOWN_ACCOUNT")
        if ev["type"] == "TRANSFER" and ev["rail"] == "INTERNAL" \
                and ev["counterparty"]["account_id"] not in accounts:
            raise Invalid(400, "UNKNOWN_ACCOUNT")


# ---------------------------------------------------------------- features
def get_path(obj, path):
    cur = obj
    for part in path.split("."):
        if not isinstance(cur, dict) or part not in cur:
            return None
        cur = cur[part]
    return cur


def _fail(e):
    return e.get("success") is False


# name: (types, key path, window minutes|None, filter|None, aggregate, include current)
# aggregate: "count" | "sum" | "max" | ("distinct", path) | ("last", path) | "since"
FEATURES = {
    "f.agents_90m": ({"MFS_CASHOUT"}, "account_id", 90, None, ("distinct", "agent_id"), True),
    "f.bills_20m": ({"BILL_PAY"}, "account_id", 20, None, "count", False),
    "f.card_30m": ({"CARD_TXN"}, "card_id", 30, None, "count", False),
    "f.card_cnt_5m": ({"CARD_TXN"}, "card_id", 5, None, "count", False),
    "f.card_count_10m": ({"CARD_TXN"}, "card_id", 10, None, "count", False),
    "f.card_max_120m": ({"CARD_TXN"}, "card_id", 120, None, "max", True),
    "f.card_max_30m": ({"CARD_TXN"}, "card_id", 30, None, "max", False),
    "f.card_txn_15m": ({"CARD_TXN"}, "card_id", 15, None, "count", False),
    "f.cash_count_60m": ({"MFS_CASHOUT"}, "customer.id", 60, None, "count", False),
    "f.cash_max_45m": ({"MFS_CASHOUT"}, "account_id", 45, None, "max", False),
    "f.cashouts_10m": ({"MFS_CASHOUT"}, "account_id", 10, None, "count", False),
    "f.cp_senders_30m": ({"TRANSFER"}, "counterparty.account_id", 30, None, ("distinct", "account_id"), True),
    "f.cust_amt_60m": ({"TRANSFER", "LOGIN"}, "customer.id", 60, None, "sum", False),
    "f.dev_big_60m": ({"TRANSFER", "MFS_CASHOUT"}, "device_id", 60,
                      lambda e: is_int(e.get("amount")) and e["amount"] >= 10000, "count", False),
    "f.dev_fail_30m": ({"LOGIN"}, "device_id", 30, _fail, "count", False),
    "f.dev_people_60m": ({"LOGIN", "TRANSFER"}, "device_id", 60, None, ("distinct", "customer.id"), False),
    "f.devices_60m": ({"LOGIN"}, "customer.id", 60, None, ("distinct", "device_id"), False),
    "f.failed_25m": ({"LOGIN"}, "customer.id", 25, _fail, "count", False),
    "f.last_memo": ({"TRANSFER"}, "account_id", None, None, ("last", "memo"), False),
    "f.last_out_memo": ({"TRANSFER", "MFS_CASHOUT"}, "account_id", None, None, ("last", "memo"), False),
    "f.last_reset_method": ({"PASSWORD_RESET"}, "customer.id", None, None, ("last", "method"), False),
    "f.mins_since_device_change": ({"DEVICE_CHANGE"}, "customer.id", None, None, "since", False),
    "f.mins_since_fail": ({"LOGIN"}, "customer.id", None, _fail, "since", False),
    "f.mins_since_login": ({"LOGIN"}, "customer.id", None, lambda e: e.get("success") is True, "since", False),
    "f.mins_since_out": (OUT_TYPES, "account_id", None, None, "since", False),
    "f.mins_since_reset": ({"PASSWORD_RESET"}, "customer.id", None, None, "since", False),
    "f.mins_since_sim_swap": ({"SIM_SWAP"}, "customer.id", None, None, "since", False),
    "f.new_device": ({"DEVICE_CHANGE"}, "customer.id", None, None, ("last", "new_device_id"), False),
    "f.out_cnt_60m": (OUT_TYPES, "account_id", 60, None, "count", False),
    "f.out_new_sum_90m": ({"TRANSFER"}, "account_id", 90,
                          lambda e: get_path(e, "counterparty.first_seen") is None, "sum", False),
    "f.out_sum_30m_inc": (OUT_TYPES, "account_id", 30, None, "sum", True),
    "f.payers_60m": ({"TRANSFER"}, "counterparty.account_id", 60, None, ("distinct", "account_id"), False),
    "f.senders_15m": ({"TRANSFER"}, "counterparty.account_id", 15, None, ("distinct", "account_id"), True),
    "f.senders_to_cp_60m": ({"TRANSFER"}, "counterparty.account_id", 60, None, ("distinct", "account_id"), True),
    "f.small_card_10m": ({"CARD_TXN"}, "card_id", 10,
                         lambda e: is_int(e.get("amount")) and e["amount"] <= 100, "count", False),
    "f.tr_max_60m": ({"TRANSFER"}, "account_id", 60, None, "max", False),
}
for _n in (20, 30, 45, 60):
    FEATURES[f"f.failed_logins_{_n}m"] = ({"LOGIN"}, "customer.id", _n, _fail, "count", False)
for _n in (10, 15, 20, 25, 30):
    FEATURES[f"f.out_count_{_n}m"] = (OUT_TYPES, "account_id", _n, None, "count", False)
for _n in (15, 30, 60, 90):
    FEATURES[f"f.out_sum_{_n}m"] = (OUT_TYPES, "account_id", _n, None, "sum", False)

BUILTINS = {"account.balance", "txn.hour", "txn.geo_is_home", "txn.amount_pct_of_monthly_avg",
            "counterparty.is_new", "counterparty.first_seen_days", "counterparty.confirmed_fraud",
            "counterparty.mins_since_beneficiary_add"}


def _jkey(v):
    return json.dumps(v, sort_keys=True)


def compute_feature(name, ev, ts, history):
    """history: list of (event, ts) processed earlier this night, in seq order."""
    types, key, win, flt, agg, inc = FEATURES[name]
    kv = get_path(ev, key)
    if kv is None:
        return None
    cands = [(e, t) for e, t in history
             if e["type"] in types and get_path(e, key) == kv and type(get_path(e, key)) is type(kv)
             and (flt is None or flt(e)) and (win is None or ts - win * 60 <= t <= ts)]
    if inc and ev["type"] in types and (flt is None or flt(ev)):
        cands.append((ev, ts))
    if agg == "count":
        return len(cands)
    if agg == "sum":
        return sum(e["amount"] for e, _ in cands if is_int(e.get("amount")))
    if agg == "max":
        vals = [e["amount"] for e, _ in cands if is_int(e.get("amount"))]
        return max(vals) if vals else None
    if agg == "since":
        return int((ts - cands[-1][1]) // 60) if cands else None
    kind, path = agg
    if kind == "distinct":
        return len({_jkey(get_path(e, path)) for e, _ in cands if get_path(e, path) is not None})
    return get_path(cands[-1][0], path) if cands else None  # last


def dhaka(ts):
    return datetime.fromtimestamp(ts, DHAKA)


def compute_builtin(name, ev, ts, ctx):
    t = ev["type"]
    if t not in OUT_TYPES:
        return None
    if name == "account.balance":
        return ctx["balance_before"]
    if name == "txn.hour":
        return dhaka(ts).hour
    if name == "txn.geo_is_home":
        if ev.get("geo") is None:
            return None
        return ev["geo"] == get_path(ev, "customer.home_geo")
    if name == "txn.amount_pct_of_monthly_avg":
        avg = get_path(ev, "customer.avg_monthly_out")
        avg = avg if is_int(avg) else 0
        return (ev["amount"] * 100) // max(1, avg)
    if t != "TRANSFER":
        return None
    cp = ev["counterparty"]
    if name == "counterparty.is_new":
        return cp.get("first_seen") is None
    if name == "counterparty.first_seen_days":
        if cp.get("first_seen") is None:
            return None
        return (dhaka(ts).date() - date.fromisoformat(cp["first_seen"])).days
    if name == "counterparty.confirmed_fraud":
        return cp["account_id"] in ctx["fraud_payees"]
    if name == "counterparty.mins_since_beneficiary_add":
        cust = get_path(ev, "customer.id")
        last = None
        for e, et in ctx["history"]:
            if e["type"] == "BENEFICIARY_ADD" and get_path(e, "customer.id") == cust \
                    and get_path(e, "beneficiary.account_id") == cp["account_id"]:
                last = et
        return None if last is None else int((ts - last) // 60)
    return None


def fact_value(name, ev, ts, ctx, cache):
    if name in cache:
        return cache[name]
    if name.startswith("event."):
        v = get_path(ev, name[6:])
    elif name in FEATURES:
        v = compute_feature(name, ev, ts, ctx["history"])
    elif name in BUILTINS:
        v = compute_builtin(name, ev, ts, ctx)
    else:
        v = None  # not in the keyword table: missing
    cache[name] = v
    return v


# ---------------------------------------------------------------- rule evaluation
def _jt(v):
    if isinstance(v, bool):
        return "b"
    if isinstance(v, (int, float)):
        return "n"
    return type(v).__name__


def _norm(s):
    return unicodedata.normalize("NFC", s).lower()


def leaf(f, op, v):
    if op == "is_missing":
        return f is None
    if f is None:
        return False
    if op in ("eq", "neq"):
        if _jt(f) != _jt(v):
            return False
        return (f == v) if op == "eq" else (f != v)
    if op in ("gt", "gte", "lt", "lte"):
        if _jt(f) != "n" or _jt(v) != "n":
            return False
        return {"gt": f > v, "gte": f >= v, "lt": f < v, "lte": f <= v}[op]
    if op in ("in", "not_in"):
        if not isinstance(v, list):
            return False
        hit = any(_jt(x) == _jt(f) and x == f for x in v)
        return hit if op == "in" else not hit
    if op == "contains_any":
        if not isinstance(f, str) or not isinstance(v, list):
            return False
        nf = _norm(f)
        return any(isinstance(x, str) and _norm(x) in nf for x in v)
    return False


def eval_cond(c, get):
    if "all" in c:
        return all(eval_cond(x, get) for x in c["all"])
    if "any" in c:
        return any(eval_cond(x, get) for x in c["any"])
    if "not" in c:
        return not eval_cond(c["not"], get)
    return leaf(get(c["fact"]), c["op"], c.get("value"))


def facts_read(cond, out):
    if "all" in cond or "any" in cond:
        for x in cond.get("all", cond.get("any", [])):
            facts_read(x, out)
    elif "not" in cond:
        facts_read(cond["not"], out)
    else:
        out.append(cond["fact"])
    return out


def run_rules(ruleset, ev, ts, ctx):
    """ruleset: {"default":..., "rules":[compiled rule with id/priority/enabled/when/then/stop]}.
    Returns decision, reasons, matched ids, freeze flag, facts dict."""
    cache = {}
    get = lambda n: fact_value(n, ev, ts, ctx, cache)
    rules = sorted((r for r in ruleset["rules"] if r["enabled"]), key=lambda r: (r["priority"], r["id"]))
    facts = {}
    for r in rules:
        if r.get("when") is None:
            continue
        for n in facts_read(r["when"], []):
            if (n in FEATURES or n in BUILTINS) and n not in facts:
                facts[n] = get(n)
    matched = []
    for r in rules:
        if r.get("when") is None:  # rule we could not compile: never matches
            continue
        if eval_cond(r["when"], get):
            matched.append(r)
            if r["stop"]:
                break
    if not matched:
        d = ruleset["default"]
        return d["decision"], [d["reason"]], [], False, facts
    decision = max((r["then"]["decision"] for r in matched), key=SEVERITY.get)
    reasons = []
    for r in matched:  # organizers' clarification: only rules whose decision is the winning decision
        rc = r["then"]["reason"]
        if r["then"]["decision"] == decision and rc != "NONE" and rc not in reasons:
            reasons.append(rc)
    freeze = decision == "DECLINE" and any(r["then"]["decision"] == "DECLINE" and r["then"].get("freeze")
                                           for r in matched)
    return decision, reasons or ["NONE"], [r["id"] for r in matched], freeze, facts
