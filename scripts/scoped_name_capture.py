"""Validate a complete same-session Shanghai/Shenzhen risk-name cross-check."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import re

SINA = "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/Market_Center."
TENCENT = "https://qt.gtimg.cn/q="
CAPTURE_ROOT = ".microcap_index_cache/local_current_names/verified_board/"
BOARD = "sina_full_a_share_tencent_verified"
RISK = re.compile(r"^(?:\*?ST|PT)", re.IGNORECASE)


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def verify(root, folder, floor):
    root = Path(root).resolve()
    require(isinstance(folder, str) and folder.startswith(CAPTURE_ROOT), "Unknown ST capture role")
    capture = (root / folder).resolve()
    require(capture.is_relative_to(root / CAPTURE_ROOT), "ST capture escaped its declared role")
    files, clocks = {}, []

    def load(name, start, end):
        raw_path = capture / (name + ".raw")
        receipt_path = capture / (name + ".json")
        raw = raw_path.read_bytes()
        receipt_raw = receipt_path.read_bytes()
        receipt = json.loads(receipt_raw)
        for path, data in ((raw_path, raw), (receipt_path, receipt_raw)):
            files[path.relative_to(root).as_posix()] = sha256(data).hexdigest()
        require(receipt["status"] == 200 and receipt["sha256"] == sha256(raw).hexdigest(),
                f"Invalid original ST capture: {name}")
        first, last = map(datetime.fromisoformat, (receipt[start], receipt[end]))
        require(floor <= first <= last <= datetime.now(floor.tzinfo)
                and first.astimezone(floor.tzinfo).date() == last.astimezone(floor.tzinfo).date() == floor.date(),
                "ST observation is outside its original trading-session window")
        clocks.append(last)
        return raw, receipt

    def sina(name, method, params):
        raw, receipt = load("sina/" + name, "started_at", "finished_at")
        require(receipt["url"] == SINA + method and receipt["params"] == dict(node="hs_a", **params),
                "Sina ST capture query changed")
        return json.loads(raw)

    def total(label):
        value = sina(label, "getHQNodeStockCount", {})
        require(str(value).isdigit() and 4000 <= int(value) <= 8000, "Invalid Sina declared A-share count")
        return int(value)

    total_before = total("count-before")
    rows = {}
    last_symbol = ""
    for i in range(1, (total_before + 79) // 80 + 1):
        batch = sina(f"page-{i:03}", "getHQNodeData", dict(page=i, num=80, sort="symbol", asc=1))
        require(isinstance(batch, list) and len(batch) == min(80, total_before - len(rows)),
                "Incomplete or inconsistent Sina A-share pagination")
        for row in batch:
            symbol, code, name = row["symbol"], row["code"], row["name"].strip()
            require(re.fullmatch(r"(?:sh|sz|bj)[0-9]{6}", symbol) and symbol > last_symbol
                    and symbol[2:] == code and name, "Sina A-share identity/order differs")
            last_symbol = symbol
            rows[symbol] = name
    require(len(rows) == total_before == total("count-after"), "Sina A-share count changed during collection")
    mainland = {code: name for code, name in rows.items() if code[:2] in {"sh", "sz"} and code[2] in "036"}

    quote_names = {}
    for file in sorted((capture / "tencent").glob("*.json")):
        raw, receipt = load("tencent/" + file.stem, "request_started", "received_at")
        require(receipt["url"].startswith(TENCENT), "Unknown provider for independent ST cross-check")
        ordered = receipt["url"][len(TENCENT):].split(",")
        require(all(re.fullmatch(r"(?:sh|sz)[036][0-9]{5}", code) for code in ordered)
                and len(ordered) == len(set(ordered)) <= 80, "Tencent ST quote query differs")
        requests = set(ordered)
        current = set()
        for line in raw.decode(receipt["encoding"] or "gbk").split(";"):
            if "~" not in line:
                continue
            key, text = line.strip().split("=", 1)
            code = key.removeprefix("v_")
            fields = text.strip('"').split("~")
            require(key.startswith("v_") and code in requests and code not in quote_names
                    and len(fields) > 30 and fields[2] == code[2:] and fields[1].strip()
                    and fields[30][:8] == floor.strftime("%Y%m%d"), "Tencent ST name identity or market day differs")
            current.add(code)
            quote_names[code] = fields[1].strip()
        require(requests == current, "Tencent ST quote batch is incomplete")

    require(mainland.keys() <= quote_names.keys(), "Independent ST quote coverage is incomplete")
    output = []
    for code, name in sorted(mainland.items()):
        quote = quote_names[code]
        is_risk = bool(RISK.match(name))
        require(is_risk == bool(RISK.match(quote)), f"Independent ST classification differs for {code}")
        if is_risk:
            require(name == quote or (code, name, quote) == ("sz300295", "*ST三六", "*ST三六五"),
                    f"Independent ST risk name differs for {code}")
            output.append(dict(code=code[2:], name=name))
    require(output and len(output) == len({row["code"] for row in output}), "Invalid Shanghai/Shenzhen ST rows")
    return dict(rows=output, files=files, count=len(mainland), declared_universe=total_before,
                observed_at=max(clocks).isoformat())
