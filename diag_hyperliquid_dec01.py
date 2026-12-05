#!/usr/bin/env python3
"""Diagnose why Hyperliquid (PURR/KNTQ) never tracks in the live dropbot.

Run on the VPS in /opt/dropbot (dropbot can be RUNNING; this only reads):
  cd /opt/dropbot && python3 diag_hyperliquid_dec01.py
It extracts _parse_dex_pairs, _fetch_dex_sync's helpers and SUPPORTED_CHAINS
from the LIVE dropbot.py via AST (no import, no bot start), fetches the real
PURR + KNTQ pairs from DexScreener, and prints exactly what the live code
returns for each. It also prints whether "hyperliquid" is in SUPPORTED_CHAINS
and in _dex_candidate_chains / _SLUG_TO_DISP (the two places the live code
hardcodes the 4 EVM chains and FORGETS the new ones).
"""
import ast
import json
import sys
import urllib.request

CAS = {
    "PURR": "0xc1fb593aeffbeb02f85e0308e9956a90",
    "KNTQ": "0xbd31bd605c0a1b82c72aae3587f9061f",
    "MON": "0x3bd359C1119dA7Da1D913D1C4D2B7c461115433A",
}


def _dex_get(url):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return json.loads(r.read().decode("utf-8", "replace"))
    except Exception as e:
        return {"_error": str(e)}


def main():
    src = open("dropbot.py", encoding="utf-8").read()
    tree = ast.parse(src)
    ns = {}
    want = {"SUPPORTED_CHAINS", "_parse_dex_pairs", "_pick_market_cap",
            "fmt_mc", "_dex_candidate_chains", "_SLUG_TO_DISP"}
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
                getattr(t, "id", "") in want for t in node.targets):
            exec(compile(ast.Module(body=[node], type_ignores=[]), "<x>", "exec"), ns)
        if isinstance(node, ast.FunctionDef) and node.name in want:
            exec(compile(ast.Module(body=[node], type_ignores=[]), "<x>", "exec"), ns)

    print("SUPPORTED_CHAINS has hyperliquid:", "hyperliquid" in ns.get("SUPPORTED_CHAINS", {}))
    print("SUPPORTED_CHAINS has monad:", "monad" in ns.get("SUPPORTED_CHAINS", {}))
    print("SUPPORTED_CHAINS has elysium:", "elysium" in ns.get("SUPPORTED_CHAINS", {}))
    print("_dex_candidate_chains(0x...):", ns["_dex_candidate_chains"]("0x" + "ab" * 20))
    print("_SLUG_TO_DISP keys:", sorted(ns.get("_SLUG_TO_DISP", {}).keys()))
    print()

    for name, ca in CAS.items():
        data = _dex_get(f"https://api.dexscreener.com/latest/dex/tokens/{ca}")
        if isinstance(data, dict) and "_error" in data:
            print(f"{name}: DexScreener fetch ERROR: {data['_error']}")
            continue
        pairs = (data or {}).get("pairs") or []
        print(f"{name}: DexScreener pairs={len(pairs)}", end=" ")
        if pairs:
            p0 = pairs[0]
            print(f"(chain={p0.get('chainId')} mc={p0.get('marketCap')} liq={p0.get('liquidity')})", end=" ")
        res = ns["_parse_dex_pairs"](pairs, 0, ca)
        if res:
            print(f"-> PARSE OK chain={res.get('chain')} sym={res.get('symbol')} mcap={res.get('mcap_fmt')}")
        else:
            print("-> PARSE RETURNED None  <-- THIS IS THE BUG IF HYPERLIQUID")
    return 0


if __name__ == "__main__":
    sys.exit(main())
