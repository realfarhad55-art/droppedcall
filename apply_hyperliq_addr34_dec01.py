#!/usr/bin/env python3
"""Fix Hyperliquid tracking: accept Hyperliquid's 34-char token addresses.

ROOT CAUSE (proven live Dec 1 00:50 PKT): Hyperliquid token addresses from
DexScreener are 0x + 32 hex chars = 34 chars total (e.g. PURR
0xc1fb593aeffbeb02f85e0308e9956a90), NOT the standard 0x + 40 hex = 42.
The dropbot's CA extraction only accepted 42/66-char 0x addresses, so
extract_ca() returned None for EVERY Hyperliquid token -> _process_new_call
returned False silently -> no dropped call, no log line. Monad/Elysium use
standard 42-char addresses, which is why they worked.

This patch (HYPERLIQ_ADDR34_DEC01):
  1. ETH_CA_PATTERN + _EVM_ADDR + _LABELED_CA_RE: accept 0x + 32 hex.
  2. Every `len(ca) in (42, 66)` check -> (34, 42, 66) so the 34-char
     address is treated as EVM-ambiguous (DexScreener path, not Birdeye).
  3. _dex_candidate_chains: include "hyperliquid" (+ "monad", "elysium")
     so the chain-scoped v1 fallback can find the new chains.
  4. _SLUG_TO_DISP: add hyperliquid/monad/elysium display names.

Deploy: run in /opt/dropbot, then restart dropbot.service. Then post a
Hyperliquid CA (PURR) — the dropped call must arrive. The RT-DBG / PC-DBG
debug lines from the earlier diagnostic patches are NOT removed by this
patch; remove them later by restoring from the .bak files if wanted.
"""
import re
import shutil
import sys

MARKER = "HYPERLIQ_ADDR34_DEC01"
FILE = "dropbot.py"

def main():
    src = open(FILE, encoding="utf-8").read()
    if MARKER in src:
        print("ALREADY APPLIED — nothing to do.")
        return 0

    edits = []

    # 1. ETH_CA_PATTERN (line ~343) — the generic-scan regex used by extract_ca.
    old = "ETH_CA_PATTERN = re.compile(r'0x[a-fA-F0-9]{64}(?![a-fA-F0-9])|0x[a-fA-F0-9]{40}(?![a-fA-F0-9])')"
    new = "ETH_CA_PATTERN = re.compile(r'0x[a-fA-F0-9]{64}(?![a-fA-F0-9])|0x[a-fA-F0-9]{40}(?![a-fA-F0-9])|0x[a-fA-F0-9]{32}(?![a-fA-F0-9])')  # HYPERLIQ_ADDR34_DEC01: Hyperliquid uses 0x+32hex (34 chars)"
    edits.append((old, new, "ETH_CA_PATTERN"))

    # 2. _EVM_ADDR (line ~2800) — same pattern, used by the link extractors.
    old = "_EVM_ADDR     = r'0x[a-fA-F0-9]{64}(?![a-fA-F0-9])|0x[a-fA-F0-9]{40}(?![a-fA-F0-9])'"
    new = "_EVM_ADDR     = r'0x[a-fA-F0-9]{64}(?![a-fA-F0-9])|0x[a-fA-F0-9]{40}(?![a-fA-F0-9])|0x[a-fA-F0-9]{32}(?![a-fA-F0-9])'  # HYPERLIQ_ADDR34_DEC01"
    edits.append((old, new, "_EVM_ADDR"))

    # 3. _LABELED_CA_RE (line ~2750) — the "Ca: ..." labeled-line regex.
    # NOTE: the line ends with a comma (re.IGNORECASE follows) — keep it.
    old = "    r'`?([1-9A-HJ-NP-Za-km-z]{32,50}|0x[a-fA-F0-9]{64}|0x[a-fA-F0-9]{40})`?',"
    new = "    r'`?([1-9A-HJ-NP-Za-km-z]{32,50}|0x[a-fA-F0-9]{64}|0x[a-fA-F0-9]{40}|0x[a-fA-F0-9]{32})`?',  # HYPERLIQ_ADDR34_DEC01"
    edits.append((old, new, "_LABELED_CA_RE"))

    # 4. Every `len(ca) in (42, 66)` -> (34, 42, 66). All of these gate the
    # EVM-ambiguous path (_dex_candidate_chains, _classify_ca, _valid_ca,
    # is_evm_ambiguous x3). A single global replace is correct for all.
    n_len = src.count("len(ca) in (42, 66)")
    if n_len == 0:
        print("len(ca) check NOT FOUND — aborting, file untouched.")
        return 1

    # 5. _dex_candidate_chains return list — add the three new chains.
    old = '        return ["ethereum", "bsc", "base", "robinhood"]'
    new = '        return ["ethereum", "bsc", "base", "robinhood", "hyperliquid", "monad", "elysium"]  # HYPERLIQ_ADDR34_DEC01'
    edits.append((old, new, "_dex_candidate_chains"))

    # 6. _SLUG_TO_DISP — add display names for the three new chains.
    old = '''_SLUG_TO_DISP = {"solana": "SOL", "ethereum": "ETH", "eth": "ETH", "bsc": "BNB",
                 "base": "BASE", "ton": "TON", "robinhood": "RH", "arc": "ARC"}'''
    new = '''_SLUG_TO_DISP = {"solana": "SOL", "ethereum": "ETH", "eth": "ETH", "bsc": "BNB",
                 "base": "BASE", "ton": "TON", "robinhood": "RH", "arc": "ARC",
                 "hyperliquid": "HYPERLIQUID", "monad": "MONAD", "elysium": "ELYSIUM"}  # HYPERLIQ_ADDR34_DEC01'''
    edits.append((old, new, "_SLUG_TO_DISP"))

    # Verify all anchors exist before writing anything.
    for old, _new, name in edits:
        if old not in src:
            print(f"{name} NOT FOUND — aborting, file untouched.")
            return 1

    shutil.copy(FILE, FILE + ".bak_" + MARKER)
    new_src = src
    for old, new, _name in edits:
        new_src = new_src.replace(old, new, 1)
    # Global replace for the len checks (counted above).
    new_src = new_src.replace("len(ca) in (42, 66)", "len(ca) in (34, 42, 66)")
    # Marker comment so idempotency works even if a line is re-edited.
    if MARKER not in new_src:
        new_src = new_src.replace(
            "ETH_CA_PATTERN = re.compile",
            f"# {MARKER}\nETH_CA_PATTERN = re.compile", 1)
    open(FILE, "w", encoding="utf-8").write(new_src)
    print(f"APPLIED {MARKER}. Backup: {FILE}.bak_{MARKER}")
    print(f"  - ETH_CA_PATTERN / _EVM_ADDR / _LABELED_CA_RE: accept 0x+32hex")
    print(f"  - len(ca) checks updated: {n_len} occurrence(s) -> (34, 42, 66)")
    print(f"  - _dex_candidate_chains + _SLUG_TO_DISP: hyperliquid/monad/elysium")
    print("Restart dropbot, then post the PURR CA — the dropped call must arrive.")
    return 0

if __name__ == "__main__":
    sys.exit(main())
