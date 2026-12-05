#!/usr/bin/env python3
"""Add debug logging INSIDE dropbot's _process_new_call to find where a
Hyperliquid CA silently dies.

Requires HYPERLIQ_DEBUG_DEC01 (the RT-DBG handler line) already applied.
This patch adds TWO lines:
  1. Right after extract_ca: logs the (chain_guess, ca) result (or None).
  2. Right after the call_key dup check: logs that dedup passed.
It changes no behaviour — only logging.

Deploy: run in /opt/dropbot, then restart dropbot.service. Post the UBTC
CA, then grep the log for "PC-DBG" — the lines show exactly which step
the CA reaches. If line 1 shows None, extract_ca failed. If line 1 shows
("EVM", ca) but line 2 never appears, the CA died in the bans/dedup/recap
checks. If both appear, the failure is in the fetch/post (later stage).

Revert: restore from dropbot.py.bak_PCDBG_DEC01.
"""
import shutil
import sys

MARKER = "PCDBG_DEC01"
FILE = "dropbot.py"

# Anchor 1: the line right after extract_ca returns, before the
# "if not result" check. We log the result there.
ANCHOR1 = """        result = extract_ca(text) if text else None
        if not result:
            result = extract_ca_from_links(text) if text else None
        if not result:
            return False"""
REPL1 = """        result = extract_ca(text) if text else None
        if not result:
            result = extract_ca_from_links(text) if text else None
        logger.info(f"PC-DBG @{channel}/{msg_id_str} extract_ca -> {result}")
        if not result:
            return False"""

# Anchor 2: the line right after the call_key dup check passes.
ANCHOR2 = """        call_key = f"{channel}_{ca}"
        if call_key in tracked_calls:
            return False"""
REPL2 = """        call_key = f"{channel}_{ca}"
        if call_key in tracked_calls:
            return False
        logger.info(f"PC-DBG @{channel}/{msg_id_str} dedup passed ca={ca[:12]}...")"""

def main():
    src = open(FILE, encoding="utf-8").read()
    if "PC-DBG" in src:
        print("ALREADY APPLIED — nothing to do.")
        return 0
    for anchor, name in ((ANCHOR1, "anchor1 (extract_ca)"), (ANCHOR2, "anchor2 (dedup)")):
        if anchor not in src:
            print(f"{name} NOT FOUND — aborting, file untouched.")
            return 1
    shutil.copy(FILE, FILE + ".bak_" + MARKER)
    new = src.replace(ANCHOR1, REPL1, 1).replace(ANCHOR2, REPL2, 1)
    if new == src:
        print("REPLACE FAILED — aborting, file untouched.")
        return 1
    open(FILE, "w", encoding="utf-8").write(new)
    print(f"APPLIED {MARKER}. Backup: {FILE}.bak_{MARKER}")
    print("Restart dropbot, post the UBTC CA, then grep the log for PC-DBG.")
    return 0

if __name__ == "__main__":
    sys.exit(main())
