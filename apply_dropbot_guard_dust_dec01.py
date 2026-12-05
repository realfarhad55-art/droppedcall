#!/usr/bin/env python3
"""Dropbot guard: never lock a dust entry MC (< $500).

GUARD_DUST_DEC01: a dust first read (e.g. $100 while the token really trades
at $10K) locked as the entry manufactures fake huge X later (post 120986,
UM token — millions of X). If the reconciled entry is dust but the live
read is >= $500, trust live instead. Either way, force the entry
unconfirmed so monbot gates X alerts (entry_confirmed gate, 120s fail-safe)
until the 48s confirm loop corrects the entry upward.

This does NOT block the dropped call itself — it only corrects the entry
MC and forces confirmation gating, so a wrong MC never becomes a wrong X.

Applies to the live dropbot.py (local copy, which already has
ENTRY_DUST_NOV20). Idempotent, .bak backup, aborts without writing if the
anchor is missing.

Deploy: run in /opt/dropbot, then restart dropbot.service.
"""
import shutil
import sys

MARKER = "GUARD_DUST_DEC01"
FILE = "dropbot.py"

ANCHOR = """                        _entry_confirmed = _src not in ("live", "live_fdv", "post_unconfirmed")"""
REPL = """                        _entry_confirmed = _src not in ("live", "live_fdv", "post_unconfirmed")
                        # GUARD_DUST_DEC01: never trust a dust entry (< $500).
                        # A dust first read manufactures fake huge X later
                        # (post 120986, UM token). If live is >= $500, trust
                        # live; either way force unconfirmed so monbot gates
                        # X alerts until the confirm loop corrects the entry.
                        if _entry_mc < 500:
                            if _live_mc >= 500:
                                _entry_mc, _src = _live_mc, "live"
                                logger.info(f"GUARD_DUST entry lifted to live {fmt_mc(_entry_mc)} @{channel}")
                            _entry_confirmed = False"""

def main():
    src = open(FILE, encoding="utf-8").read()
    if MARKER in src:
        print("ALREADY APPLIED — nothing to do.")
        return 0
    if ANCHOR not in src:
        print("ANCHOR NOT FOUND — aborting, file untouched.")
        return 1
    shutil.copy(FILE, FILE + ".bak_" + MARKER)
    new = src.replace(ANCHOR, REPL, 1)
    if new == src:
        print("REPLACE FAILED — aborting, file untouched.")
        return 1
    open(FILE, "w", encoding="utf-8").write(new)
    print(f"APPLIED {MARKER}. Backup: {FILE}.bak_{MARKER}")
    print("  - GUARD_DUST_DEC01: dust entry (< $500) -> prefer live, force unconfirmed")
    print("Restart dropbot.service.")
    return 0

if __name__ == "__main__":
    sys.exit(main())
