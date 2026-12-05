#!/usr/bin/env python3
"""Clear the 41 spam Monad/Elysium entries from dropbot_calls.json.

Context (2026-12-01 ~00:24 PKT): after Monad + Elysium went live, the
dropbot's restart warmup re-processed recent KOL messages containing
Monad/Elysium CAs and posted them as dropped calls (spam). The dropbot
recorded 40 ELYSIUM + 1 MONAD entries in data/dropbot_calls.json. The
dropbot is STOPPED. This script removes ONLY those MONAD/ELYSIUM entries
so the main bot's import job does not re-process them, and so the record
is clean. It does NOT touch any other chain. It backs up the file first.

Run with the dropbot STOPPED:
  cd /opt/dropbot && python3 clear_newchain_spam_dec01.py
Then restart: systemctl start dropbot.service
"""
import json
import os
import shutil
import sys

PATH = "data/dropbot_calls.json"
CHAINS = {"MONAD", "ELYSIUM"}


def _chain_of(entry):
    if isinstance(entry, dict):
        c = entry.get("chain") or entry.get("chain_id") or entry.get("chainId") or ""
        return str(c).strip().upper()
    return ""


def main():
    if not os.path.exists(PATH):
        print("NOT FOUND: %s" % PATH)
        return 1
    with open(PATH, encoding="utf-8") as f:
        data = json.load(f)
    bak = PATH + ".bak_spam_dec01"
    shutil.copy2(PATH, bak)
    print("Backup: %s" % bak)

    removed = 0
    if isinstance(data, dict):
        keys = [k for k, v in data.items() if _chain_of(v) in CHAINS]
        # also catch keys that ARE the chain (some records key by chain)
        for k in list(data.keys()):
            if _chain_of(data[k]) in CHAINS:
                continue
            # if the entry itself is a chain name string
            if isinstance(data[k], str) and data[k].strip().upper() in CHAINS:
                keys.append(k)
        for k in keys:
            del data[k]
            removed += 1
        print("Removed %d MONAD/ELYSIUM entries (dict keys)" % removed)
    elif isinstance(data, list):
        kept = []
        for e in data:
            if _chain_of(e) in CHAINS:
                removed += 1
            else:
                kept.append(e)
        data = kept
        print("Removed %d MONAD/ELYSIUM entries (list items)" % removed)
    else:
        print("UNKNOWN structure: %s, nothing changed" % type(data).__name__)
        return 1

    with open(PATH, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
        f.write("\n")
    print("DONE: %s cleaned, %d removed, %d remain" % (
        PATH, removed,
        len(data) if isinstance(data, (dict, list)) else -1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
