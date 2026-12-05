#!/usr/bin/env python3
"""Add ONE debug log line to dropbot's _realtime_handler so we can see
whether a posted CA ever reaches _process_new_call.

This is a DIAGNOSTIC patch only (HYPERLIQ_DEBUG_DEC01). It adds a single
logger.info line right before _process_new_call is called, logging the
channel, message id and the first 60 chars of the message text. It changes
no behaviour, no filtering, no posting.

Deploy: run in /opt/dropbot, then restart dropbot.service. After the user
posts the PURR CA in wizardscantest, grep the log for "RT-DBG" — if the
line appears for PURR, _process_new_call IS invoked and the failure is
inside it; if it never appears, Telethon never delivered the message to
the handler (channel/dedup problem).

To remove: the patch is idempotent and reversible — restore from the .bak
file it creates (dropbot.py.bak_HYPERLIQ_DEBUG_DEC01).
"""
import re
import shutil
import sys

MARKER = "HYPERLIQ_DEBUG_DEC01"
FILE = "dropbot.py"

# Anchor: the exact line (with its 16-space indent) that calls
# _process_new_call from the realtime handler.
ANCHOR = "                await _process_new_call(_bot_ref, username, msg_id, text, getattr(event, \"date\", None))"
DEBUG_LINE = (
    "                logger.info(f\"RT-DBG @{username}/{msg_id} text={(text or '')[:60]!r}\")\n"
)

def main():
    src = open(FILE, encoding="utf-8").read()
    if "RT-DBG" in src:
        print("ALREADY APPLIED — nothing to do.")
        return 0
    if ANCHOR not in src:
        print("ANCHOR NOT FOUND — aborting, file untouched.")
        return 1
    shutil.copy(FILE, FILE + ".bak_" + MARKER)
    new = src.replace(ANCHOR, DEBUG_LINE + ANCHOR, 1)
    if new == src:
        print("REPLACE FAILED — aborting, file untouched.")
        return 1
    open(FILE, "w", encoding="utf-8").write(new)
    print(f"APPLIED {MARKER}. Backup: {FILE}.bak_{MARKER}")
    print("Restart dropbot, post the PURR CA, then grep the log for RT-DBG.")
    return 0

if __name__ == "__main__":
    sys.exit(main())
