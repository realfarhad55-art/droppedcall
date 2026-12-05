#!/usr/bin/env python3
"""
sync_dropbot_channels_dec01.py - Sync dropbot's channels.json to the main
bot's channels.json (one-way: main bot is the source of truth).

Problem (proven Dec 1 ~14:31 PKT): MAIN bot channels.json has 87 channels,
DROPBOT channels.json has 139. The 52 extra channels are ones the user
removed from the main bot (/removechannel) but the dropbot never heard
about. When the dropbot restarts, its userbot (@Wizard_Scan) re-joins
ALL 139 channels in ITS list, including the 52 removed ones. Same for
the main bot's userbot if its list is stale. Result: removed channels
keep coming back after every reset.

Fix: remove from the dropbot's list every channel NOT in the main bot's
list. The main bot's list is the source of truth (it is what
/removechannel edits). After syncing, a dropbot restart only joins the
87 tracked channels. Channels are matched case-insensitively, and the
dropbot's original casing is preserved for channels that stay.

This script ONLY fixes the LIST (stops future re-joins). It does NOT make
@Wizard_Scan leave channels it already re-joined - use
leave_untracked_channels_dec01.py for that, or leave them manually in
Telegram. Run this script FIRST, then restart dropbot.service.

Usage (on the VPS):
  python3 sync_dropbot_channels_dec01.py
  systemctl restart dropbot.service

Files: /opt/bot/data/channels.json (read-only source),
/opt/dropbot/data/channels.json (backed up, then rewritten).
Marker: SYNC_DROPBOT_CHANNELS_DEC01. Idempotent (second run removes 0).
"""
import json
import os
import shutil

MAIN_PATH = "/opt/bot/data/channels.json"
DROP_PATH = "/opt/dropbot/data/channels.json"
MARKER = "SYNC_DROPBOT_CHANNELS_DEC01"


def _load(path):
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    if isinstance(data, dict):
        return list(data.keys())
    if isinstance(data, list):
        return list(data)
    raise ValueError("unexpected channels.json shape: %s" % type(data))


def main():
    main_list = _load(MAIN_PATH)
    drop_list = _load(DROP_PATH)
    main_lower = {c.lower(): c for c in main_list}
    keep = [c for c in drop_list if c.lower() in main_lower]
    removed = [c for c in drop_list if c.lower() not in main_lower]
    print("MAIN: %d channels" % len(main_list))
    print("DROPBOT before: %d channels" % len(drop_list))
    print("DROPBOT after: %d channels" % len(keep))
    print("Removed %d untracked channels:" % len(removed))
    for c in sorted(removed):
        print("  - %s" % c)
    if not removed:
        print("SYNC: already in sync, nothing to do.")
        return 0
    bak = DROP_PATH + ".bak_" + MARKER
    shutil.copy2(DROP_PATH, bak)
    print("Backup: %s" % bak)
    # Preserve the dropbot file's original shape (list vs dict).
    with open(DROP_PATH, "r", encoding="utf-8") as f:
        orig = json.load(f)
    if isinstance(orig, dict):
        new_data = {c: orig[c] for c in keep if c in orig}
    else:
        new_data = keep
    with open(DROP_PATH, "w", encoding="utf-8") as f:
        json.dump(new_data, f, indent=2, ensure_ascii=False)
    print("DONE %s: dropbot channels.json synced to main bot's list." % MARKER)
    print("Next: systemctl restart dropbot.service")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
