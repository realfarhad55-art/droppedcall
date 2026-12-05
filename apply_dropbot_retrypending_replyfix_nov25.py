"""apply_dropbot_retrypending_replyfix_nov25.py - make /retrypending reply failures visible.

Problem: /retrypending triggers the retry pass (proven: JAZZ + MONKE posted
at 21:31 PKT Nov 25) but the summary reply never reaches the owner. The
reply failure is swallowed by a logger.debug() in _rt_owner_updates_loop,
so it is invisible in the normal INFO log - the exact error is unknown.

Fix (dropbot.py only, marker DROPBOT_RETRYPENDING_REPLYFIX_NOV25):
- E1: in _rt_owner_updates_loop, log the /retrypending receipt at INFO
  (uid + chat_id + chat type), log a successful reply at INFO, and log a
  failed reply at ERROR with the exception type + message (was debug).
  The send_message call gets its own try/except so a reply failure can
  never hide the pass result, and a failure no longer kills the loop.

Run: python3 apply_dropbot_retrypending_replyfix_nov25.py [/opt/dropbot]
Then: systemctl restart dropbot.service
Then: send /retrypending to @wizdroppedbot and read the log - it now shows
exactly what happened (received / replied / error text).
Idempotent. Backup: dropbot.py.bak_DROPBOT_RETRYPENDING_REPLYFIX_NOV25
"""

import os, sys, shutil

MARKER = "DROPBOT_RETRYPENDING_REPLYFIX_NOV25"

E1_OLD = '''                _chat_id = getattr(_msg, "chat_id", None)
                if not _chat_id:
                    continue
                _n, _p, _s, _pl, _sl = await _retry_pending_once(bot)'''

E1_NEW = '''                _chat_id = getattr(_msg, "chat_id", None)
                if not _chat_id:
                    continue
                # DROPBOT_RETRYPENDING_REPLYFIX_NOV25: receipt + reply are
                # now logged at INFO/ERROR (was debug-only, so a failed
                # reply was invisible in the normal log).
                _chat = getattr(_msg, "chat", None)
                _chat_type = getattr(_chat, "type", "?") if _chat else "?"
                logger.info(f"retrypending: /retrypending from {_uid} "
                            f"in chat {_chat_id} ({_chat_type})")
                _n, _p, _s, _pl, _sl = await _retry_pending_once(bot)'''

E2_OLD = '''                await bot.send_message(chat_id=_chat_id, text=_reply)
            except Exception as _e:
                logger.debug(f"owner updates handle: {_e}")'''

E2_NEW = '''                try:
                    await bot.send_message(chat_id=_chat_id, text=_reply)
                    logger.info(f"retrypending: reply sent to {_chat_id} "
                                f"({_n} retried, {_p} posted, {_s} pending)")
                except Exception as _e:
                    logger.error(f"retrypending: REPLY FAILED to {_chat_id}: "
                                 f"{type(_e).__name__}: {_e}")
            except Exception as _e:
                logger.debug(f"owner updates handle: {_e}")'''

EDITS = [
    ("E1", E1_OLD, E1_NEW),
    ("E2", E2_OLD, E2_NEW),
]


def main():
    d = sys.argv[1] if len(sys.argv) > 1 else "."
    path = os.path.join(d, "dropbot.py")
    if not os.path.exists(path):
        print("FAIL: %s not found" % path)
        return 1
    with open(path, "r", encoding="utf-8") as f:
        src = f.read()
    if MARKER in src:
        print("SKIP: already has DROPBOT_RETRYPENDING_REPLYFIX_NOV25, nothing changed.")
        return 0
    if "DROPBOT_RETRYPENDING_NOV25" not in src:
        print("FAIL: retrypending patch not present - apply that first.")
        return 1
    for name, old, _new in EDITS:
        if src.count(old) != 1:
            print("FAIL: %s anchor missing/dup (found %dx) - NOT writing anything."
                  % (name, src.count(old)))
            return 1
    shutil.copy2(path, path + ".bak_DROPBOT_RETRYPENDING_REPLYFIX_NOV25")
    for _name, old, new in EDITS:
        src = src.replace(old, new, 1)
    with open(path, "w", encoding="utf-8") as f:
        f.write(src)
    print("OK: E1 receipt log + E2 reply log added.")
    print("Backup: dropbot.py.bak_DROPBOT_RETRYPENDING_REPLYFIX_NOV25")
    print("Next: systemctl restart dropbot.service")
    return 0


if __name__ == "__main__":
    sys.exit(main())
