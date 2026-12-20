"""5M Poly AI: the desktop application.

Packaged by "Build app.py" into "5M Poly AI.exe". Starts the bot in the background and shows its dashboard in a native
window (Windows WebView2, no browser). Closing the window stops the bot.

The bot itself is btc5_call_bot.py next to the .exe, so the dashboard's Update button can replace it without a rebuild.
"""
import os
import subprocess
import sys
import time
import urllib.request

if "--engine" in sys.argv:   # the same program, started again to run the bot
    sys.argv.remove("--engine")
    import runpy
    _here = os.path.dirname(os.path.abspath(sys.executable if getattr(sys, "frozen", False) else __file__))
    _ext = os.path.join(_here, "btc5_call_bot.py")
    if os.path.exists(_ext):   # the btc5_call_bot.py next to the program wins, so updates need no rebuild
        sys.argv[0] = _ext
        sys.path.insert(0, _here)
        runpy.run_path(_ext, run_name="__main__")
    else:
        runpy.run_module("btc5_call_bot", run_name="__main__")
    sys.exit(0)

if False:   # never runs: makes the packager include what the bot (and future versions) may use
    import argparse, asyncio, base64, csv, json, math, socket, ssl, statistics, threading, urllib.error, shutil  # noqa
    import re, random, hashlib, hmac, zlib, gzip, io, queue, decimal, fractions, zoneinfo, email, http.client  # noqa
    import http.server, concurrent.futures, atexit, datetime, collections, itertools, functools, string  # noqa
    import textwrap, uuid, bisect, heapq, copy, glob, logging, logging.handlers, dataclasses, typing, webbrowser  # noqa
    import websockets, websockets.client, httpx, nacl, nacl.signing, polymarket_us  # noqa
    import btc5_call_bot  # noqa

FROZEN = getattr(sys, "frozen", False)
HERE = os.path.dirname(os.path.abspath(sys.executable if FROZEN else __file__))
PORT_FILE = os.path.join(HERE, "app_port_5m.txt")
LOG = os.path.join(HERE, "bot_output_5m.log")
NO_WINDOW = 0x08000000 if os.name == "nt" else 0
TITLE = "5M Poly AI"


def url():
    try:
        return "http://localhost:%d" % int(open(PORT_FILE).read().strip())
    except Exception:
        return "http://localhost:8791"


def is_up(u):
    try:
        urllib.request.urlopen(u + "/api/debug", timeout=1.5)
        return True
    except Exception:
        return False


def message(text):
    try:
        import ctypes
        ctypes.windll.user32.MessageBoxW(None, text, TITLE, 0x40)
    except Exception:
        print(text)


def start_bot():
    try:
        os.remove(PORT_FILE)
    except Exception:
        pass
    cmd = [sys.executable, "--engine"] if FROZEN else [sys.executable, os.path.join(HERE, "btc5_call_bot.py")]
    log = open(LOG, "a", buffering=1, encoding="utf-8")
    log.write("\n===== started %s =====\n" % time.strftime("%Y-%m-%d %H:%M:%S"))
    env = dict(os.environ, PYTHONIOENCODING="utf-8")
    return subprocess.Popen(cmd + ["--app"], cwd=HERE, stdout=log, stderr=log, stdin=subprocess.DEVNULL,
                            creationflags=NO_WINDOW, env=env)


def stop_bot(bot):
    try:   # ask the bot to stop (also reaches it after it restarted itself to install an update)
        urllib.request.urlopen(url() + "/api/quit", timeout=2)
        time.sleep(1.5)
    except Exception:
        pass
    if bot is None or bot.poll() is not None:
        return
    if os.name == "nt":
        subprocess.run(["taskkill", "/PID", str(bot.pid), "/T", "/F"], creationflags=NO_WINDOW,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    else:
        bot.terminate()


def edge_window(u):
    """Fallback if the native window can't start: Edge or Chrome in app mode (its own window, no address bar)."""
    pf, pf86, local = os.environ.get("ProgramFiles", ""), os.environ.get("ProgramFiles(x86)", ""), os.environ.get("LOCALAPPDATA", "")
    for b in (os.path.join(pf86, r"Microsoft\Edge\Application\msedge.exe"), os.path.join(pf, r"Microsoft\Edge\Application\msedge.exe"),
              os.path.join(pf, r"Google\Chrome\Application\chrome.exe"), os.path.join(local, r"Google\Chrome\Application\chrome.exe")):
        if b and os.path.exists(b):
            subprocess.Popen([b, "--app=" + u, "--user-data-dir=" + os.path.join(HERE, ".app_window_5m"), "--window-size=1500,960",
                              "--no-first-run", "--no-default-browser-check", "--autoplay-policy=no-user-gesture-required"]).wait()
            return True
    return False


def main():
    bot, u = None, url()
    if not is_up(u):
        bot = start_bot()
        for _ in range(90):   # up to 45 s: the packaged program unpacks itself first
            time.sleep(0.5)
            u = url()
            if is_up(u):
                break
            if bot.poll() is not None and not is_up(url()):
                message("The bot stopped while starting. Details are in bot_output_5m.log next to the program.")
                return
        else:
            message("The bot is taking a long time to start. Details are in bot_output_5m.log next to the program.")
    try:
        os.environ.setdefault("WEBVIEW2_ADDITIONAL_BROWSER_ARGUMENTS", "--autoplay-policy=no-user-gesture-required")
        import webview
        webview.create_window(TITLE, u, width=1500, height=960, min_size=(900, 620), background_color="#0e1116")
        webview.start(private_mode=False, storage_path=os.path.join(HERE, ".app_storage_5m"))
    except Exception as e:
        with open(LOG, "a", encoding="utf-8") as f:
            f.write("native window unavailable (%s); using an Edge/Chrome app window\n" % e)
        if not edge_window(u):
            import webbrowser
            webbrowser.open(u)
            message("The dashboard opened in your browser. Click OK to stop the bot.")
    if bot is not None:   # only stop a bot this window started
        stop_bot(bot)


if __name__ == "__main__":
    main()
