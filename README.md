# 5M Poly AI

Call bot for Polymarket US **5-minute Bitcoin Up or Down** markets (`cpc-btc-updown-5m-...`).
It streams Coinbase, Kraken, Bitstamp and Binance.US, lines the price up with the settlement index (CF Benchmarks BRTI,
60-second average), and calls **UP** or **DOWN** only when every filter passes: 2:30 to 0:20 left, at least +10 points
of edge over the ask plus fee held for 4 seconds, a $0.30-$0.82 price, no chop, enough liquidity, and no 3-loss streak.

- **CALL_ONLY** (default): shows calls with entry, model win %, edge, take-profit, stop and hold-or-exit plan.
- **LIVE_TRADE**: trades like paper. It buys each call at the best price there is, up to 3 cents over the call price (or skips it)
  and holds to the end. $1.00 per trade unless the Poly AI app sets another amount; stops for the day at -$10.00.
  Live trading needs live prices, which the Poly AI app sends to this bot, so keep that app open. Without them it
  waits and places nothing.

Everything is logged to `calls_5m.csv`.

## Install (once)

1. Install Python 3.11 or newer from python.org (tick "Add python.exe to PATH").
2. On this page click **Code > Download ZIP**, then extract it to
   `C:\Users\<you>\Documents\Trading\5M Poly AI`.
3. Double-click **`Build app.py`**. It installs what's needed, builds `5M Poly AI.exe`, and adds icons to your
   desktop and Start menu.
4. Open **5M Poly AI** from the desktop.

No build tools? Double-click **`Start in terminal.bat`** instead. It runs the bot in a terminal and opens the same
dashboard in your browser at http://localhost:8791.

### For LIVE_TRADE only: API keys

Create keys at https://polymarket.us/developer, then in PowerShell:

```powershell
setx PM_US_KEY "your-api-key-id"
setx PM_US_SECRET "your-base64-secret"
```

Close and reopen the app, then click **Switch to LIVE** on the dashboard and type `LIVE`. Your keys stay in Windows
and are never uploaded.

## Updates

The app checks this repo every 30 seconds. When a new version is published, it downloads it in the background,
checks it's complete and valid, and the **Update to vN** button lights up green. Click it to install. The old file
is kept as `btc5_call_bot_previous.py`, and the app restarts in a few seconds. Updates never install by themselves,
and never while a live trade is open.

To publish an update: change `btc5_call_bot.py` (its `VERSION = "vN"` line), then set `version.txt` to the same
`vN`. Update both in the same commit.

## Your settings

Put any setting from the top of `btc5_call_bot.py` in `settings_5m.json` next to the app, for example:

```json
{ "MIN_EDGE": 0.12, "PERSIST_SECONDS": 5 }
```

Updates replace `btc5_call_bot.py` but never touch `settings_5m.json`. The dashboard's mode switch saves `MODE` there.

## Reports

```powershell
py btc5_call_bot.py --report            # win rate, calibration by probability bucket, net PnL, skip reasons
py btc5_call_bot.py --fit-calibration   # builds calibration_5m.json from 30+ settled calls
```

## Files

- `btc5_call_bot.py`: the bot and its dashboard (this is the file updates replace)
- `version.txt`: the version running copies should be on
- `poly5m_app.py`, `Build app.py`, `poly5m.ico`: the Windows desktop app and its build script
- `Start in terminal.bat`: run without building the app

## Before trusting LIVE_TRADE

Polymarket's order docs say the price is always the YES price, so buying NO at $0.40 sends $0.60. No real order has
been placed with this version yet: start small and compare your first UP and DOWN trades with your Polymarket account.
