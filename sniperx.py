#!/usr/bin/env python3
"""
Solana early-coin sniper
  - Filters data : Padre (read from your already-open, logged-in Padre tab via Chrome DevTools Protocol)
  - Trades data  : PumpPortal data WebSocket (every trade since the coin's creation -> top traders)
  - Execution    : PumpPortal local transaction (signed on your machine)

Flow:
  1. A new coin appears on PumpPortal -> we subscribe to its trades from second 0.
  2. Padre supplies pro holders / volume / market cap / fees for the same coin.
  3. When the coin passes ALL filters and age < MAX_AGE_SEC, buy ONCE if the current price is at or
     below the average entry price of the top-N traders (+ tolerance).

Run:
  python sniper.py --probe          # 40s listen only: prints first responses + overlap check (no buying)
  python sniper.py --mint ADDR      # watch ONE coin for 60s and print every decision (no buying)
  python sniper.py                  # full run (DRY_RUN=True by default: prints, does not buy)

Install:  pip install websockets msgpack requests solders base58
Secrets:  config.json (rpc_url + wallet key). NEVER paste secrets in this file.
"""
import argparse, asyncio, base64, collections, csv, json, os, re, sys, time
import msgpack, requests, websockets

# =====================================================================
# THRESHOLDS  (everything you may want to change is here)
# =====================================================================
# --- Filters (from your screenshots) ---
MIN_PRO_HOLDERS    =15  # Padre: totalProHolders
MIN_VOLUME_USD     = 1000 # Padre: volumeInUsd
MIN_MARKET_CAP     = 0   # Padre: fdvInUsd
MIN_TOTAL_FEES_SOL = 0.0     # Padre: totalSolFees
MIN_TOP10_PCT      = 0       # Padre: top10HoldingPcnt (% of supply held by the 10 biggest holders). 0 = filter off. Tested: coins below 21% won only ~24% of the time
MAX_DROP_FROM_ATH  = 0        # % below the highest market cap seen since the coin appeared (same value as the CSV column drop_from_ath_pct). 0 = filter off. Tested: winners were all <= 7.9, the worst losers were >= 9.7
MAX_MARKET_CAP     = 0    # $ Padre: fdvInUsd at the buy decision. 0 = filter off. Tested: winners were all <= 9,252
MAX_TOP10_PCT      = 100       # % Padre: top10HoldingPcnt (reject if the 10 biggest holders hold MORE than this). 0 = filter off. Tested: winners were all <= 33.4
MIN_SELLS          = 0        # Padre: totalSells (number of sells so far). 0 = filter off. Coins with 0-2 sells were mostly fake volume
MIN_SELL_BUY_PCT   = 0      # Padre: totalSells / totalBuys x 100 (number of sell transactions as a % of buy transactions, like "Buys 215 / Sells 204" on the chart). Accept the coin only if it is >= this. 0 = filter off
MAX_FRESH_BUYS_SOL = 100   # Padre: "Fresh wallets buys (SOL)" -> Max 20 (reject the coin if fresh wallets bought MORE than this)
FRESH_MISSING_AS_ZERO = False  # Padre omits the fresh-wallet field when a coin has none (seen on ~half the coins): treat as 0 SOL
# Padre field names are not documented: the script tries these exact names first, then searches the coin's keys by pattern.
FRESH_BUYS_KEYS    = ("freshWalletBuys_sol", "freshWalletsBuysSol", "freshWalletBuysSol", "freshBuysSol", "freshWalletsBuys", "freshBuys")
MIN_KOLS           =0   # buy only if at least this many wallets from KOL_FILE hold (rpc) or bought (pumpportal) the coin (0 = filter off)
KOL_METHOD         = "rpc"    # how to find out that a KOL holds the coin:
#   "rpc"        = for each coin that passed the other filters, ask the Solana RPC (config.json rpc_url) for its 20 largest token accounts and
#                  check their owners against KOL_FILE. No PumpPortal key needed. LIMIT: a KOL holding a small amount (outside the top 20) is missed;
#                  a slow public RPC may be too slow, a private RPC is better.
#   "pumpportal" = NO RPC: subscribe to the KOL wallets' trades on PumpPortal and count a KOL when one of them BUYS the coin. Needs the PumpPortal
#                  API key funded with >= 0.02 SOL (config.json pumpportal_api_key). LIMIT: a KOL who bought before the script connected is not seen.
KOL_RECHECK_SEC    = 4        # "rpc" only: re-check a coin that has no KOL yet every this many seconds (a KOL may buy later) while it is within MAX_AGE_SEC
KOL_FILE           = "kols.txt"  # your list of KOL wallets: a JSON {wallet: name}, or a plain text file with one wallet per line (a name after the wallet is optional)
KOL_FROM_CHROME    = False    # True = overwrite KOL_FILE with Padre's own KOL list captured from the Padre tab (False = use ONLY your file)
KOL_URL_PART       = "tracked-kols/wallet-types/SOL/get-all"   # Padre request that returns the KOL wallet list (used only if KOL_FROM_CHROME)
# --- X (Twitter) link filters: Padre keeps the coin's X link; the script finds it, classifies it, and reads the followers of its account ---
X_LINK_TYPES      = {"post"}   # accept ONLY coins whose X link is one of these types (set() = filter off):
#   "post"      = a /status/ link: a tweet, repost, reply, or "changed profile picture" tweet (X gives all of them a tweet link)
#   "community" = a link to an X community | "profile" = a link to an account page (not to a tweet)
MIN_X_FOLLOWERS   = 1000       # reject a coin whose X account has fewer followers (0 = off). Padre field: twitterUrlContext_creatorFollowersCount
X_FOLLOWERS_KEYS  = ("twitterUrlContext_creatorFollowersCount", "twitterUrlContext_followersCount")
X_WATCH_FILE      = "x_accounts.txt"   # accounts to follow: one X handle per line (@ is optional, # starts a comment, a pasted profile link also works)
X_CONTEXT_TYPES   = set()     # optional: accept only these values of Padre's field twitterUrlContext_type (lower case). set() = off. Run --probe to see which values exist (e.g. tweet / reply / profile ...)
X_WATCH_BYPASS    = False      # True = a followed account's coin skips ALL the other filters (risky). False = it must ALSO pass every filter
X_WATCH_ONLY      = False       # True = buy ONLY coins whose X link comes from a followed account AND that pass all the other filters. False = watchlist only gives the [WATCHED] alert
PROTOCOLS = {"pumpfun", "pump", "bonk", "bags", "jupiter", "believe", "printr", "pvewin"}

# --- Entry logic ---
ENTRY_MODE        = "dip"     # "dip" = buy on the first drop | "top_holders" = buy at Padre's "Avg. Top 10 Holders Entry" line | "top_traders" = own top-10 average entry
# --- top_holders mode (Padre chart line "Avg. Top 10 Holders Entry") ---
LINE_COL          = 6         # column of Padre's `allEntries` row that holds the line (market cap in SOL). VERIFY with: python sniper.py --probe
LINE_TOLERANCE    = 0.02      # buy when market cap <= line * (1 + 2%) ... but only after it was ABOVE the line (price comes DOWN to the line)
LINE_MAX_BELOW    = 25.0      # ... and not when it is already more than this % BELOW the line (crashing through it)
SOL_PRICE_FALLBACK = 60.0     # USD price of SOL, used only if Padre's own SOL price is not seen
DIP_PCT           = 0.0       # dip mode: buy when price is this % below the highest price seen since the coin passed the filters
MAX_DIP_PCT       = 25      # dip mode: if it already fell more than this %, it is crashing -> skip the coin
MAX_AGE_SEC       = 30    # never enter after this age
EXCLUDE_MCAP_USD  = 10000     # exclude a coin whose market cap reached this ($) or more...
EARLY_WINDOW_SEC  = 2         # ...within this many seconds of its first appearance on Padre (2 seconds or less)
AGE_MARGIN_SEC    = 3       # safety: assume every coin is this many seconds older than measured
TOP_N_TRADERS     = 10        # average entry of the best N traders
MIN_TRADERS_FOUND = 3         # need at least this many traders with a known entry
ENTRY_TOLERANCE   = 0.05      # buy if price <= avg_entry * (1 + 5%)
EXCLUDE_DEV       = True      # ignore the creator wallet when ranking traders
# Top traders are ranked by profit in SOL (realized + unrealized at the current price).

# --- Execution ---
DRY_RUN           = True      # True = only print, False = real buys
BUY_AMOUNT_SOL    = 0.05
SLIPPAGE_PCT      = 25
PRIORITY_FEE_SOL  = 0.0005
MAX_POSITIONS     = 3         # stop the program after this many buys

# --- Result tracking (after each buy decision) ---
WIN_PCT           = 40.0     # coin is a WINNER once its price is >= entry price +30%
LOSS_PCT          = 30.0     # coin is a LOSER once its price is <= entry price -30%
TRACK_PRINT_EVERY_SEC = 30   # status line for each open position
USE_FALLBACK_PRICE = True    # if Padre stops sending data for an open coin, poll DexScreener (public API, no key) for its price
STALE_SEC         = 20       # "Padre sent nothing about this coin for this long" -> start the fallback
FALLBACK_POLL_SEC = 5        # fallback polling interval per coin
REPORT_PREFIX     = "results"  # report file: results_YYYY-MM-DD_HH-MM-SS.txt, saved next to the script
LOG_TRADES        = True       # also write trades_YYYY-MM-DD_HH-MM-SS.csv: one row per buy decision (filter values at that moment + the result) for analysis
TRADE_LOG_PREFIX  = "trades"

# --- Data sources ---
CDP_PORT          = 9222                       # Chrome remote-debugging port
PADRE_URL_PART    = "padre.gg"                 # which tab to read
PADRE_SOCKET_PART = "multiplex"                # matches BOTH Padre sockets: _heavy_multiplex (coin feed) and _multiplex (entry rows, SOL price)
PADRE_CLASSIFY_TRIES = 8                       # channel ids change every session: the feed is detected by content
PUMPPORTAL_DATA_WS = "wss://pumpportal.fun/api/data"

# --- Timing ---
STRATEGY_TICK_SEC = 0.5
PRINT_EVERY_SEC   = 15
PROBE_SECONDS     = 40
TEST_SECONDS      = 60

CONFIG_FILE = "config.json"
CONFIG_TEMPLATE = {
    "rpc_url": "https://api.mainnet-beta.solana.com",
    "wallet_private_key_base58": "PASTE_ONLY_WHEN_DRY_RUN_IS_FALSE",
    "pumpportal_api_key": "PASTE_PUMPPORTAL_API_KEY (needs >= 0.02 SOL in its wallet for per-coin trade data)",
}

API_KEY_HELP = (
    "PumpPortal refuses per-coin trade data without an API key funded with at least 0.02 SOL.\n"
    "  1) Create an API key on PumpPortal's Trading API page (it creates a PumpPortal wallet).\n"
    "  2) Send at least 0.02 SOL to that wallet.\n"
    "  3) Put the key in config.json as \"pumpportal_api_key\" and run again."
)

CHROME_HELP = (
    'Start Chrome like this (Windows), log in to Padre, open the Trenches page, leave it open:\n'
    '  "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe" '
    f'--remote-debugging-port={CDP_PORT} --user-data-dir="C:\\chrome-padre"'
)

# =====================================================================
# HELPERS
# =====================================================================
_printed = set()

def num(x, default=None):
    try:
        return float(x)
    except (TypeError, ValueError):
        return default

def mask(x):
    if isinstance(x, str):
        return f"<str len={len(x)}>" if (x.startswith("eyJ") or len(x) > 80) else x
    if isinstance(x, dict):
        items = list(x.items())
        out = {str(k): mask(v) for k, v in items[:30]}
        if len(items) > 30:
            out["<...>"] = f"{len(items)} keys"
        return out
    if isinstance(x, (list, tuple)):
        res = [mask(v) for v in x[:2]]
        if len(x) > 2:
            res.append(f"<... {len(x)} items>")
        return res
    return x

def show_first(label, payload):
    """Print the first response of each kind so field names can be verified."""
    if label in _printed:
        return
    _printed.add(label)
    txt = json.dumps(mask(payload), ensure_ascii=False, default=str)
    print(f"\n----- FIRST RESPONSE: {label} -----\n{txt[:1800]}\n----- END -----\n")


# =====================================================================
# DATA-ACCESS LAYER  (the ONLY part to change if a site changes)
# =====================================================================
class State:
    def __init__(self):
        self.padre = {}                       # mint -> Padre fields (merged snapshots + updates)
        self.tokens = {}                      # mint -> trade tracking from PumpPortal
        self.pp_ws = None
        self.counts = collections.Counter()
        self.channels_seen = collections.Counter()
        self.chan_kind = {}                   # (socket id, channel) -> "feed" | "ignore"
        self.chan_tries = collections.Counter()
        self.test_mint = None
        self.probe = False
        self.positions = {}                   # mint -> tracked position (entry price, high, low, status)
        self.start_time = time.time()
        self.report_path = None
        self.clock_offset = None              # (real time) - (this PC's clock), measured from Padre's own timestamps
        self.rows = {}                        # mint -> last raw entry row (diagnostics)
        self.lines = {}                       # mint -> {"sol": line (market cap in SOL), "n": row[10], "ts": time}
        self.sol_price = None                 # USD per SOL, read from Padre's own stats
        self.kols = None                      # {wallet address: KOL name} (Padre's KOL list), None until loaded
        self.trade_log_path = None
        self.kol_checked = {}                 # mint -> time of the last RPC holders check (KOL_METHOD "rpc")
        self.kol_hits = {}                    # mint -> {KOL wallet: name} for KOL wallets seen BUYING the coin (PumpPortal)


# ---------- Padre via Chrome DevTools Protocol ----------
def peek_channel(b64):
    """Read the channel id from the first bytes of a MessagePack frame [5, channel, payload]."""
    try:
        head = b64[:24]
        b = base64.b64decode(head + "=" * (-len(head) % 4))
    except Exception:
        return None
    if len(b) < 5 or b[0] != 0x93 or b[1] != 0x05:
        return None
    c = b[2]
    if c < 0x80:
        return c
    if c == 0xCC:
        return b[3]
    if c == 0xCD:
        return (b[3] << 8) | b[4]
    return None

def _merge(state, tok):
    addr = tok.get("tokenAddress") if isinstance(tok, dict) else None
    if addr:
        p = state.padre.setdefault(addr, {})
        first = p.get("_first_seen")
        p.update(tok)
        if first is not None:
            p["_first_seen"] = first                         # never let a later message move the appearance time
        now = time.time()
        if "priceInUsd" in tok:
            p["_t_price"] = now                              # when Padre last sent this coin's price / market cap
        if "fdvInUsd" in tok:
            p["_t_fdv"] = now
        fdv_now = num(p.get("fdvInUsd"))
        if fdv_now:
            p["_ath_fdv"] = max(p.get("_ath_fdv", 0), fdv_now)       # highest market cap seen since we first saw the coin
        track_early_peak(state, p)
        if addr in state.positions:
            eval_position(state, addr)                       # classify on EVERY update, not only on the timer

def apply_padre(state, payload):
    t = payload.get("type")
    if t == "snapshot":
        gazes = (payload.get("snapshot") or {}).get("gazes") or {}
        for addr, tok in gazes.items():
            if isinstance(tok, dict):
                tok.setdefault("tokenAddress", addr)
                _merge(state, tok)
        state.counts["padre_snapshots"] += 1
    elif t == "update":
        u = payload.get("update") or {}
        for tok in u.get("adds") or []:
            if isinstance(tok, dict):
                tok.setdefault("_first_seen", time.time())   # age fallback when createdAt is missing
                c = num(tok.get("createdAt"))
                if c:                                         # a brand-new coin was created ~now on the REAL clock
                    sample = c - time.time()
                    if state.clock_offset is None or sample > state.clock_offset:
                        state.clock_offset = sample
                        if abs(sample) > 3 and not state.counts["clock_warned"]:
                            state.counts["clock_warned"] += 1
                            print(f"[CLOCK] this PC's clock differs from real time by about {sample:.0f}s "
                                  f"({sample/3600:.1f} hours). Ages are corrected automatically, but please sync "
                                  f"Windows time (Settings > Time & language > Date & time > Sync now).")
            _merge(state, tok)
            state.counts["padre_adds"] += 1
        for tok in u.get("updates") or []:
            _merge(state, tok)
            state.counts["padre_updates"] += 1

def _find_sol_price(x, depth=0):
    """Find Padre's own SOL/USD price: nativePriceInUsdUi inside the SOLANA chain entry (other chains have their own native price)."""
    if depth > 8:
        return None
    if isinstance(x, dict):
        sol = x.get("SOLANA")
        if isinstance(sol, dict):
            stats = sol.get("stats") if isinstance(sol.get("stats"), dict) else sol
            v = stats.get("nativePriceInUsdUi")
            if isinstance(v, (int, float)) and not isinstance(v, bool) and 1 < v < 2000:
                return float(v)
        for c in x.values():
            if isinstance(c, (dict, list)):
                r = _find_sol_price(c, depth + 1)
                if r:
                    return r
    elif isinstance(x, list):
        for c in x[:20]:
            if isinstance(c, (dict, list)):
                r = _find_sol_price(c, depth + 1)
                if r:
                    return r
    return None

def get_sol_price(state):
    if state.sol_price:
        return state.sol_price
    if not state.counts["sol_fallback_warned"]:
        state.counts["sol_fallback_warned"] += 1
        print(f"[WARN] Padre's SOL price was not seen: using SOL_PRICE_FALLBACK = ${SOL_PRICE_FALLBACK}")
    return SOL_PRICE_FALLBACK

def apply_entries(state, payload):
    """Padre `allEntries` rows: [time, mint, ..., col LINE_COL = Avg Top 10 Holders Entry (market cap in SOL), ...]."""
    t = payload.get("type")
    rows = []
    if t == "snapshot":
        rows = (payload.get("snapshot") or {}).get("allEntries") or []
    elif t == "update":
        u = payload.get("update") or {}
        rows = list(u.get("updated") or []) + list(u.get("entries") or [])
    for r in rows:
        if isinstance(r, (list, tuple)) and len(r) > LINE_COL and isinstance(r[1], str):
            state.rows[r[1]] = list(r)
            v = num(r[LINE_COL])
            if v and v > 0:
                state.lines[r[1]] = {"sol": v, "n": r[10] if len(r) > 10 else None, "ts": time.time()}
    state.counts["padre_entries"] += len(rows)

def classify_payload(payload):
    """'feed' = coin list/updates, 'entries' = per-coin entry rows, 'ignore' = images etc., None = cannot tell yet."""
    if not isinstance(payload, dict):
        return None
    if "imageBase64" in payload:
        return "ignore"
    snap = payload.get("snapshot")
    if isinstance(snap, dict) and isinstance(snap.get("gazes"), dict):
        return "feed"
    if isinstance(snap, dict) and isinstance(snap.get("allEntries"), list):
        return "entries"
    upd = payload.get("update")
    if isinstance(upd, dict):
        for k in ("updated", "entries"):
            items = upd.get(k)
            if isinstance(items, list) and items and isinstance(items[0], (list, tuple)) and len(items[0]) > 2 and isinstance(items[0][1], str):
                return "entries"
        for k in ("updates", "adds"):
            items = upd.get(k)
            if isinstance(items, list) and items and isinstance(items[0], dict) and "tokenAddress" in items[0]:
                return "feed"
    return None

def on_padre_frame(state, sock_id, b64):
    ch = peek_channel(b64)
    state.channels_seen[ch] += 1
    if ch is None:
        return
    key = (sock_id, ch)
    kind = state.chan_kind.get(key)
    if kind == "ignore":
        return
    try:
        obj = msgpack.unpackb(base64.b64decode(b64), raw=False, strict_map_key=False)
    except Exception as e:
        print(f"[ERROR] Padre frame could not be decoded: {e}")
        return
    payload = obj[2] if isinstance(obj, list) and len(obj) > 2 else None
    if kind is None:                                   # channel not classified yet
        if state.sol_price is None:
            state.sol_price = _find_sol_price(payload)
        kind = classify_payload(payload)
        if kind is None:
            state.chan_tries[key] += 1
            if state.chan_tries[key] >= PADRE_CLASSIFY_TRIES:
                state.chan_kind[key] = "ignore"
            return
        state.chan_kind[key] = kind
        if kind == "feed":
            print(f"[Padre] coin feed detected on channel {ch}")
        elif kind == "entries":
            print(f"[Padre] entry rows (top-10 holders line) detected on channel {ch}")
    if kind == "entries" and isinstance(payload, dict):
        apply_entries(state, payload)
        return
    if kind != "feed" or not isinstance(payload, dict):
        return
    show_first(f"padre feed type={payload.get('type')}", payload)
    apply_padre(state, payload)

async def padre_cdp_listener(state):
    try:
        targets = requests.get(f"http://127.0.0.1:{CDP_PORT}/json", timeout=3).json()
    except Exception as e:
        raise RuntimeError(f"cannot reach Chrome on port {CDP_PORT}: {e}\n{CHROME_HELP}")
    page = next((t for t in targets if t.get("type") == "page" and PADRE_URL_PART in t.get("url", "")), None)
    if not page:
        urls = [t.get("url", "")[:80] for t in targets if t.get("type") == "page"]
        raise RuntimeError(f"no Padre tab found. Open tabs: {urls}\n{CHROME_HELP}")
    print(f"[Padre] attached to tab: {page['url'][:70]}")
    sock_urls = {}
    async with websockets.connect(page["webSocketDebuggerUrl"], max_size=None, ping_interval=None) as ws:
        await ws.send(json.dumps({"id": 1, "method": "Network.enable"}))
        await ws.send(json.dumps({"id": 2, "method": "Page.reload"}))   # so Padre opens fresh sockets we can see
        kol_req, kol_body_ids = set(), {}
        async for raw in ws:
            ev = json.loads(raw)
            m, p = ev.get("method"), ev.get("params", {})
            if ev.get("id") in kol_body_ids:                                   # reply with the body of the KOL list request
                kol_body_ids.pop(ev["id"])
                res = ev.get("result") or {}
                if "error" in ev or "body" not in res:
                    print(f"[KOL] could not read the KOL list from Chrome ({(ev.get('error') or {}).get('message', 'no body')}): using {KOL_FILE} if present")
                else:
                    body = res["body"]
                    if res.get("base64Encoded"):
                        body = base64.b64decode(body).decode("utf-8", "ignore")
                    set_kols(state, body, save=True)
                continue
            if m == "Network.responseReceived" and KOL_FROM_CHROME and KOL_URL_PART in p.get("response", {}).get("url", ""):
                kol_req.add(p["requestId"])
            elif m == "Network.loadingFinished" and p.get("requestId") in kol_req:
                kol_req.discard(p["requestId"])
                state.counts["kol_cdp_id"] += 1
                bid = 1000 + state.counts["kol_cdp_id"]
                kol_body_ids[bid] = p["requestId"]
                await ws.send(json.dumps({"id": bid, "method": "Network.getResponseBody", "params": {"requestId": p["requestId"]}}))
            elif m == "Network.webSocketCreated":
                sock_urls[p["requestId"]] = p.get("url", "")
            elif m == "Network.webSocketFrameReceived":
                r = p.get("response", {})
                if r.get("opcode") == 2 and PADRE_SOCKET_PART in sock_urls.get(p["requestId"], ""):
                    on_padre_frame(state, p["requestId"], r["payloadData"])
            elif "error" in ev:
                print(f"[ERROR] DevTools: {ev['error']}")
    raise RuntimeError("Chrome DevTools connection closed (was the Padre tab closed?)")


# ---------- PumpPortal trades ----------
def init_token(state, mint, created, dev, symbol=None):
    t = {"created": created, "dev": dev, "symbol": symbol or mint[:6], "traders": {},
         "price": None, "trades": 0, "watched": False, "last_print": 0}
    state.tokens[mint] = t
    return t

def add_trade(t, trader, side, tokens, sol):
    tokens, sol = num(tokens, 0), num(sol, 0)
    if not trader or tokens <= 0:
        return
    row = t["traders"].setdefault(trader, [0.0, 0.0, 0.0, 0.0])   # buy_sol, buy_tok, sell_sol, sell_tok
    if side == "buy":
        row[0] += sol; row[1] += tokens
    else:
        row[2] += sol; row[3] += tokens
    t["trades"] += 1

def set_price(t, msg):
    vs, vt = num(msg.get("vSolInBondingCurve")), num(msg.get("vTokensInBondingCurve"))
    if vs and vt:
        t["price"] = vs / vt                     # SOL per token

async def on_pp_message(state, ws, msg):
    mint, tx = msg.get("mint"), msg.get("txType")
    if not mint:
        text = str(msg.get("message") or "")
        if "api key" in text.lower() and "only available" in text.lower():
            if not state.probe:
                raise RuntimeError(f"PumpPortal says: {text}\n{API_KEY_HELP}")
            if not state.counts["api_key_warned"]:          # probe: warn once, keep testing the Padre side
                state.counts["api_key_warned"] += 1
                print(f"[PumpPortal] {text}\n{API_KEY_HELP}\n(probe continues so the Padre side can be checked)")
            return
        if msg.get("errors") or text:
            print("[PumpPortal]", msg)
        return
    trader = msg.get("traderPublicKey")
    if state.kols and trader in state.kols and tx in ("buy", "create"):
        hits = state.kol_hits.setdefault(mint, {})
        if trader not in hits:
            hits[trader] = state.kols[trader] or trader[:6]
            state.counts["kol_buys"] += 1
    if tx == "create" and not state.test_mint and ENTRY_MODE == "top_traders":
        t = init_token(state, mint, time.time(), msg.get("traderPublicKey"), msg.get("symbol"))
        add_trade(t, msg.get("traderPublicKey"), "buy", msg.get("initialBuy"), msg.get("solAmount"))
        set_price(t, msg)
        state.counts["new_tokens"] += 1
        await ws.send(json.dumps({"method": "subscribeTokenTrade", "keys": [mint]}))
    elif tx in ("buy", "sell"):
        t = state.tokens.get(mint)
        if t:
            add_trade(t, msg.get("traderPublicKey"), tx, msg.get("tokenAmount"), msg.get("solAmount"))
            set_price(t, msg)
            state.counts["trades"] += 1

async def pumpportal_listener(state, cfg):
    key = str(cfg.get("pumpportal_api_key") or "")
    url = PUMPPORTAL_DATA_WS + (f"?api-key={key}" if key and not key.startswith("PASTE") else "")
    while True:
        try:
            async with websockets.connect(url, max_size=None, ping_interval=20) as ws:
                state.pp_ws = ws
                if ENTRY_MODE == "top_traders":
                    await ws.send(json.dumps({"method": "subscribeNewToken"}))
                if MIN_KOLS > 0 and KOL_METHOD == "pumpportal" and state.kols:
                    wallets = list(state.kols)
                    for i in range(0, len(wallets), 100):
                        await ws.send(json.dumps({"method": "subscribeAccountTrade", "keys": wallets[i:i + 100]}))
                    print(f"[KOL] subscribed to the trades of {len(wallets)} KOL wallets")
                if state.test_mint:
                    p = state.padre.get(state.test_mint, {})
                    init_token(state, state.test_mint, num(p.get("createdAt")) or time.time(), None)
                    await ws.send(json.dumps({"method": "subscribeTokenTrade", "keys": [state.test_mint]}))
                async for raw in ws:
                    try:
                        msg = json.loads(raw)
                    except ValueError:
                        print(f"[ERROR] PumpPortal sent non-JSON: {str(raw)[:200]}")
                        continue
                    show_first(f"pumpportal {msg.get('txType') or 'info'}", msg)
                    await on_pp_message(state, ws, msg)
        except (websockets.exceptions.ConnectionClosed, OSError) as e:
            print(f"[ERROR] PumpPortal disconnected: {e} | reconnecting in 2s")
            await asyncio.sleep(2)


# =====================================================================
# LOGIC LAYER  (filters + entry decision) - independent of the sites
# =====================================================================
def _flat(p):
    """One-level flatten: {'volume': {'5m': 3}} -> {'volume_5m': 3}."""
    out = {}
    for k, v in p.items():
        if isinstance(v, dict):
            for k2, v2 in v.items():
                out[f"{k}_{k2}"] = v2
        else:
            out[k] = v
    return out

def pick_field(p, exact_keys, must_have, any_of=()):
    """Return (key, value) of the first exact key present, else the first key containing all `must_have`
    words and at least one of `any_of`. (None, None) if nothing matches."""
    f = _flat(p)
    for k in exact_keys:
        if f.get(k) is not None:
            return k, f[k]
    for k, v in f.items():
        kl = str(k).lower()
        if v is not None and all(w in kl for w in must_have) and (not any_of or any(w in kl for w in any_of)):
            return k, v
    return None, None

def kol_count(p):
    """Number of KOL wallets seen buying the coin (filled by kol_loop), or None if not synced yet."""
    v = p.get("_kols")
    return float(v) if v is not None else None

_missing_warned = {"n": 0, "done": False}

def warn_if_fields_missing(p, missing):
    if not missing or p.get("totalProHolders") is None or _missing_warned["done"]:
        return
    _missing_warned["n"] += 1
    if _missing_warned["n"] >= 20:
        _missing_warned["done"] = True
        cand = sorted(k for k in _flat(p) if "fresh" in str(k).lower())
        print(f"[WARN] field(s) never found in Padre data: {missing}. Every coin will be rejected until fixed.\n"
              f"       Keys that look related on this coin: {cand}\n"
              f"       Put the right name in FRESH_BUYS_KEYS (run --probe to inspect).")

def ath_drop_pct(p):
    """% below the highest market cap seen since the coin first appeared (same formula as the CSV column drop_from_ath_pct)."""
    ath, mc = num(p.get("_ath_fdv")), num(p.get("fdvInUsd"))
    return (ath - mc) / ath * 100 if ath and mc else None

WATCH_HANDLES = set()                                        # followed X accounts (lower case, no @), loaded from X_WATCH_FILE
X_URL_RE = re.compile(r"(?:https?://)?(?:www\.|mobile\.)?(?:x|twitter)\.com/([^\s\"'?#<>]+)", re.I)
_x_seen = {"checked": 0, "found": 0, "warned": False}

def _strings(o, path="", depth=0):
    """Every text value inside a Padre coin (a few levels deep), with its key path."""
    if depth > 4:
        return
    if isinstance(o, str):
        yield path, o
    elif isinstance(o, dict):
        for k, v in o.items():
            if not str(k).startswith("_"):
                yield from _strings(v, f"{path}.{k}" if path else str(k), depth + 1)
    elif isinstance(o, (list, tuple)):
        for i, v in enumerate(o[:10]):
            yield from _strings(v, f"{path}[{i}]", depth + 1)

def x_info(p):
    """{'url', 'type', 'handle'} of the coin's X link, or None if Padre has sent none (yet).
    type: post (a /status/ link = tweet, repost, reply, profile-picture-change tweet) | community | profile | other."""
    if p.get("_x"):
        return p["_x"]
    best = None
    for path, text in _strings(p):
        m = X_URL_RE.search(text)
        if m:
            pl = path.lower()
            rank = 0 if "twitter" in pl else (1 if "social" in pl else 2)     # prefer the field Padre calls twitter
            if best is None or rank < best[0]:
                best = (rank, m)
    if not best:
        return None
    seg = [x for x in best[1].group(1).split("/") if x]
    low = [x.lower() for x in seg]
    typ, handle = "other", None
    if low[0] in ("communities", "community") or (low[0] == "i" and len(low) > 1 and low[1] in ("communities", "community")):
        typ = "community"
    elif low[0] == "i" and len(low) > 1 and low[1] in ("web", "status"):
        typ = "post"
    elif len(low) >= 3 and low[1] in ("status", "statuses"):
        typ, handle = "post", low[0]
    elif low[0] in ("hashtag", "search", "intent", "share", "home", "explore", "i"):
        typ = "other"
    elif len(low) == 1:
        typ, handle = "profile", low[0]
    if handle:
        handle = re.sub(r"[^a-z0-9_]", "", handle.lstrip("@")) or None
    f = _flat(p)
    cu = f.get("twitterUrlContext_creatorUsername")
    if not handle and isinstance(cu, str) and cu:                       # Padre tells us the account itself: more reliable than the URL
        handle = re.sub(r"[^a-z0-9_]", "", cu.lower().lstrip("@")) or None
    ct = f.get("twitterUrlContext_type")
    p["_x"] = {"url": best[1].group(0), "type": typ, "handle": handle, "ctx": str(ct).lower() if ct is not None else ""}
    return p["_x"]

def x_followers(p):
    _, v = pick_field(p, X_FOLLOWERS_KEYS, ("twitter", "followers"))
    return num(v)

def load_watch_file():
    WATCH_HANDLES.clear()
    if not os.path.exists(X_WATCH_FILE):
        if X_WATCH_ONLY:
            print(f"[X] X_WATCH_ONLY is on but {X_WATCH_FILE} does not exist: no coin will be bought")
        return
    try:
        with open(X_WATCH_FILE, encoding="utf-8-sig") as f:
            for line in f:
                line = line.split("#")[0].strip()
                if not line:
                    continue
                m = X_URL_RE.search(line)
                h = (m.group(1).split("/")[0] if m else line.split()[0]).lstrip("@").lower()
                h = re.sub(r"[^a-z0-9_]", "", h)
                if h:
                    WATCH_HANDLES.add(h)
    except OSError as e:
        print(f"[X] cannot read {X_WATCH_FILE}: {e}")
        return
    print(f"[X] following {len(WATCH_HANDLES)} account(s) from {X_WATCH_FILE}: {', '.join('@' + h for h in sorted(WATCH_HANDLES)[:10])}"
          + (" ..." if len(WATCH_HANDLES) > 10 else ""))

def check_filters(p, skip_kol=False):
    """p = Padre fields of one coin. Returns (passed, reasons_failed)."""
    why = []
    proto = str(p.get("type") or p.get("launchpad") or "").lower()
    if proto and PROTOCOLS and not any(x in proto for x in PROTOCOLS):
        why.append(f"protocol {proto} not selected")
    if X_LINK_TYPES or MIN_X_FOLLOWERS > 0 or X_WATCH_ONLY or WATCH_HANDLES:
        x = x_info(p)
        if not p.get("_x_counted") and p.get("totalProHolders") is not None:       # once per coin: is Padre sending X links at all?
            p["_x_counted"] = True
            _x_seen["checked"] += 1
            _x_seen["found"] += 1 if x else 0
            if _x_seen["checked"] >= 40 and not _x_seen["found"] and not _x_seen["warned"]:
                _x_seen["warned"] = True
                print("[WARN] no X link found on any of the last 40 coins: the X filters cannot work. Run  python sniper.py --probe  and look at the 'X (Twitter) links' section.")
        watched = bool(x and x["handle"] and x["handle"] in WATCH_HANDLES)
        if watched and not p.get("_watched"):
            p["_watched"] = True
            print(f"[WATCHED] {p.get('symbol') or '?'}:{p.get('tokenAddress', '')} comes from followed account @{x['handle']} ({x['type']}) {x['url']}")
        if watched and X_WATCH_BYPASS:
            return (not why), why                                  # followed account: skip every quality filter below
        if X_WATCH_ONLY and not watched:
            why.append("not from a followed X account")
            return False, why
        if X_LINK_TYPES or MIN_X_FOLLOWERS > 0:
            if x is None:
                why.append("no X link (yet)")
            else:
                if X_LINK_TYPES and x["type"] not in X_LINK_TYPES:
                    why.append(f"X link is a {x['type']} (allowed: {', '.join(sorted(X_LINK_TYPES))})")
                if X_CONTEXT_TYPES and x.get("ctx") not in X_CONTEXT_TYPES:
                    why.append(f"X context type '{x.get('ctx') or '?'}' not in {sorted(X_CONTEXT_TYPES)}")
                if MIN_X_FOLLOWERS > 0 and x["type"] in ("post", "profile"):
                    fol = x_followers(p)
                    if fol is None:
                        why.append("X followers not received yet")
                    elif fol < MIN_X_FOLLOWERS:
                        why.append(f"X followers {fol:,.0f} < {MIN_X_FOLLOWERS:,}")
    checks = [
        ("totalProHolders", MIN_PRO_HOLDERS, "pro holders"),
        ("volumeInUsd", MIN_VOLUME_USD, "volume"),
        ("fdvInUsd", MIN_MARKET_CAP, "market cap"),
        ("totalSolFees", MIN_TOTAL_FEES_SOL, "total fees"),
    ]
    if MIN_TOP10_PCT > 0:
        checks.append(("top10HoldingPcnt", MIN_TOP10_PCT, "top-10 holding %"))
    if MIN_SELLS > 0:
        checks.append(("totalSells", MIN_SELLS, "sells"))
    for key, minimum, label in checks:
        v = num(p.get(key))
        if v is None:
            why.append(f"{label} not received yet")
        elif v < minimum:
            why.append(f"{label} {v:.4g} < {minimum}")
    if MIN_SELL_BUY_PCT > 0:
        b, sl = num(p.get("totalBuys")), num(p.get("totalSells"))
        if b is None or sl is None:
            why.append("buys/sells not received yet")
        elif b <= 0:
            why.append("no buys yet (sells/buys unknown)")
        elif sl / b * 100 < MIN_SELL_BUY_PCT:
            why.append(f"sells/buys {sl / b * 100:.0f}% < {MIN_SELL_BUY_PCT}% ({sl:g} sells / {b:g} buys)")
    if MAX_MARKET_CAP > 0:                                   # a missing market cap is already reported by the MIN_MARKET_CAP check
        v = num(p.get("fdvInUsd"))
        if v is not None and v > MAX_MARKET_CAP:
            why.append(f"market cap {v:,.0f} > {MAX_MARKET_CAP:,}")
    if MAX_TOP10_PCT > 0:
        v = num(p.get("top10HoldingPcnt"))
        if v is None:
            why.append("top-10 holding % not received yet")
        elif v > MAX_TOP10_PCT:
            why.append(f"top-10 holding % {v:.4g} > {MAX_TOP10_PCT}")
    if MAX_DROP_FROM_ATH > 0:
        v = ath_drop_pct(p)
        if v is None:
            why.append("drop from ATH not known yet")
        elif v > MAX_DROP_FROM_ATH:
            why.append(f"drop from ATH {v:.1f}% > {MAX_DROP_FROM_ATH}%")
    missing = []
    _, fresh = pick_field(p, FRESH_BUYS_KEYS, ("fresh", "buy"))
    fresh = num(fresh)
    if fresh is None and FRESH_MISSING_AS_ZERO and num(p.get("fdvInUsd")) is not None:
        fresh = 0.0
    if fresh is None:
        why.append("fresh wallets buys not received yet"); missing.append("fresh wallets buys")
    elif fresh > MAX_FRESH_BUYS_SOL:
        why.append(f"fresh wallets buys {fresh:.4g} SOL > {MAX_FRESH_BUYS_SOL}")
    if MIN_KOLS > 0 and not skip_kol:
        kols = kol_count(p)
        if kols is None:
            why.append("kols not checked yet")
        elif kols < MIN_KOLS:
            why.append(f"kols {kols:g} < {MIN_KOLS}")
    warn_if_fields_missing(p, missing)
    return (not why), why

def top_entries(t, n=TOP_N_TRADERS):
    """Average entry price (SOL per token) of the n most profitable traders of this coin."""
    price = t["price"]
    if not price:
        return []
    rows = []
    for addr, (bs, bt, ss, st) in t["traders"].items():
        if bt <= 0 or (EXCLUDE_DEV and addr == t["dev"]):
            continue
        held = max(bt - st, 0)
        pnl = ss + held * price - bs
        rows.append((pnl, bs / bt))
    rows.sort(reverse=True)
    return [e for _, e in rows[:n]]

def decide_entry(price, entries):
    """Return (should_buy, avg_entry, note)."""
    if price is None:
        return False, None, "no price yet"
    if len(entries) < MIN_TRADERS_FOUND:
        return False, None, f"only {len(entries)} traders (need {MIN_TRADERS_FOUND})"
    avg = sum(entries) / len(entries)
    limit = avg * (1 + ENTRY_TOLERANCE)
    return price <= limit, avg, f"price {price:.4e} vs avg entry {avg:.4e} (limit {limit:.4e}) from {len(entries)} traders"


# =====================================================================
# EXECUTION  (PumpPortal local transaction, signed on your machine)
# =====================================================================
def rpc_call(cfg, method, params):
    r = requests.post(cfg["rpc_url"], json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params}, timeout=10)
    return r.json()

def confirm_tx(cfg, sig, timeout=30):
    """Poll the network until the transaction is confirmed or failed. Prints the verdict."""
    end = time.time() + timeout
    while time.time() < end:
        time.sleep(1)
        try:
            res = rpc_call(cfg, "getSignatureStatuses", [[sig], {"searchTransactionHistory": True}])
        except Exception as e:
            print(f"[WARN] could not check the transaction yet: {e}")
            continue
        st = ((res.get("result") or {}).get("value") or [None])[0]
        if not st:
            continue
        if st.get("err"):
            print(f"[FAILED] transaction failed on-chain: {st['err']} | https://solscan.io/tx/{sig}")
            return False
        if st.get("confirmationStatus") in ("confirmed", "finalized"):
            print(f"[CONFIRMED] buy confirmed | https://solscan.io/tx/{sig}")
            return True
    print(f"[UNKNOWN] no confirmation after {timeout}s: check it yourself | https://solscan.io/tx/{sig}")
    return False

def wallet_check(cfg):
    """Real-money mode only: validate the key, show the wallet ADDRESS (public) and balance. Never prints the key."""
    try:
        from solders.keypair import Keypair
    except ImportError:
        raise RuntimeError("run: pip install solders base58")
    key = str(cfg.get("wallet_private_key_base58") or "")
    if not key or key.startswith("PASTE"):
        raise RuntimeError("config.json: put the bot wallet's private key in wallet_private_key_base58 (or set DRY_RUN = True)")
    try:
        kp = Keypair.from_base58_string(key)
    except Exception as e:
        raise RuntimeError(f"wallet_private_key_base58 is not a valid base58 secret key ({e}). "
                           f"If your wallet shows a list of numbers like [12, 45, ...], tell me and I will convert it.")
    addr = str(kp.pubkey())
    try:
        bal = rpc_call(cfg, "getBalance", [addr])["result"]["value"] / 1e9
    except Exception as e:
        raise RuntimeError(f"could not read the wallet balance from the RPC ({e}). Check rpc_url in config.json")
    print(f"[WALLET] address: {addr} | balance: {bal:.4f} SOL")
    if bal < BUY_AMOUNT_SOL + 0.01:
        raise RuntimeError(f"balance {bal:.4f} SOL is too low for a {BUY_AMOUNT_SOL} SOL buy plus fees: send more SOL to {addr}")
    print(f"[REAL MODE] REAL MONEY: {BUY_AMOUNT_SOL} SOL per buy, at most {MAX_POSITIONS} buys")

def buy(cfg, mint):
    """Never raises: any failure is printed and the bot keeps running."""
    try:
        return _buy(cfg, mint)
    except Exception as e:
        print(f"[ERROR] buy failed with {type(e).__name__}: {e}")
        return False

def _buy(cfg, mint):
    if DRY_RUN:
        print(f"[DRY_RUN] would buy {BUY_AMOUNT_SOL} SOL of {mint}")
        return True
    try:
        from solders.keypair import Keypair
        from solders.transaction import VersionedTransaction
    except ImportError:
        print("[ERROR] run: pip install solders base58")
        return False
    kp = Keypair.from_base58_string(cfg["wallet_private_key_base58"])
    payload = {
        "publicKey": str(kp.pubkey()), "action": "buy", "mint": mint,
        "amount": BUY_AMOUNT_SOL, "denominatedInSol": "true",
        "slippage": SLIPPAGE_PCT, "priorityFee": PRIORITY_FEE_SOL, "pool": "auto",
    }
    r = None
    for attempt in range(1, 4):                      # this call only BUILDS the transaction (no money moves): safe to retry
        try:
            r = requests.post("https://pumpportal.fun/api/trade-local", data=payload, timeout=(3, 8))
            break
        except requests.RequestException as e:
            print(f"[WARN] PumpPortal trade-local attempt {attempt}/3 failed: {type(e).__name__}")
            time.sleep(0.3)
    if r is None:
        print("[ERROR] could not reach pumpportal.fun from this PC after 3 tries. Check your internet, VPN or firewall, "
              "and try opening https://pumpportal.fun in your browser.")
        return False
    if r.status_code != 200:
        print(f"[ERROR] trade-local: HTTP {r.status_code} | server says: {r.text[:300]}")
        return False
    tx = VersionedTransaction(VersionedTransaction.from_bytes(r.content).message, [kp])
    rpc = requests.post(cfg["rpc_url"], json={
        "jsonrpc": "2.0", "id": 1, "method": "sendTransaction",
        "params": [base64.b64encode(bytes(tx)).decode(), {"encoding": "base64", "skipPreflight": True, "maxRetries": 3}],
    }, timeout=10).json()
    if "error" in rpc:
        print(f"[ERROR] sendTransaction: {rpc['error']}")
        return False
    sig = rpc.get("result")
    print(f"[BUY] {mint} sent | signature: {sig} | waiting for confirmation...")
    return confirm_tx(cfg, sig)


# =====================================================================
# STRATEGY LOOP + RUNNERS
# =====================================================================
async def strategy_loop(state, cfg):
    bought = set()
    print(f"Strategy running | DRY_RUN={DRY_RUN} | max age {MAX_AGE_SEC}s")
    while True:
        await asyncio.sleep(STRATEGY_TICK_SEC)
        now, expired = time.time(), []
        for mint, t in list(state.tokens.items()):
            p = state.padre.get(mint)
            age = coin_age(state, p, now) if (p and num(p.get("createdAt"))) else now - t["created"]
            if age is None:
                continue
            if age > MAX_AGE_SEC + 5 and not state.test_mint:
                expired.append(mint)
                continue
            if age > MAX_AGE_SEC and not state.test_mint:
                continue
            show = now - t["last_print"] >= PRINT_EVERY_SEC
            if not p:
                if state.test_mint and show:
                    t["last_print"] = now
                    print("[TEST] Padre has not sent this coin yet")
                continue
            if (num(p.get("_peak_fdv")) or 0) >= EXCLUDE_MCAP_USD or (not state.test_mint and p.get("_first_seen") is None):
                continue                                   # pumped in its first candles, or not seen from its start
            ok, why = check_filters(p)
            if not ok:
                if state.test_mint and show:
                    t["last_print"] = now
                    print(f"[TEST {age:.0f}s] filters FAIL -> {why}")
                continue
            go, avg, note = decide_entry(t["price"], top_entries(t))
            if not t["watched"]:
                t["watched"] = True
                print(f"[WATCH] {t['symbol']} {mint} passed all filters at age {age:.0f}s")
            if show:
                t["last_print"] = now
                print(f"[{t['symbol']} {age:.0f}s] {'BUY SIGNAL' if go else 'wait'} | {note}")
            if go and not state.test_mint and mint not in bought and len(bought) < MAX_POSITIONS and age <= MAX_AGE_SEC:
                bought.add(mint)
                if not await asyncio.to_thread(buy, cfg, mint):
                    bought.discard(mint)
                else:
                    register_entry(state, mint, f"{t['symbol']}:{mint[:4]}", num(p.get("priceInUsd")), num(p.get("fdvInUsd")), age)
        if expired:
            for m in expired:
                state.tokens.pop(m, None)
            if state.pp_ws:
                try:
                    await state.pp_ws.send(json.dumps({"method": "unsubscribeTokenTrade", "keys": expired}))
                except Exception:
                    pass
        if len(bought) >= MAX_POSITIONS:
            print("Max positions reached. Stopping.")
            return

def track_early_peak(state, p):
    """Remember the highest market cap seen during the first EARLY_WINDOW_SEC seconds after the coin APPEARED on Padre."""
    fs = p.get("_first_seen")
    if fs is None:
        return                                               # we never saw it appear: unknown start
    fdv = num(p.get("fdvInUsd"))
    if fdv and time.time() - fs <= EARLY_WINDOW_SEC:
        p["_peak_fdv"] = max(p.get("_peak_fdv", 0), fdv)

def padre_time(state, epoch=None):
    """HH:MM:SS on the REAL clock (PC clock corrected with the offset measured from Padre's timestamps)."""
    real = (epoch if epoch is not None else time.time() + (state.clock_offset or 0))
    return time.strftime("%H:%M:%S", time.localtime(real))

def decision_info(state, p, now):
    """Market cap + Padre-based times, for the log line of a buy decision."""
    mc = num(p.get("fdvInUsd"))
    created = num(p.get("createdAt"))
    return (f"market cap ${mc:,.0f}" if mc else "market cap ?") + \
           f" | decision time {padre_time(state, now + (state.clock_offset or 0))} (Padre)" + \
           (f" | coin created {padre_time(state, created)}" if created else "")

def coin_age(state, p, now, margin=None):
    """Age in seconds on the REAL clock, or None if it cannot be known yet."""
    margin = AGE_MARGIN_SEC if margin is None else margin
    c = num(p.get("createdAt"))
    if c:
        if state.clock_offset is None:
            return None                                       # PC clock not calibrated yet: never guess
        return now + state.clock_offset - c + margin
    fs = p.get("_first_seen")
    return None if fs is None else now - fs + margin

# ---------- Result tracking + report ----------
# A coin is checked on EVERY Padre message about it (not only on a timer), using the freshest of:
#   Padre price | Padre market cap (price and market cap move together for pump.fun coins) | DexScreener fallback.
# The fallback only starts when Padre sends nothing about the coin for STALE_SEC (e.g. it left the Trenches list).
def trade_features(state, mint, p, age, price, mcap):
    """Everything known about the coin at the buy decision (for analysing which filter values separate winners from losers)."""
    mc = mcap or num(p.get("fdvInUsd"))
    ath = num(p.get("_ath_fdv"))
    row = {"entry_time": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime()), "mode": ENTRY_MODE,
           "symbol": p.get("symbol") or "", "mint": mint, "age_s": round(age, 1) if age is not None else "",
           "entry_mcap": round(mc, 1) if mc else "", "entry_price": price,
           "ath_mcap": round(ath, 1) if ath else "",
           "drop_from_ath_pct": round((ath - mc) / ath * 100, 1) if ath and mc else "",
           "early_peak_mcap": round(num(p.get("_peak_fdv")) or 0, 1),
           "kols": p.get("_kols") if p.get("_kols") is not None else "",
           "x_type": (x_info(p) or {}).get("type", ""), "x_handle": (x_info(p) or {}).get("handle") or "",
           "x_url": (x_info(p) or {}).get("url", ""), "watched": bool(p.get("_watched"))}
    L = state.lines.get(mint)
    if L:
        line_usd = L["sol"] * get_sol_price(state)
        row["line_usd"] = round(line_usd, 1)
        row["mcap_vs_line_pct"] = round((mc / line_usd - 1) * 100, 1) if mc and line_usd else ""
    for k, v in _flat(p).items():                                    # every numeric field Padre sent for this coin
        if not str(k).startswith("_") and isinstance(v, (int, float)) and not isinstance(v, bool):
            row.setdefault(f"padre_{k}", v)
    proto = p.get("type") or p.get("launchpad")
    if proto:
        row["protocol"] = proto
    return row

def write_trade_log(state):
    """Rewrite trades_*.csv with every tracked coin: decision-time features + current result. Safe to call often."""
    if not LOG_TRADES or state.probe or state.test_mint or not state.positions:
        return
    if not state.trade_log_path:
        state.trade_log_path = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                            f"{TRADE_LOG_PREFIX}_{time.strftime('%Y-%m-%d_%H-%M-%S', time.localtime(state.start_time))}.csv")
    rows = []
    for x in state.positions.values():
        r = dict(x.get("feat") or {})
        r.update({"result": x["status"], "result_pct": round(_pct(x["ratio"]), 1), "best_pct": round(_pct(x["high"]), 1),
                  "worst_pct": round(_pct(x["low"]), 1),
                  "seconds_to_result": round(x["exit_time"] - x["entry_time"]) if x["exit_time"] else "",
                  "last_data_source": x["src"]})
        rows.append(r)
    first = ["entry_time", "mode", "symbol", "mint", "result", "result_pct", "best_pct", "worst_pct", "seconds_to_result",
             "age_s", "entry_mcap", "ath_mcap", "drop_from_ath_pct", "early_peak_mcap", "kols", "x_type", "x_handle", "x_url", "watched", "line_usd", "mcap_vs_line_pct",
             "protocol", "entry_price", "last_data_source"]
    cols = first + sorted({k for r in rows for k in r} - set(first))
    try:
        with open(state.trade_log_path, "w", encoding="utf-8-sig", newline="") as f:
            w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
            w.writeheader()
            w.writerows(rows)
    except OSError as e:
        print(f"[ERROR] cannot write {state.trade_log_path}: {e} (close it if it is open in Excel)")

def register_entry(state, mint, label, price, mcap, age):
    """Called right after a buy decision: the price at that moment is the entry point."""
    if state.test_mint or mint in state.positions:
        return
    if not price or price <= 0:
        print(f"[TRACK] {label}: no price at the buy decision, cannot track this coin")
        return
    now = time.time()
    p = state.padre.get(mint) or {}
    state.positions[mint] = {"label": label, "mint": mint, "entry_price": price, "entry_fdv": num(p.get("fdvInUsd")),
                             "entry_mcap": mcap, "entry_age": age, "entry_time": now, "ratio": 1.0, "high": 1.0, "low": 1.0,
                             "src": "padre-price", "last_update": now, "status": "open", "exit_time": None,
                             "last_print": now, "fb_ratio": None, "fb_time": 0, "fb_next": 0, "fb_busy": False,
                             "stale_warned": False, "feat": trade_features(state, mint, p, age, price, mcap)}
    write_trade_log(state)
    print(f"[TRACK] {label} entry price {price:.4e} | win at >= {price*(1+WIN_PCT/100):.4e} (+{WIN_PCT:g}%) | loss at <= {price*(1-LOSS_PCT/100):.4e} (-{LOSS_PCT:g}%)")

def _pct(r):
    return (r - 1) * 100

def eval_position(state, mint):
    pos = state.positions.get(mint)
    if not pos or pos["status"] != "open":
        return
    p = state.padre.get(mint) or {}
    cands = []                                                  # (time of the data, ratio vs entry, source)
    price, fdv = num(p.get("priceInUsd")), num(p.get("fdvInUsd"))
    if price and price > 0 and p.get("_t_price"):
        cands.append((p["_t_price"], price / pos["entry_price"], "padre-price"))
    if fdv and fdv > 0 and pos["entry_fdv"] and p.get("_t_fdv"):
        cands.append((p["_t_fdv"], fdv / pos["entry_fdv"], "padre-mcap"))
    if pos["fb_ratio"] is not None:
        cands.append((pos["fb_time"], pos["fb_ratio"], "dexscreener"))
    if not cands:
        return
    t, r, src = max(cands, key=lambda c: c[0])                   # freshest data wins (ties: Padre price first)
    pos["ratio"], pos["src"], pos["last_update"] = r, src, t
    pos["high"], pos["low"] = max(pos["high"], r), min(pos["low"], r)
    chg = _pct(r)
    if chg >= WIN_PCT or chg <= -LOSS_PCT:
        pos["status"] = "win" if chg >= WIN_PCT else "loss"
        pos["exit_time"] = time.time()
        print(f"[{'WIN ' if pos['status'] == 'win' else 'LOSS'}] {pos['label']} {mint} {chg:+.1f}% vs entry after {pos['exit_time']-pos['entry_time']:.0f}s (source: {src})")
        write_report(state)                                      # saved at every result: nothing is lost if the window is closed
        write_trade_log(state)

def update_positions(state):
    for mint in list(state.positions):
        eval_position(state, mint)

def _dex_price(mint):
    try:
        r = requests.get(f"https://api.dexscreener.com/latest/dex/tokens/{mint}", timeout=5)
        pairs = [x for x in ((r.json() or {}).get("pairs") or []) if x.get("chainId") == "solana" and num(x.get("priceUsd"))]
        if not pairs:
            return None
        best = max(pairs, key=lambda x: num((x.get("liquidity") or {}).get("usd"), 0) or 0)
        return num(best.get("priceUsd"))
    except Exception:
        return None

async def _fallback_poll(state, mint):
    pos = state.positions[mint]
    try:
        px = await asyncio.to_thread(_dex_price, mint)
    finally:
        pos["fb_busy"] = False
    if not px or pos["status"] != "open":
        return
    pos["fb_ratio"], pos["fb_time"] = px / pos["entry_price"], time.time()
    eval_position(state, mint)

async def track_loop(state):
    while True:
        await asyncio.sleep(STRATEGY_TICK_SEC)
        update_positions(state)
        now = time.time()
        for mint, pos in state.positions.items():
            if pos["status"] != "open":
                continue
            p = state.padre.get(mint) or {}
            alive = max(p.get("_t_price") or 0, p.get("_t_fdv") or 0, pos["entry_time"])
            if USE_FALLBACK_PRICE and now - alive >= STALE_SEC:
                if not pos["stale_warned"]:
                    pos["stale_warned"] = True
                    print(f"[STALE] {pos['label']}: Padre sent no price/market-cap update for {now-alive:.0f}s (coin probably left the Trenches list) -> checking DexScreener")
                if now >= pos["fb_next"] and not pos["fb_busy"]:
                    pos["fb_next"], pos["fb_busy"] = now + FALLBACK_POLL_SEC, True
                    asyncio.create_task(_fallback_poll(state, mint))
            else:
                pos["stale_warned"] = False
            if now - pos["last_print"] >= TRACK_PRINT_EVERY_SEC:
                pos["last_print"] = now
                print(f"[TRACK] {pos['label']} {_pct(pos['ratio']):+.1f}% | high {_pct(pos['high']):+.1f}% | low {_pct(pos['low']):+.1f}% | "
                      f"last data {now-pos['last_update']:.0f}s ago ({pos['src']})")

def _fmt_time(t):
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(t)) if t else "-"

def write_report(state):
    if state.probe or state.test_mint:
        return
    if not state.report_path:
        state.report_path = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                         f"{REPORT_PREFIX}_{time.strftime('%Y-%m-%d_%H-%M-%S', time.localtime(state.start_time))}.txt")
    pos = list(state.positions.values())
    wins = [x for x in pos if x["status"] == "win"]
    losses = [x for x in pos if x["status"] == "loss"]
    openp = [x for x in pos if x["status"] == "open"]
    now = time.time()
    L = ["=" * 60, "تقرير تصنيف العملات بعد قرار الشراء", "=" * 60,
         f"الوضع: {'تجريبي DRY_RUN (بدون شراء حقيقي)' if DRY_RUN else 'شراء حقيقي'}",
         f"بداية التشغيل: {_fmt_time(state.start_time)}", f"وقت كتابة التقرير: {_fmt_time(now)}",
         f"الشروط: رابحة عند ارتفاع +{WIN_PCT:g}% أو أكثر عن سعر الدخول | خاسرة عند انخفاض -{LOSS_PCT:g}% عن سعر الدخول",
         "", f"عدد العملات الرابحة : {len(wins)}", f"عدد العملات الخاسرة : {len(losses)}",
         f"عملات لم تُحسم بعد   : {len(openp)}  (لم تبلغ +{WIN_PCT:g}% ولا -{LOSS_PCT:g}% حتى توقف السكريبت)",
         f"إجمالي العملات المتابَعة: {len(pos)}"]
    if wins or losses:
        L.append(f"نسبة الربح من العملات المحسومة: {len(wins) / (len(wins) + len(losses)) * 100:.1f}%")
    def block(title, items):
        L.extend(["", "-" * 60, f"{title} ({len(items)})", "-" * 60])
        if not items:
            L.append("لا يوجد")
        for x in items:
            age = f" | عمر العملة عند الدخول: {x['entry_age']:.0f}ث" if x["entry_age"] is not None else ""
            L.extend([f"{x['label']}  |  {x['mint']}",
                      f"   وقت الدخول: {_fmt_time(x['entry_time'])}{age}",
                      f"   سعر الدخول: {x['entry_price']:.4e}$" + (f" | القيمة السوقية عند الدخول: ${x['entry_mcap']:,.0f}" if x["entry_mcap"] else ""),
                      f"   آخر سعر: {x['entry_price'] * x['ratio']:.4e}$ ({_pct(x['ratio']):+.1f}%) | أعلى تغير: {_pct(x['high']):+.1f}% | أدنى تغير: {_pct(x['low']):+.1f}%"
                      + (f" | حُسمت بعد {x['exit_time'] - x['entry_time']:.0f}ث" if x["exit_time"] else "")
                      + f" | مصدر آخر بيانات: {x['src']}"
                      + ("" if x["exit_time"] else f" (قبل {now - x['last_update']:.0f}ث)")])
    block("العملات الرابحة", wins)
    block("العملات الخاسرة", losses)
    block("عملات لم تُحسم", openp)
    try:
        with open(state.report_path, "w", encoding="utf-8-sig") as f:
            f.write("\n".join(L) + "\n")
    except OSError as e:
        print(f"[ERROR] cannot write report: {e}")
    write_trade_log(state)

async def dip_loop(state, cfg):
    """Buy ONCE per coin: after it passes all filters, wait for the first drop of DIP_PCT% from its peak."""
    done, real_buys, watch, warned, excluded = set(), 0, {}, set(), set()
    print(f"Dip strategy | DRY_RUN={DRY_RUN} | buy on a {DIP_PCT}% drop from the peak | skip if drop > {MAX_DIP_PCT}% | max age {MAX_AGE_SEC}s")
    while True:
        await asyncio.sleep(STRATEGY_TICK_SEC)
        now = time.time()
        mints = [state.test_mint] if state.test_mint else list(state.padre)
        for mint in mints:
            p = state.padre.get(mint)
            if not p or mint in done:
                continue
            age = coin_age(state, p, now)
            if age is None:
                continue                                       # age unknown: never trade a coin of unknown age
            if age < -5 and not state.test_mint:
                if mint not in warned:
                    warned.add(mint)
                    print(f"[SKIP] {mint[:6]} has an impossible negative age ({age:.0f}s): clock problem")
                continue
            if age > MAX_AGE_SEC and not state.test_mint:
                watch.pop(mint, None)
                continue
            if not state.test_mint and p.get("_first_seen") is None:
                state.counts["not_seen_appearing"] += 1    # was already on Padre before we started: never traded
                continue
            peak = num(p.get("_peak_fdv")) or 0
            if peak >= EXCLUDE_MCAP_USD:
                if mint not in excluded:
                    excluded.add(mint)
                    watch.pop(mint, None)
                    print(f"[EXCLUDE] {p.get('symbol') or '?'}:{mint[:4]} reached a market cap of ${peak:,.0f} "
                          f"(>= ${EXCLUDE_MCAP_USD:,}) within {EARLY_WINDOW_SEC}s of appearing on Padre: never buying it")
                continue
            price = num(p.get("priceInUsd"))
            ok, why = check_filters(p)
            w = watch.get(mint)
            if not ok or not price:
                if state.test_mint and now - (w or {}).get("last_print", 0) >= PRINT_EVERY_SEC:
                    if w: w["last_print"] = now
                    print(f"[TEST {age:.0f}s] filters FAIL -> {why or 'no price'}")
                continue
            label = f"{p.get('symbol') or '?'}:{mint[:4]}"
            if not w:
                w = watch[mint] = {"peak": price, "label": label, "last_print": now, "skipped": False}
                print(f"[WATCH] {label} {mint} passed all filters at age {age:.0f}s | baseline price {price:.4e} | {decision_info(state, p, now)}")
            w["peak"] = max(w["peak"], price)
            drop = (w["peak"] - price) / w["peak"] * 100
            if drop > MAX_DIP_PCT:
                if not w["skipped"]:
                    w["skipped"] = True
                    print(f"[SKIP] {label} fell {drop:.1f}% (> {MAX_DIP_PCT}%): crashing, not buying")
                continue
            go = drop >= DIP_PCT
            if not go and now - w["last_print"] >= PRINT_EVERY_SEC:
                w["last_print"] = now
                print(f"[{label} {age:.0f}s] wait | price {price:.4e} | peak {w['peak']:.4e} | drop {drop:.1f}% (need {DIP_PCT}%)")
            if go and not state.test_mint:
                done.add(mint)
                print(f"[DIP] {label} dropped {drop:.1f}% from its peak at age {age:.0f}s -> buying | {decision_info(state, p, now)}")
                if await asyncio.to_thread(buy, cfg, mint):
                    register_entry(state, mint, label, price, num(p.get("fdvInUsd")), age)
                    if not DRY_RUN:
                        real_buys += 1
            elif go and state.test_mint and now - w["last_print"] >= PRINT_EVERY_SEC:
                w["last_print"] = now
                print(f"[TEST {age:.0f}s] BUY SIGNAL | drop {drop:.1f}%")
        if real_buys >= MAX_POSITIONS:
            print("Max positions reached. Stopping.")
            return

async def line_loop(state, cfg):
    """Buy ONCE per coin: after it passes all filters, buy when its market cap comes DOWN to Padre's 'Avg. Top 10 Holders Entry' line."""
    done, real_buys, watch, warned, excluded, noline = set(), 0, {}, set(), set(), set()
    print(f"Top-holders-line strategy | DRY_RUN={DRY_RUN} | buy when market cap falls to the line (+{LINE_TOLERANCE*100:.0f}%), "
          f"only after it was above it, not if >{LINE_MAX_BELOW:.0f}% below | max age {MAX_AGE_SEC}s")
    while True:
        await asyncio.sleep(STRATEGY_TICK_SEC)
        now = time.time()
        mints = [state.test_mint] if state.test_mint else list(state.padre)
        for mint in mints:
            p = state.padre.get(mint)
            if not p or mint in done:
                continue
            age = coin_age(state, p, now)
            if age is None:
                continue
            if age < -5 and not state.test_mint:
                if mint not in warned:
                    warned.add(mint)
                    print(f"[SKIP] {mint[:6]} has an impossible negative age ({age:.0f}s): clock problem")
                continue
            if age > MAX_AGE_SEC and not state.test_mint:
                watch.pop(mint, None)
                continue
            if not state.test_mint and p.get("_first_seen") is None:
                state.counts["not_seen_appearing"] += 1
                continue
            peak = num(p.get("_peak_fdv")) or 0
            if peak >= EXCLUDE_MCAP_USD:
                if mint not in excluded:
                    excluded.add(mint)
                    watch.pop(mint, None)
                    print(f"[EXCLUDE] {p.get('symbol') or '?'}:{mint[:4]} reached a market cap of ${peak:,.0f} "
                          f"(>= ${EXCLUDE_MCAP_USD:,}) within {EARLY_WINDOW_SEC}s of appearing on Padre: never buying it")
                continue
            mc = num(p.get("fdvInUsd"))
            ok, why = check_filters(p)
            w = watch.get(mint)
            if not ok or not mc:
                if state.test_mint and now - (w or {}).get("last_print", 0) >= PRINT_EVERY_SEC:
                    if w: w["last_print"] = now
                    print(f"[TEST {age:.0f}s] filters FAIL -> {why or 'no market cap'}")
                continue
            label = f"{p.get('symbol') or '?'}:{mint[:4]}"
            L = state.lines.get(mint)
            if not L:
                if mint not in noline:
                    noline.add(mint)
                    R = state.rows.get(mint)
                    seen = (f"entry row received: col5={R[5] if len(R) > 5 else '-'} col{LINE_COL}={R[LINE_COL]} col10={R[10] if len(R) > 10 else '-'}"
                            if R else f"no entry row received for this coin ({len(state.rows)} coins have rows)")
                    print(f"[NO-LINE] {label} passed the filters but has no top-10 holders line yet ({seen}): waiting")
                continue
            line_usd = L["sol"] * get_sol_price(state)
            hi, lo = line_usd * (1 + LINE_TOLERANCE), line_usd * (1 - LINE_MAX_BELOW / 100)
            if not w:
                w = watch[mint] = {"above": False, "label": label, "last_print": now, "skipped": False}
                print(f"[WATCH] {label} {mint} passed all filters at age {age:.0f}s | line ${line_usd:,.0f} | {decision_info(state, p, now)}")
            if mc > hi:
                w["above"] = True
                w["skipped"] = False
            go = False
            if mc < lo:
                if not w["skipped"]:
                    w["skipped"] = True
                    print(f"[SKIP] {label} is already {((line_usd - mc) / line_usd * 100):.0f}% below the line (> {LINE_MAX_BELOW:.0f}%): not buying")
            elif mc <= hi:
                if w["above"]:
                    go = True
                elif now - w["last_print"] >= PRINT_EVERY_SEC:
                    w["last_print"] = now
                    print(f"[{label} {age:.0f}s] wait | at the line but it never was above it (started below) | market cap ${mc:,.0f} | line ${line_usd:,.0f}")
            if not go and mc > hi and now - w["last_print"] >= PRINT_EVERY_SEC:
                w["last_print"] = now
                print(f"[{label} {age:.0f}s] wait | market cap ${mc:,.0f} | line ${line_usd:,.0f} | needs <= ${hi:,.0f}")
            if go and not state.test_mint:
                done.add(mint)
                print(f"[LINE] {label} came down to the top-10 holders line (${line_usd:,.0f}) at market cap ${mc:,.0f}, age {age:.0f}s -> buying | {decision_info(state, p, now)}")
                if await asyncio.to_thread(buy, cfg, mint):
                    register_entry(state, mint, label, num(p.get('priceInUsd')), num(p.get("fdvInUsd")), age)
                    if not DRY_RUN:
                        real_buys += 1
            elif go and state.test_mint and now - w["last_print"] >= PRINT_EVERY_SEC:
                w["last_print"] = now
                print(f"[TEST {age:.0f}s] BUY SIGNAL | market cap ${mc:,.0f} | line ${line_usd:,.0f}")
        if real_buys >= MAX_POSITIONS:
            print("Max positions reached. Stopping.")
            return

def print_probe_summary(state):
    both = [m for m in state.tokens if m in state.padre]
    fields = ("totalProHolders", "volumeInUsd", "fdvInUsd", "totalSolFees", "createdAt", "type")
    have = {f: sum(1 for p in state.padre.values() if p.get(f) is not None) for f in fields}
    print("\n========== PROBE SUMMARY ==========")
    print("Padre channels seen (channel: frames):", dict(state.channels_seen))
    print("Padre feed channels detected:", [ch for (_, ch), k in state.chan_kind.items() if k == "feed"])
    print("Padre coins known:", len(state.padre), "| messages:", {k: v for k, v in state.counts.items() if k.startswith("padre")})
    print("Padre coins that have each field:", have)
    print("KOL wallets loaded:", len(state.kols) if state.kols else f"NONE (run the bot with the Padre tab open, or save the list as {KOL_FILE})")
    print("PumpPortal new coins:", state.counts["new_tokens"], "| trades:", state.counts["trades"])
    print(f"NEW coins ALSO present in Padre feed: {len(both)} of {len(state.tokens)}")
    for m in both[:3]:
        p = state.padre[m]
        print("  sample:", m, {f: p.get(f) for f in fields})
    xs = [(m, x_info(p)) for m, p in state.padre.items()]
    xf = [(m, x) for m, x in xs if x]
    print(f"\nX (Twitter) links found: {len(xf)} of {len(xs)} coins | types: {dict(collections.Counter(x['type'] for _, x in xf))}")
    for m, x in xf[:8]:
        p = state.padre[m]
        fl = _flat(p)
        print(f"  {(p.get('symbol') or '?'):<10} {x['type']:<9} @{x['handle']} | followers={x_followers(p)} | ctx_type={fl.get('twitterUrlContext_type')} | creatorUsername={fl.get('twitterUrlContext_creatorUsername')} | avatarReused={fl.get('isAvatarReused')} | {x['url'][:70]}")
    for m, p in list(state.padre.items())[:3]:
        print("  fields that may describe the X link / avatar of", (p.get("symbol") or m[:6]), ":",
              sorted(k for k in _flat(p) if re.search("twitter|tweet|social|avatar|link|url", str(k), re.I)))
    sp = get_sol_price(state)
    print(f"\nTop-10 holders LINE values seen (column {LINE_COL} of Padre's entry rows; SOL = ${sp:.2f}): {len(state.lines)} coins")
    print("  -> open one of these coins on Padre and compare with the dashed 'Avg. Top 10 Holders Entry' line on the chart:")
    for m, L in sorted(state.lines.items(), key=lambda kv: -kv[1]["ts"])[:15]:
        sym = (state.padre.get(m) or {}).get("symbol") or "?"
        print(f"  {sym:<10} {m}  line = {L['sol']:.3f} SOL = ${L['sol'] * sp:,.0f}  (col10={L['n']})")
    print("===================================")

async def strategy_then_drain(state, cfg):
    """Run the buy strategy; after it ends (max positions) keep going until every tracked coin is classified."""
    loop = {"dip": dip_loop, "top_holders": line_loop}.get(ENTRY_MODE, strategy_loop)
    await loop(state, cfg)
    if any(x["status"] == "open" for x in state.positions.values()):
        print(f"Still tracking open positions until each reaches +{WIN_PCT:g}% / -{LOSS_PCT:g}% (Ctrl+C to stop and save the report)")
        while any(x["status"] == "open" for x in state.positions.values()):
            await asyncio.sleep(1)
        print("All tracked coins are classified.")

def set_kols(state, text, save=False):
    """Parse the KOL list (JSON {wallet: name}, a JSON list, or plain text lines) and keep it."""
    try:
        obj = json.loads(text)
    except ValueError:
        obj = {}
        for line in text.splitlines():
            m = re.search(r"[1-9A-HJ-NP-Za-km-z]{32,44}", line)
            if m:
                name = (line[:m.start()] + " " + line[m.end():]).strip(" ,;:=-\t")
                obj[m.group(0)] = name
    if isinstance(obj, dict) and len(obj) == 1 and isinstance(next(iter(obj.values())), (dict, list)):
        obj = next(iter(obj.values()))                       # tolerate a wrapper object
    if isinstance(obj, list):                                # tolerate a plain list of wallet addresses
        obj = {w: "" for w in obj if isinstance(w, str)}
    if not isinstance(obj, dict) or not obj or not all(isinstance(k, str) and 30 <= len(k) <= 50 for k in list(obj)[:20]):
        print(f"[KOL] {KOL_FILE} has no wallet addresses I can read (expected one wallet per line, or JSON {{wallet: name}}): not using it")
        return False
    state.kols = {k: (v if isinstance(v, str) else "") for k, v in obj.items()}
    print(f"[KOL] {len(state.kols)} KOL wallets loaded" + (" from Chrome" if save else f" from {KOL_FILE}"))
    if save:
        try:
            with open(KOL_FILE, "w", encoding="utf-8") as f:
                json.dump(state.kols, f, ensure_ascii=False)
        except OSError as e:
            print(f"[KOL] could not save {KOL_FILE}: {e}")
    return True

def load_kol_file(state):
    if os.path.exists(KOL_FILE):
        try:
            with open(KOL_FILE, encoding="utf-8") as f:
                set_kols(state, f.read())
        except OSError as e:
            print(f"[KOL] cannot read {KOL_FILE}: {e}")

async def kol_loop_pumpportal(state, cfg):
    """No RPC: copies, for every coin Padre sends, the number of KOL wallets seen buying it (PumpPortal) into p['_kols'] for the filter."""
    warned = set()
    while True:
        await asyncio.sleep(STRATEGY_TICK_SEC)
        if not state.kols:
            if "nolist" not in warned and time.time() - state.start_time > 15:
                warned.add("nolist")
                print(f"[KOL] no wallets loaded from {KOL_FILE}: every coin will be rejected by the KOL filter.")
            continue
        if "silent" not in warned and time.time() - state.start_time > 90 and not state.counts["kol_buys"]:
            warned.add("silent")
            print("[KOL] no KOL purchase seen in 90 s. If this keeps happening check the PumpPortal API key / messages above, or the wallets in " + KOL_FILE)
        for mint, p in list(state.padre.items()):
            n = len(state.kol_hits.get(mint, ()))
            if n and p.get("_kols") != n:
                print(f"[KOL] {p.get('symbol') or '?'}:{mint} bought by {n} KOL: {', '.join(list(state.kol_hits[mint].values())[:5])}")
            p["_kols"] = n

def kol_holders(cfg, kols, mint):
    """KOL names among the 20 largest holders of `mint` (2 RPC calls). Raises on RPC errors."""
    r = rpc_call(cfg, "getTokenLargestAccounts", [mint])
    if "error" in r:
        raise RuntimeError(f"getTokenLargestAccounts: {r['error'].get('message', r['error'])}")
    accounts = [a["address"] for a in (r.get("result") or {}).get("value", [])]
    if not accounts:
        return []
    r2 = rpc_call(cfg, "getMultipleAccounts", [accounts, {"encoding": "jsonParsed"}])
    if "error" in r2:
        raise RuntimeError(f"getMultipleAccounts: {r2['error'].get('message', r2['error'])}")
    found = []
    for acc in (r2.get("result") or {}).get("value", []):
        try:
            owner = acc["data"]["parsed"]["info"]["owner"]
        except (TypeError, KeyError):
            continue
        if owner in kols:
            found.append(kols[owner] or owner[:6])
    return found

async def kol_loop_rpc(state, cfg):
    """For every coin that passed the OTHER filters (and is young enough), count the KOLs among its largest holders; stores p['_kols']."""
    warned = set()
    while True:
        await asyncio.sleep(STRATEGY_TICK_SEC)
        if not state.kols:
            if "nolist" not in warned and time.time() - state.start_time > 15:
                warned.add("nolist")
                print(f"[KOL] no KOL list yet: coins cannot be checked. Keep the Padre tab open (the script captures the list when it reloads it) or save the list as {KOL_FILE}.")
            continue
        now = time.time()
        for mint, p in list(state.padre.items()):
            if p.get("_kols") and p["_kols"] >= MIN_KOLS:
                continue                                           # already has enough KOLs
            age = coin_age(state, p, now)
            if age is None or age > MAX_AGE_SEC or p.get("_first_seen") is None:
                continue
            if now - state.kol_checked.get(mint, 0) < KOL_RECHECK_SEC:
                continue
            if not check_filters(p, skip_kol=True)[0]:
                continue
            if p.get("_watched") and X_WATCH_BYPASS:
                continue                                           # followed X account: the KOL filter is skipped too
            state.kol_checked[mint] = now
            try:
                found = await asyncio.to_thread(kol_holders, cfg, state.kols, mint)
            except Exception as e:
                if "rpc" not in warned:
                    warned.add("rpc")
                    print(f"[KOL] RPC check failed ({type(e).__name__}: {e}). A faster private RPC in config.json (rpc_url) helps; the coin is retried.")
                continue
            p["_kols"] = len(found)
            if found:
                print(f"[KOL] {p.get('symbol') or '?'}:{mint} has {len(found)} KOL among its top holders: {', '.join(found[:5])}")
            break                                                  # one coin per tick: keeps RPC use low

async def kol_loop(state, cfg):
    if KOL_METHOD == "rpc":
        await kol_loop_rpc(state, cfg)
    else:
        await kol_loop_pumpportal(state, cfg)

async def run_all(state, cfg, duration, probe):
    if not probe and not DRY_RUN and not state.test_mint:
        wallet_check(cfg)
    tasks = [asyncio.create_task(padre_cdp_listener(state))]
    load_watch_file()
    if MIN_KOLS > 0:
        load_kol_file(state)
        if KOL_METHOD not in ("rpc", "pumpportal"):
            raise SystemExit('KOL_METHOD must be "rpc" or "pumpportal"')
    if ENTRY_MODE == "top_traders" or (MIN_KOLS > 0 and KOL_METHOD == "pumpportal"):   # PumpPortal data (needs the API key)
        tasks.append(asyncio.create_task(pumpportal_listener(state, cfg)))
    if not probe:
        tasks.append(asyncio.create_task(strategy_then_drain(state, cfg)))
        if not state.test_mint:
            tasks.append(asyncio.create_task(track_loop(state)))
        if MIN_KOLS > 0:
            tasks.append(asyncio.create_task(kol_loop(state, cfg)))
    timer = asyncio.create_task(asyncio.sleep(duration)) if duration else None
    done, pending = await asyncio.wait(tasks + ([timer] if timer else []), return_when=asyncio.FIRST_COMPLETED)
    for p in pending:
        p.cancel()
    for d in done:
        if d is not timer and not d.cancelled() and d.exception():
            print(f"[ERROR] {d.exception()}")
    if probe:
        print_probe_summary(state)

def load_config():
    if not os.path.exists(CONFIG_FILE):
        with open(CONFIG_FILE, "w", encoding="utf-8") as f:
            json.dump(CONFIG_TEMPLATE, f, indent=2)
        print(f"Created {CONFIG_FILE}. Fill in the wallet only when DRY_RUN is False.")
        return dict(CONFIG_TEMPLATE)
    with open(CONFIG_FILE, encoding="utf-8") as f:
        return json.load(f)

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--probe", action="store_true", help="listen %ds, print first responses + overlap check" % PROBE_SECONDS)
    ap.add_argument("--mint", help="watch ONE coin address for %ds (no buying)" % TEST_SECONDS)
    args = ap.parse_args()
    cfg, state = load_config(), State()
    state.test_mint = args.mint
    state.probe = args.probe
    duration = PROBE_SECONDS if args.probe else (TEST_SECONDS if args.mint else None)
    try:
        asyncio.run(run_all(state, cfg, duration, args.probe))
    except KeyboardInterrupt:
        print("\nStopped.")
    except RuntimeError as e:
        print(f"[ERROR] {e}")
    finally:
        if not args.probe and not args.mint:
            update_positions(state)
            write_report(state)
            w = sum(x["status"] == "win" for x in state.positions.values())
            l = sum(x["status"] == "loss" for x in state.positions.values())
            o = sum(x["status"] == "open" for x in state.positions.values())
            print(f"\nRESULT: winners {w} | losers {l} | unresolved {o} | report: {state.report_path}")