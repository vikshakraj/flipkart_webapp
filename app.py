# [build: 2026-05-08-v2]
#!/usr/bin/env python3
"""
Flipkart Label Sorter
=====================
Sorts Flipkart shipping label PDFs by product/pack-size,
crops to label-only (no invoice), and produces per-account
sorted-labels PDF + summary PDF.

Run:  python3 app.py
Open: http://localhost:5050
"""

import os, re, io, json, tempfile, traceback, shutil, datetime, gc, threading
from collections import defaultdict
from pathlib import Path

import openpyxl

from flask import Flask, request, jsonify, send_file, Response
from pypdf import PdfReader, PdfWriter
from reportlab.lib.pagesizes import A4
from reportlab.platypus import SimpleDocTemplate, Table, TableStyle, Paragraph, Spacer
from reportlab.lib.styles import getSampleStyleSheet
from reportlab.lib import colors
from reportlab.lib.units import mm

IST = datetime.timezone(datetime.timedelta(hours=5, minutes=30))

app = Flask(__name__)
app.config['MAX_CONTENT_LENGTH'] = 80 * 1024 * 1024  # 80 MB upload cap — protects against OOM on Railway free tier

# Persistent master SKU file — stored in /data (Railway Volume) so it survives restarts
# Falls back to app directory for local development
_data_dir = '/data' if os.path.isdir('/data') else os.path.dirname(__file__)
MASTER_SKU_PATH = os.path.join(_data_dir, 'master_sku.xlsx')

# Persistent output directory — stores latest sorted PDFs per account
OUTPUT_DIR = os.path.join(_data_dir, 'outputs')
os.makedirs(OUTPUT_DIR, exist_ok=True)
OUTPUTS_META = os.path.join(_data_dir, 'outputs_meta.json')  # timestamp + stats per account

KNOWN_ACCOUNTS = ['REFRESHWAVE', 'EONSPARK', 'CUTEST CLUB', 'HELLOHI']
ORDER_DB_PATH  = os.path.join(_data_dir, 'order_db.json')  # persistent order ID history
ORDER_DB_TTL   = 72 * 3600  # 3 days in seconds

# ─────────────────────────────────────────────
# FLIPKART API — TOKEN MANAGER
# ─────────────────────────────────────────────
# Credentials live in Railway env vars — never hardcoded.
# One account supported so far: CUTEST CLUB (Eonspark creds pending).
# Add more accounts by setting FK_<ACCOUNT>_APP_ID / FK_<ACCOUNT>_APP_SECRET.
# Account name key: spaces replaced with underscores, uppercased.
#   e.g. "CUTEST CLUB" → FK_CUTEST_CLUB_APP_ID

FK_TOKEN_CACHE_PATH = os.path.join(_data_dir, 'fk_tokens.json')
FK_API_BASE         = 'https://api.flipkart.net'
FK_REFRESH_BUFFER   = 24 * 3600   # refresh token if less than 24 h remaining

def _fk_env_key(account):
    """Convert account name to env var prefix. 'CUTEST CLUB' → 'FK_CUTEST_CLUB'"""
    return 'FK_' + account.upper().replace(' ', '_')

def _fk_credentials(account):
    """Return (app_id, app_secret) from env vars, or (None, None) if not set.
    Tries FK_<ACCOUNT>_APP_ID first, then <ACCOUNT>_APP_ID as fallback."""
    prefix     = _fk_env_key(account)                     # e.g. FK_REFRESHWAVE
    bare       = account.upper().replace(' ', '_')         # e.g. REFRESHWAVE
    app_id     = os.environ.get(f'{prefix}_APP_ID')     or os.environ.get(f'{bare}_APP_ID')
    app_secret = os.environ.get(f'{prefix}_APP_SECRET') or os.environ.get(f'{bare}_APP_SECRET')
    return app_id, app_secret

def _fk_load_token_cache():
    if not os.path.exists(FK_TOKEN_CACHE_PATH):
        return {}
    try:
        with open(FK_TOKEN_CACHE_PATH) as f:
            return json.load(f)
    except Exception:
        return {}

def _fk_save_token_cache(cache):
    tmp = FK_TOKEN_CACHE_PATH + '.tmp'
    with open(tmp, 'w') as f:
        json.dump(cache, f)
    os.replace(tmp, FK_TOKEN_CACHE_PATH)

def fk_get_token(account):
    """
    Return a valid access token for the given account.
    Fetches a new one if none cached or within 24 h of expiry.
    Raises RuntimeError if credentials are not configured.
    """
    import requests as _req, base64 as _b64

    app_id, app_secret = _fk_credentials(account)
    if not app_id or not app_secret:
        prefix = _fk_env_key(account)
        raise RuntimeError(
            f'Flipkart credentials not configured for {account}. '
            f'Set {prefix}_APP_ID and {prefix}_APP_SECRET in Railway env vars.'
        )

    cache = _fk_load_token_cache()
    entry = cache.get(account, {})
    now   = datetime.datetime.now(tz=datetime.timezone.utc).timestamp()

    # Return cached token if still valid with buffer
    if entry.get('access_token') and entry.get('expires_at', 0) - now > FK_REFRESH_BUFFER:
        return entry['access_token']

    # Fetch fresh token
    creds = _b64.b64encode(f'{app_id}:{app_secret}'.encode()).decode()
    resp  = _req.get(
        f'{FK_API_BASE}/oauth-service/oauth/token',
        params={'grant_type': 'client_credentials', 'scope': 'Seller_Api'},
        headers={'Authorization': f'Basic {creds}'},
        timeout=15,
    )
    if resp.status_code != 200:
        raise RuntimeError(f'Flipkart token fetch failed [{resp.status_code}]: {resp.text[:200]}')

    data        = resp.json()
    access_token = data['access_token']
    expires_in   = int(data.get('expires_in', 3600))

    # Persist to cache
    cache[account] = {
        'access_token': access_token,
        'expires_at':   now + expires_in,
        'fetched_at':   datetime.datetime.now(tz=IST).strftime('%d %b %Y, %H:%M IST'),
    }
    _fk_save_token_cache(cache)
    print(f'[FK Token] Refreshed token for {account}, expires in {expires_in//3600}h')
    return access_token

def fk_api_get(account, path, params=None):
    """Make an authenticated GET request to the Flipkart seller API."""
    import requests as _req
    token = fk_get_token(account)
    resp  = _req.get(
        f'{FK_API_BASE}{path}',
        params=params or {},
        headers={
            'Authorization': f'Bearer {token}',
            'Content-Type':  'application/json',
        },
        timeout=30,
    )
    return resp

def fk_api_post(account, path, payload=None):
    """Make an authenticated POST request to the Flipkart seller API."""
    import requests as _req
    token = fk_get_token(account)
    resp  = _req.post(
        f'{FK_API_BASE}{path}',
        json=payload or {},
        headers={
            'Authorization': f'Bearer {token}',
            'Content-Type':  'application/json',
        },
        timeout=30,
    )
    return resp

def _atomic_copy(src, dst):
    """Copy src → dst atomically using a temp file + rename to avoid partial writes."""
    dst_tmp = dst + '.tmp'
    shutil.copy2(src, dst_tmp)
    os.replace(dst_tmp, dst)

# ─────────────────────────────────────────────
# ORDER ID DATABASE  (72-hour TTL)
# ─────────────────────────────────────────────

def _load_order_db():
    """Load order DB, purging entries older than 72 hours."""
    if not os.path.exists(ORDER_DB_PATH):
        return {}
    try:
        with open(ORDER_DB_PATH, 'r') as f:
            db = json.load(f)
    except Exception:
        return {}
    now = datetime.datetime.now(tz=datetime.timezone.utc).timestamp()
    purged = {}
    for account, orders in db.items():
        kept = {}
        for oid, val in orders.items():
            if isinstance(val, dict):
                # New format: {awb: timestamp}
                kept_awbs = {awb: ts for awb, ts in val.items()
                             if now - ts <= ORDER_DB_TTL}
                if kept_awbs:
                    kept[oid] = kept_awbs
            else:
                # Legacy format: flat timestamp
                if now - val <= ORDER_DB_TTL:
                    kept[oid] = val
        if kept:
            purged[account] = kept
    return purged

def _save_order_db(db):
    tmp = ORDER_DB_PATH + '.tmp'
    with open(tmp, 'w') as f:
        json.dump(db, f)
    os.replace(tmp, ORDER_DB_PATH)

def _record_order_ids(account_order_ids):
    """Add newly sorted order IDs to the DB.
    account_order_ids: {account: [(oid, awb), ...]}
    Stored as {account: {oid: {awb: timestamp}}}
    """
    db  = _load_order_db()
    now = datetime.datetime.now(tz=datetime.timezone.utc).timestamp()
    for account, keys in account_order_ids.items():
        if account not in db:
            db[account] = {}
        for item in keys:
            if isinstance(item, (list, tuple)) and len(item) == 2:
                oid, awb = item
            else:
                oid, awb = item, ''
            if oid not in db[account]:
                db[account][oid] = {}
            # Handle legacy flat format
            if not isinstance(db[account][oid], dict):
                db[account][oid] = {}
            db[account][oid][awb] = now
    _save_order_db(db)

def extract_order_ids(text):
    """Extract all OD... order IDs from a label page."""
    return re.findall(r'OD\d{15,}', text)

def extract_awb(text):
    """Extract AWB/tracking ID (FMP...) from a label page."""
    m = re.search(r'(?:DTr:|AWB[^\w]*)?(FMP[A-Z]\d+)', text)
    return m.group(1) if m else ''

def extract_label_keys(text):
    """Return list of (order_id, awb) composite keys for a label page.
    Two labels with same OID but different AWB are treated as distinct."""
    oids = extract_order_ids(text)
    awb  = extract_awb(text)
    return [(oid, awb) for oid in oids]

# ─────────────────────────────────────────────
# TELEGRAM BOT
# ─────────────────────────────────────────────
import urllib.request as _urllib_req

# Bot token: only from the environment (Railway variable TELEGRAM_TOKEN).
# It used to have a hardcoded default here, which exposed it in this public repo.
TELEGRAM_TOKEN     = os.environ.get('TELEGRAM_TOKEN', '').strip()
if not TELEGRAM_TOKEN:
    print('[Telegram] ERROR: TELEGRAM_TOKEN is not set — Telegram notifications, '
          'bot commands and the Zenaura relay are disabled until it is set.', flush=True)
TELEGRAM_OWNER     = 530170157   # Only this chat_id can use commands
TELEGRAM_API       = f'https://api.telegram.org/bot{TELEGRAM_TOKEN}'
# To broadcast to a team group later, add the group chat_id here:
TELEGRAM_BROADCAST = [TELEGRAM_OWNER]

def _tg_send_message(chat_id, text):
    """Send a plain HTML text message. Silent on failure."""
    try:
        payload = json.dumps({
            'chat_id': chat_id, 'text': text, 'parse_mode': 'HTML'
        }).encode()
        _urllib_req.urlopen(
            _urllib_req.Request(
                f'{TELEGRAM_API}/sendMessage', data=payload,
                headers={'Content-Type': 'application/json'}
            ), timeout=30
        )
    except Exception as e:
        print(f'[Telegram] sendMessage failed: {e}')

def _tg_send_document(chat_id, file_path, caption=''):
    """Send a PDF file. Uses requests library for multipart upload."""
    try:
        import requests as _req
        with open(file_path, 'rb') as f:
            _req.post(
                f'{TELEGRAM_API}/sendDocument',
                data={'chat_id': chat_id, 'caption': caption, 'parse_mode': 'HTML'},
                files={'document': (os.path.basename(file_path), f, 'application/pdf')},
                timeout=60
            )
    except Exception as e:
        print(f'[Telegram] sendDocument failed: {e}')

def tg_notify_sort_done(account, total, normal_count, mixed_count, unknown_count,
                        labels_path, summary_path):
    """Broadcast sort-complete alert + both PDFs to all targets."""
    timestamp = datetime.datetime.now(tz=IST).strftime('%d %b %Y, %H:%M IST')
    msg = (
        f'\U0001f3f7\ufe0f <b>Sort Complete — {account}</b>\n'
        f'\U0001f550 {timestamp}\n\n'
        f'\U0001f4e6 Total labels: <b>{total}</b>\n'
        f'\u2705 Identified: <b>{normal_count}</b>\n'
        f'\u26a1 Mixed orders: <b>{mixed_count}</b>\n'
        f'\u2753 Unidentified: <b>{unknown_count}</b>'
    )
    for chat_id in TELEGRAM_BROADCAST:
        _tg_send_message(chat_id, msg)
        _tg_send_document(chat_id, labels_path,
                          caption=f'\U0001f4c4 Sorted Labels — {account}')
        _tg_send_document(chat_id, summary_path,
                          caption=f'\U0001f4ca Summary — {account}')

def tg_handle_command(chat_id, text):
    """Handle bot commands. Only TELEGRAM_OWNER can interact."""
    if chat_id != TELEGRAM_OWNER:
        return  # silently ignore everyone else
    text = (text or '').strip()

    if text.startswith('/start'):
        _tg_send_message(chat_id,
            '\U0001f44b <b>Flipkart Ops Bot</b>\n\n'
            "I'll notify you after every sort with both PDFs automatically.\n\n"
            '<b>Commands:</b>\n'
            '/status — latest sort info for all accounts\n'
            '/download refreshwave\n'
            '/download eonspark\n'
            '/download cutest_club\n'
            '/download hellohi'
        )

    elif text.startswith('/status'):
        meta = {}
        if os.path.exists(OUTPUTS_META):
            with open(OUTPUTS_META) as f:
                try: meta = json.load(f)
                except: pass
        if not meta:
            _tg_send_message(chat_id, '\U0001f4ed No sorts run yet.')
            return
        lines = ['\U0001f4ca <b>Latest Sort Status</b>\n']
        for acc in KNOWN_ACCOUNTS:
            if acc in meta:
                m = meta[acc]
                lines.append(
                    f'<b>{acc}</b>\n'
                    f'  \U0001f550 {m["timestamp"]}\n'
                    f'  \U0001f4e6 {m["total"]} labels | \u2705 {m["sku_count"]} identified\n'
                )
            else:
                lines.append(f'<b>{acc}</b> — no data yet\n')
        _tg_send_message(chat_id, '\n'.join(lines))

    elif text.startswith('/download'):
        parts = text.split(maxsplit=1)
        if len(parts) < 2:
            _tg_send_message(chat_id,
                '\u26a0\ufe0f Usage: /download &lt;account&gt;\nE.g. /download refreshwave')
            return
        query = parts[1].strip().upper().replace('_', ' ')
        matched = next((a for a in KNOWN_ACCOUNTS if query in a or a in query), None)
        if not matched:
            _tg_send_message(chat_id,
                f'\u274c Unknown account: {query}\n'
                f'Known: {", ".join(KNOWN_ACCOUNTS)}')
            return
        safe_name    = re.sub(r'[^A-Za-z0-9_]', '_', matched)
        labels_path  = os.path.join(OUTPUT_DIR, f'{safe_name}_labels.pdf')
        summary_path = os.path.join(OUTPUT_DIR, f'{safe_name}_summary.pdf')
        if not os.path.exists(labels_path):
            _tg_send_message(chat_id, f'\U0001f4ed No files found for {matched} yet.')
            return
        _tg_send_message(chat_id, f'\U0001f4e4 Sending latest files for <b>{matched}</b>\u2026')
        _tg_send_document(chat_id, labels_path,  caption=f'\U0001f4c4 Sorted Labels — {matched}')
        _tg_send_document(chat_id, summary_path, caption=f'\U0001f4ca Summary — {matched}')

    else:
        _tg_send_message(chat_id,
            '\U0001f916 Unknown command.\nTry /start, /status, or /download &lt;account&gt;')


# ─────────────────────────────────────────────
# HTML FRONTEND
# ─────────────────────────────────────────────

# ─────────────────────────────────────────────
# HELPERS
# ─────────────────────────────────────────────

ACCOUNT_PATTERNS = {
    "EONSPARK": "EONSPARK",
    "REFRESHWAVE": "REFRESHWAVE",
    "CUTEST CLUB": "CUTEST CLUB",
    "HELLOHI": "HELLOHI",
}

def detect_account(text):
    """Detect seller account from label text."""
    text_upper = text.upper()
    for key, name in ACCOUNT_PATTERNS.items():
        if key in text_upper:
            return name
    # Fallback: extract "Sold By:XXXX" pattern
    m = re.search(r'Sold By[:\s]+([A-Z][A-Za-z0-9 &\(\)]+?)(?:,|\n|PRIVATE|LIMITED)', text, re.IGNORECASE)
    if m:
        return m.group(1).strip().upper()[:40]
    return "UNKNOWN_ACCOUNT"

def extract_skus_from_page(text):
    """
    Extract list of {sku, qty} from a label page.

    pypdf splits the SKU table across multiple lines. The pattern after
    'SKU ID | Description / QTY' is one of two formats:

    Format A — SKU and description on separate lines, qty alone:
        "1"
        "4 QTY - "          ← optional prefix line
        "SKU NAME "
        "| Description text"
        "4"                  ← qty (standalone integer line)
        "FMPC..."            ← AWB → end of table

    Format B — SKU | description on ONE line (mixed orders, 2nd item):
        "2"
        "SKU NAME | Description"
        "1"
        "FMPC..."

    Strategy:
      1. Find the header line.
      2. Collect all lines until the AWB/FMP line.
      3. Reconstruct SKU entries by detecting row-number lines as boundaries.
    """
    lines = [l.strip() for l in text.split('\n')]
    skus = []

    # Find start of SKU table
    start = None
    for i, line in enumerate(lines):
        if 'SKU ID' in line and 'Description' in line:
            start = i + 1
            break
    if start is None:
        return skus

    # Skip the 'QTY' header line if present
    if start < len(lines) and lines[start].strip() == 'QTY':
        start += 1

    # Collect table lines until AWB/FMP barcode line (end of label section)
    table_lines = []
    for line in lines[start:]:
        if re.match(r'^(FMP[A-Z0-9]|FMPP|AWB|Tax Invoice)', line):
            break
        table_lines.append(line)

    # Split into per-row chunks using standalone row-number lines as boundaries
    # A row number line is a bare integer (1, 2, 3...) NOT a qty-looking line
    # We detect it as: digit(s) only, and it appears before any '|' in the chunk
    row_chunks = []
    current = []
    for line in table_lines:
        if re.match(r'^\d+$', line) and not current:
            # This is the row number starting a new SKU entry
            current = [line]
        elif re.match(r'^\d+$', line) and current:
            # Could be qty (end of current entry) or next row number
            # If current already has a '|' containing line, this is qty → close chunk
            chunk_text = ' '.join(current)
            if '|' in chunk_text:
                current.append(line)  # qty line
                row_chunks.append(current)
                current = []
            else:
                # No | yet — ambiguous, treat as qty and close
                current.append(line)
                row_chunks.append(current)
                current = []
        else:
            if current:
                current.append(line)
    if current:
        row_chunks.append(current)

    for chunk in row_chunks:
        if not chunk:
            continue
        # Join all lines, find SKU (part before first |) and qty (last standalone int)
        full = ' '.join(chunk)

        # Remove leading row number
        full = re.sub(r'^\d+\s*', '', full, count=1)

        # Remove optional "N QTY - " prefix (e.g. "4 QTY - ")
        full = re.sub(r'^\d+\s*QTY\s*-\s*', '', full, flags=re.IGNORECASE)

        # Extract SKU name: everything before the first ' | '
        pipe_match = re.search(r'\s*\|\s*', full)
        if pipe_match:
            sku_name = full[:pipe_match.start()].strip()
        else:
            sku_name = full.strip()

        # Extract qty: last standalone integer in the chunk
        all_ints = re.findall(r'(?<!\S)(\d+)(?!\S)', ' '.join(chunk))
        qty = int(all_ints[-1]) if all_ints else 1

        if sku_name and sku_name.lower() not in ('', 'qty'):
            skus.append({'sku': sku_name, 'qty': qty})

    return skus

def load_sku_master(xlsx_bytes):
    """
    Parse xlsx (multi-sheet) into:
      { SHEET_NAME_UPPER: { sku: {product, pack_size, pack_raw} } }
    Each sheet = one seller account. Sheet name matched against detected
    account name from labels via get_account_master().
    """
    import openpyxl
    master = {}
    wb = openpyxl.load_workbook(io.BytesIO(xlsx_bytes), data_only=True)
    for sheet in wb.worksheets:
        account_key = sheet.title.strip().upper()
        rows = list(sheet.iter_rows(values_only=True))
        if not rows:
            continue
        header = None
        data_start = 0
        for i, row in enumerate(rows):
            norm = [str(c).strip().lower() if c else '' for c in row]
            if any(x in norm for x in ['sku', 'sku id', 'skuid']):
                header = norm
                data_start = i + 1
                break
        if not header:
            continue
        def col(names, start_after=None):
            # Exact match first
            for n in names:
                for i, h in enumerate(header):
                    if start_after is not None and i <= start_after:
                        continue
                    if h == n:
                        return i
            # Prefix match (e.g. 'productname 1' matches 'productname')
            for n in names:
                for i, h in enumerate(header):
                    if start_after is not None and i <= start_after:
                        continue
                    if h.startswith(n):
                        return i
            return None
        sku_col   = col(['sku', 'sku id', 'skuid'])
        prod1_col = col(['productname 1', 'productname', 'product name', 'product'])
        pack1_col = col(['packsize', 'pack size', 'pack'])
        # ProductName 2 and its PackSize must come AFTER prod1_col in the header
        prod2_col = col(['productname 2', 'productname'], start_after=prod1_col) if prod1_col is not None else None
        pack2_col = col(['packsize', 'pack size', 'pack'], start_after=pack1_col) if pack1_col is not None else None
        if sku_col is None:
            continue
        account_skus = {}
        for row in rows[data_start:]:
            sku      = str(row[sku_col]).strip()    if row[sku_col]                              else ''
            product  = str(row[prod1_col]).strip()  if prod1_col is not None and row[prod1_col] else ''
            pack_raw = str(row[pack1_col]).strip()  if pack1_col is not None and row[pack1_col] else '0'
            prod2    = str(row[prod2_col]).strip()  if prod2_col is not None and row[prod2_col] else ''
            pack2_raw= str(row[pack2_col]).strip()  if pack2_col is not None and row[pack2_col] else '0'
            if sku and sku.lower() not in ('none', ''):
                try:
                    pack_num = int(float(pack_raw)) if pack_raw else 0
                except:
                    pack_num = 0
                try:
                    pack2_num = int(float(pack2_raw)) if pack2_raw else 0
                except:
                    pack2_num = 0
                entry = {'product': product, 'pack_size': pack_num, 'pack_raw': pack_raw,
                         'product2': prod2, 'pack_size2': pack2_num}
                account_skus[sku] = entry
        master[account_key] = account_skus
    return master


def get_account_master(master, account_name):
    """
    Fuzzy-match detected account name against xlsx sheet names.
    e.g. detected "REFRESHWAVE" matches sheet "Refreshwave".
    Returns the SKU dict for that account, or empty dict if no match.
    """
    account_upper = account_name.upper()
    if account_upper in master:
        return master[account_upper]
    for sheet_key in master:
        if sheet_key in account_upper or account_upper in sheet_key:
            return master[sheet_key]
    return {}

def crop_page_top_half(page):
    """Crop PDF page to top half (label only, removes invoice)."""
    mb = page.mediabox
    mid_y = (mb.top + mb.bottom) / 2
    page.mediabox.bottom = mid_y
    page.cropbox.bottom = mid_y
    return page

def is_mixed_order(skus_on_page, master):
    """
    Returns True if this label is a mixed order:
    - Multiple SKUs on one label regardless of whether same/different product
    - Or 1 SKU but qty > 1 with different tracking (handled at merge level)
    """
    if len(skus_on_page) > 1:
        return True
    return False

def classify_pages(pages_data, master):
    """
    pages_data: list of {page_idx, skus: [{sku, qty}], text}
    Returns: (normal_pages, dual_pages, mixed_pages, unknown_pages)
    - normal : single SKU, single product
    - dual   : single SKU, but master says it contains 2 products
    - mixed  : multiple SKU entries on one label
    - unknown: SKU not in master
    """
    normal = []
    dual = []
    mixed = []
    unknown = []

    for pd in pages_data:
        skus = pd['skus']

        if not skus:
            unknown.append(pd)
            continue

        # Multiple SKU lines on label
        if len(skus) > 1:
            # Check if all SKU lines resolve to the same product
            resolved_products = set()
            total_qty = 0
            all_known = True
            for s in skus:
                info = master.get(s['sku'])
                if info and info['product']:
                    resolved_products.add((info['product'], info['pack_size']))
                    total_qty += s['qty']
                else:
                    all_known = False
                    break
            if all_known and len(resolved_products) == 1:
                # All lines are the same product — treat as normal order
                # Effective pack size = base pack_size × total number of units
                product, pack_size = list(resolved_products)[0]
                pd['primary_product'] = product
                pd['pack_size'] = pack_size * total_qty  # e.g. Pack 1 × 2 units = Pack 2
                pd['effective_qty'] = total_qty
                normal.append(pd)
            else:
                mixed.append(pd)
            continue

        # Single SKU — look it up
        sku_name = skus[0]['sku']
        info = master.get(sku_name)
        if not info:
            pd['primary_product'] = sku_name
            pd['pack_size'] = 0
            unknown.append(pd)
            continue

        pd['primary_product'] = info['product']
        pd['pack_size']        = info['pack_size']

        # Check if this SKU is a dual-product bundle
        if info.get('product2'):
            pd['product2']   = info['product2']
            pd['pack_size2'] = info['pack_size2']
            dual.append(pd)
        else:
            normal.append(pd)

    return normal, dual, mixed, unknown

def sort_normal(pages):
    """
    Sort normal pages to match summary order:
    - Products ordered by total label count desc
    - Within each product, pack_size desc
    """
    from collections import defaultdict
    # Count total labels per product
    prod_counts = defaultdict(int)
    for p in pages:
        prod_counts[p.get('primary_product', '')] += 1
    return sorted(pages, key=lambda p: (
        -prod_counts[p.get('primary_product', '')],   # product count desc
        p.get('primary_product', '').lower(),          # then alpha (tiebreak)
        -p.get('pack_size', 0)                         # then pack size desc
    ))

def build_sorted_pdf(all_page_indices, reader, output_path, crop=True):
    """Build PDF from page indices, optionally cropping to top half."""
    writer = PdfWriter()
    for idx in all_page_indices:
        page = reader.pages[idx]
        if crop:
            page = crop_page_top_half(page)
        writer.add_page(page)
    with open(output_path, 'wb') as f:
        writer.write(f)

def build_summary_pdf(account_name, normal_pages, dual_pages, mixed_pages, unknown_pages, master, output_path):
    """Build summary PDF table."""
    # Count by product+packsize for normal pages
    product_counts = defaultdict(int)
    for p in normal_pages:
        key = (p.get('primary_product',''), p.get('pack_size', 0))
        product_counts[key] += 1

    # Mixed counts
    mixed_count = len(mixed_pages)
    unknown_count = len(unknown_pages)

    doc = SimpleDocTemplate(output_path, pagesize=A4,
        leftMargin=15*mm, rightMargin=15*mm, topMargin=15*mm, bottomMargin=15*mm)
    styles = getSampleStyleSheet()
    story = []

    story.append(Paragraph(f"Label Sort Summary — {account_name}", styles['Title']))
    story.append(Spacer(1, 4*mm))

    dual_count = len(dual_pages)
    total = len(normal_pages) + dual_count + mixed_count + unknown_count
    story.append(Paragraph(
        f"Total labels: {total}  |  Single-product: {len(normal_pages)}  |  Dual-product bundles: {dual_count}  |  Mixed: {mixed_count}  |  Unidentified: {unknown_count}",
        styles['Normal']
    ))
    story.append(Spacer(1, 6*mm))

    # Table data
    data = [["#", "Product", "Pack Size", "Labels"]]

    # Sorted product rows
    # Re-sort by count desc within same product
    from collections import OrderedDict
    # Group by product, sort pack desc, then by count
    prod_group = defaultdict(list)
    for (prod, pack), cnt in product_counts.items():
        prod_group[prod].append((pack, cnt))

    # Sort products by total count desc
    prod_totals = {p: sum(c for _, c in items) for p, items in prod_group.items()}
    row_num = 1
    for prod in sorted(prod_group, key=lambda p: -prod_totals[p]):
        for pack, cnt in sorted(prod_group[prod], key=lambda x: -x[0]):
            pack_label = f"Pack {pack}" if pack else "—"
            data.append([row_num, prod, pack_label, cnt])
            row_num += 1

    # Dual-product bundle rows
    dual_counts = defaultdict(int)
    dual_labels = {}  # key -> display string
    for p in dual_pages:
        p1 = p.get('primary_product', '')
        ps1 = p.get('pack_size', 0)
        p2 = p.get('product2', '')
        ps2 = p.get('pack_size2', 0)
        key = (p1, ps1, p2, ps2)
        dual_counts[key] += 1
        dual_labels[key] = f"{p1} (Pack {ps1}) + {p2} (Pack {ps2})"
    for key, cnt in sorted(dual_counts.items(), key=lambda x: -x[1]):
        data.append([row_num, f"📦 {dual_labels[key]}", "Bundle", cnt])
        row_num += 1

    # Unknown rows
    unknown_skus = defaultdict(int)
    for p in unknown_pages:
        sku = p['skus'][0]['sku'] if p['skus'] else 'Unknown'
        unknown_skus[sku] += 1
    for sku, cnt in sorted(unknown_skus.items(), key=lambda x: -x[1]):
        data.append([row_num, f"❓ {sku}", "—", cnt])
        row_num += 1

    table = Table(data, colWidths=[12*mm, 110*mm, 28*mm, 20*mm])
    style = TableStyle([
        ('BACKGROUND', (0,0), (-1,0), colors.HexColor('#2874f0')),
        ('TEXTCOLOR', (0,0), (-1,0), colors.white),
        ('FONTNAME', (0,0), (-1,0), 'Helvetica-Bold'),
        ('FONTSIZE', (0,0), (-1,0), 10),
        ('ALIGN', (0,0), (-1,-1), 'LEFT'),
        ('ALIGN', (3,0), (3,-1), 'CENTER'),
        ('FONTSIZE', (0,1), (-1,-1), 9),
        ('ROWBACKGROUNDS', (0,1), (-1,-1), [colors.white, colors.HexColor('#f5f5f5')]),
        ('GRID', (0,0), (-1,-1), 0.4, colors.HexColor('#cccccc')),
        ('TOPPADDING', (0,0), (-1,-1), 4),
        ('BOTTOMPADDING', (0,0), (-1,-1), 4),
        ('LEFTPADDING', (0,0), (-1,-1), 6),
    ])

    # Highlight top products (count >= 5)
    for i, row in enumerate(data[1:], 1):
        if isinstance(row[3], int) and row[3] >= 5 and not str(row[1]).startswith('❓'):
            style.add('BACKGROUND', (0,i), (-1,i), colors.HexColor('#d5e8d4'))
            style.add('FONTNAME', (0,i), (-1,i), 'Helvetica-Bold')
        if str(row[1]).startswith('📦'):
            style.add('BACKGROUND', (0,i), (-1,i), colors.HexColor('#e8f4fd'))
            style.add('FONTNAME', (0,i), (-1,i), 'Helvetica-Bold')
        if str(row[1]).startswith('❓'):
            style.add('BACKGROUND', (0,i), (-1,i), colors.HexColor('#f8d7da'))

    table.setStyle(style)
    story.append(table)

    # ── Mixed Orders Detail Section ──
    if mixed_pages:
        story.append(Spacer(1, 8*mm))
        story.append(Paragraph("⚡ Mixed Orders Detail", styles['Heading2']))
        story.append(Spacer(1, 3*mm))
        story.append(Paragraph(
            "Each row below is one label. Pack the items listed together in one shipment.",
            styles['Normal']
        ))
        story.append(Spacer(1, 4*mm))

        mixed_data = [["#", "Product", "Qty"]]
        for idx, mp in enumerate(mixed_pages, 1):
            skus = mp.get('skus', [])
            # Consolidate duplicate SKUs: sum quantities, show product name
            consolidated = {}  # sku -> {label, qty}
            for s in skus:
                sku_key = s['sku']
                info = master.get(sku_key)
                if info and info['product']:
                    display = f"{info['product']} (Pack {info['pack_size']})"
                else:
                    display = sku_key
                if sku_key in consolidated:
                    consolidated[sku_key]['qty'] += s['qty']
                else:
                    consolidated[sku_key] = {'label': display, 'qty': s['qty']}
            sku_lines = [v['label'] for v in consolidated.values()]
            qty_lines = [str(v['qty']) for v in consolidated.values()]
            mixed_data.append([idx, "\n".join(sku_lines), "\n".join(qty_lines)])

        mixed_table = Table(mixed_data, colWidths=[12*mm, 138*mm, 20*mm])
        mixed_style = TableStyle([
            ('BACKGROUND', (0,0), (-1,0), colors.HexColor('#e67e22')),
            ('TEXTCOLOR', (0,0), (-1,0), colors.white),
            ('FONTNAME', (0,0), (-1,0), 'Helvetica-Bold'),
            ('FONTSIZE', (0,0), (-1,0), 10),
            ('ALIGN', (0,0), (-1,-1), 'LEFT'),
            ('ALIGN', (2,0), (2,-1), 'CENTER'),
            ('FONTSIZE', (0,1), (-1,-1), 8),
            ('ROWBACKGROUNDS', (0,1), (-1,-1), [colors.HexColor('#fffbf0'), colors.HexColor('#fff3cd')]),
            ('GRID', (0,0), (-1,-1), 0.4, colors.HexColor('#cccccc')),
            ('TOPPADDING', (0,0), (-1,-1), 5),
            ('BOTTOMPADDING', (0,0), (-1,-1), 5),
            ('LEFTPADDING', (0,0), (-1,-1), 6),
            ('VALIGN', (0,0), (-1,-1), 'TOP'),
        ])
        mixed_table.setStyle(mixed_style)
        story.append(mixed_table)

    doc.build(story)


ACCOUNT_ORDER = ['REFRESHWAVE', 'EONSPARK', 'HELLOHI', 'CUTEST CLUB']

def build_consolidated_pdf(all_account_data, output_path):
    """
    Build a single consolidated sorted-labels PDF across all accounts.

    all_account_data: {account: {'normal': [...], 'dual': [...], 'mixed': [...], 'unknown': [...]}}

    Sort order:
      1. Product group total (sum of ALL pack sizes across ALL accounts) DESC
      2. Within product: pack size DESC
      3. Within product+pack: fixed account order (ACCOUNT_ORDER)
    """
    # ── Gather all (product, pack_size) combinations and compute totals ────────
    # product_total: {product_name: total_label_count_across_all_packs_and_accounts}
    # pack_data: {(product, pack_size): {account: [page_dicts]}}
    product_total = defaultdict(int)
    pack_data     = defaultdict(lambda: defaultdict(list))  # (prod,pack) -> {acct: [pages]}

    for account, buckets in all_account_data.items():
        for page in buckets['normal']:
            prod = page.get('primary_product', '')
            pack = page.get('pack_size', 0)
            product_total[prod] += 1
            pack_data[(prod, pack)][account].append(page)
        for page in buckets['dual']:
            prod = page.get('primary_product', '')
            pack = page.get('pack_size', 0)
            product_total[prod] += 1
            pack_data[(prod, pack)][account].append(page)

    # ── Build ordered list of pages ────────────────────────────────────────────
    ordered_pages = []

    # Sort products by total DESC, then alpha for tiebreak
    sorted_products = sorted(
        set(p for p, _ in pack_data.keys()),
        key=lambda p: (-product_total[p], p.lower())
    )

    for prod in sorted_products:
        # Get all pack sizes for this product, sort DESC
        packs = sorted(
            set(pack for (p, pack) in pack_data.keys() if p == prod),
            reverse=True
        )
        for pack in packs:
            acct_map = pack_data[(prod, pack)]
            # Within each product+pack, emit pages in fixed account order
            for account in ACCOUNT_ORDER:
                for page in acct_map.get(account, []):
                    ordered_pages.append(page)
            # Any account not in ACCOUNT_ORDER (unknown accounts) appended last
            for account, pages in acct_map.items():
                if account not in ACCOUNT_ORDER:
                    ordered_pages.extend(pages)

    # Append unknown and mixed from all accounts at the end
    for account in ACCOUNT_ORDER:
        buckets = all_account_data.get(account, {})
        ordered_pages.extend(buckets.get('unknown', []))
    for account in ACCOUNT_ORDER:
        buckets = all_account_data.get(account, {})
        ordered_pages.extend(buckets.get('mixed', []))

    # ── Write PDF ──────────────────────────────────────────────────────────────
    pages_by_pdf = defaultdict(list)
    for pos, pd_item in enumerate(ordered_pages):
        pages_by_pdf[pd_item['orig_path']].append((pos, pd_item['orig_idx']))

    page_slots = [None] * len(ordered_pages)
    open_readers = {}
    for pdf_src, idx_pairs in pages_by_pdf.items():
        reader = PdfReader(pdf_src)
        open_readers[pdf_src] = reader
        for pos, page_idx in idx_pairs:
            page_slots[pos] = reader.pages[page_idx]

    writer = PdfWriter()
    for page in page_slots:
        if page is not None:
            writer.add_page(page)
    with open(output_path, 'wb') as f:
        writer.write(f)

    del writer, page_slots, open_readers
    gc.collect()


def build_consolidated_summary_pdf(all_account_data, output_path):
    """
    Build consolidated summary PDF with a per-account breakdown table.

    Columns: # | Product | Pack Size | Refreshwave | Eonspark | Hellohi | Cutest Club | Total
    Rows sorted by product-level total DESC, then pack size DESC within product.
    """
    # Gather counts per (product, pack) per account
    pack_counts = defaultdict(lambda: defaultdict(int))  # (prod,pack) -> {account: count}
    product_total = defaultdict(int)

    for account, buckets in all_account_data.items():
        for page in buckets['normal'] + buckets['dual']:
            prod = page.get('primary_product', '')
            pack = page.get('pack_size', 0)
            pack_counts[(prod, pack)][account] += 1
            product_total[prod] += 1

    # Mixed / unknown totals
    mixed_total   = sum(len(b.get('mixed',   [])) for b in all_account_data.values())
    unknown_total = sum(len(b.get('unknown', [])) for b in all_account_data.values())
    grand_total   = sum(product_total.values()) + mixed_total + unknown_total

    doc = SimpleDocTemplate(output_path, pagesize=A4,
        leftMargin=10*mm, rightMargin=10*mm, topMargin=15*mm, bottomMargin=15*mm)
    styles = getSampleStyleSheet()
    story  = []

    story.append(Paragraph('Consolidated Label Sort Summary — All Accounts', styles['Title']))
    story.append(Spacer(1, 3*mm))
    timestamp = datetime.datetime.now(tz=IST).strftime('%d %b %Y, %H:%M IST')
    story.append(Paragraph(
        f'Generated: {timestamp} &nbsp;|&nbsp; '
        f'Total labels: <b>{grand_total}</b> &nbsp;|&nbsp; '
        f'Mixed: <b>{mixed_total}</b> &nbsp;|&nbsp; '
        f'Unidentified: <b>{unknown_total}</b>',
        styles['Normal']
    ))
    story.append(Spacer(1, 6*mm))

    # Table header
    acct_labels = ['RW', 'ES', 'HH', 'CC']  # short column headers
    header_row  = ['#', 'Product', 'Pack', ] + acct_labels + ['Total']
    data = [header_row]

    # Sort products by total DESC
    sorted_products = sorted(
        set(p for p, _ in pack_counts.keys()),
        key=lambda p: (-product_total[p], p.lower())
    )

    row_num = 1
    for prod in sorted_products:
        packs = sorted(
            set(pack for (p, pack) in pack_counts.keys() if p == prod),
            reverse=True
        )
        for pack in packs:
            acct_map  = pack_counts[(prod, pack)]
            row_total = sum(acct_map.values())
            pack_label = f'Pack {pack}' if pack else '—'
            row = [row_num, prod, pack_label]
            for account in ACCOUNT_ORDER:
                cnt = acct_map.get(account, 0)
                row.append(cnt if cnt else '—')
            row.append(row_total)
            data.append(row)
            row_num += 1

    # Mixed / unknown — summary count rows in main table
    if mixed_total:
        data.append([row_num, '⚡ Mixed Orders', '—', '—', '—', '—', '—', mixed_total])
        row_num += 1
    if unknown_total:
        data.append([row_num, '❓ Unidentified', '—', '—', '—', '—', '—', unknown_total])

    col_widths = [10*mm, 75*mm, 18*mm, 18*mm, 18*mm, 18*mm, 18*mm, 18*mm]
    table = Table(data, colWidths=col_widths)

    style = TableStyle([
        ('BACKGROUND',   (0,0), (-1,0),  colors.HexColor('#1a237e')),
        ('TEXTCOLOR',    (0,0), (-1,0),  colors.white),
        ('FONTNAME',     (0,0), (-1,0),  'Helvetica-Bold'),
        ('FONTSIZE',     (0,0), (-1,0),  9),
        ('ALIGN',        (0,0), (-1,-1), 'CENTER'),
        ('ALIGN',        (1,0), (1,-1),  'LEFT'),
        ('FONTSIZE',     (0,1), (-1,-1), 8),
        ('ROWBACKGROUNDS',(0,1),(-1,-1), [colors.white, colors.HexColor('#f0f4ff')]),
        ('GRID',         (0,0), (-1,-1), 0.4, colors.HexColor('#bbbbbb')),
        ('TOPPADDING',   (0,0), (-1,-1), 4),
        ('BOTTOMPADDING',(0,0), (-1,-1), 4),
        ('LEFTPADDING',  (0,0), (-1,-1), 4),
        ('FONTNAME',     (-1,1),(-1,-1), 'Helvetica-Bold'),
        ('TEXTCOLOR',    (-1,1),(-1,-1), colors.HexColor('#1a237e')),
    ])
    for i, row in enumerate(data[1:], 1):
        total_val = row[-1]
        if isinstance(total_val, int) and total_val >= 10:
            style.add('BACKGROUND', (0,i), (-1,i), colors.HexColor('#e8eaf6'))
            style.add('FONTNAME',   (0,i), (-1,i), 'Helvetica-Bold')
    table.setStyle(style)
    story.append(table)

    # Legend
    story.append(Spacer(1, 5*mm))
    story.append(Paragraph(
        '<b>Columns:</b> RW = Refreshwave &nbsp;|&nbsp; ES = Eonspark &nbsp;|&nbsp; '
        'HH = Hellohi &nbsp;|&nbsp; CC = Cutest Club',
        styles['Normal']
    ))

    # ── Mixed Orders Detail (with Account column) ─────────────────────────────
    # Collect all mixed pages across accounts in fixed account order
    all_mixed = []
    for account in ACCOUNT_ORDER:
        for page in all_account_data.get(account, {}).get('mixed', []):
            all_mixed.append((account, page))
    # Also any unknown accounts
    for account, buckets in all_account_data.items():
        if account not in ACCOUNT_ORDER:
            for page in buckets.get('mixed', []):
                all_mixed.append((account, page))

    if all_mixed:
        story.append(Spacer(1, 8*mm))
        story.append(Paragraph('⚡ Mixed Orders Detail', styles['Heading2']))
        story.append(Spacer(1, 3*mm))
        story.append(Paragraph(
            'Each row below is one label. Pack the items listed together in one shipment.',
            styles['Normal']
        ))
        story.append(Spacer(1, 4*mm))

        # Build per-account master lookup for display names
        full_master = {}
        if os.path.exists(MASTER_SKU_PATH):
            with open(MASTER_SKU_PATH, 'rb') as _f:
                full_master = load_sku_master(_f.read())

        mixed_data = [['#', 'Account', 'Product', 'Qty']]
        for idx, (account, mp) in enumerate(all_mixed, 1):
            acct_master = get_account_master(full_master, account)
            skus = mp.get('skus', [])
            consolidated_skus = {}
            for s in skus:
                info = acct_master.get(s['sku'])
                display = f"{info['product']} (Pack {info['pack_size']})" if info and info['product'] else s['sku']
                if s['sku'] in consolidated_skus:
                    consolidated_skus[s['sku']]['qty'] += s['qty']
                else:
                    consolidated_skus[s['sku']] = {'label': display, 'qty': s['qty']}
            sku_lines = [v['label'] for v in consolidated_skus.values()]
            qty_lines  = [str(v['qty'])  for v in consolidated_skus.values()]
            mixed_data.append([idx, account, '\n'.join(sku_lines), '\n'.join(qty_lines)])

        mixed_table = Table(mixed_data, colWidths=[10*mm, 32*mm, 106*mm, 17*mm])
        mixed_style = TableStyle([
            ('BACKGROUND',    (0,0), (-1,0),  colors.HexColor('#e67e22')),
            ('TEXTCOLOR',     (0,0), (-1,0),  colors.white),
            ('FONTNAME',      (0,0), (-1,0),  'Helvetica-Bold'),
            ('FONTSIZE',      (0,0), (-1,0),  9),
            ('ALIGN',         (0,0), (-1,-1), 'LEFT'),
            ('ALIGN',         (3,0), (3,-1),  'CENTER'),
            ('FONTSIZE',      (0,1), (-1,-1), 8),
            ('ROWBACKGROUNDS',(0,1), (-1,-1), [colors.HexColor('#fffbf0'), colors.HexColor('#fff3cd')]),
            ('GRID',          (0,0), (-1,-1), 0.4, colors.HexColor('#cccccc')),
            ('TOPPADDING',    (0,0), (-1,-1), 5),
            ('BOTTOMPADDING', (0,0), (-1,-1), 5),
            ('LEFTPADDING',   (0,0), (-1,-1), 6),
            ('VALIGN',        (0,0), (-1,-1), 'TOP'),
        ])
        mixed_table.setStyle(mixed_style)
        story.append(mixed_table)

    # ── Unidentified Detail (with Account column) ─────────────────────────────
    all_unknown = []
    for account in ACCOUNT_ORDER:
        for page in all_account_data.get(account, {}).get('unknown', []):
            all_unknown.append((account, page))
    for account, buckets in all_account_data.items():
        if account not in ACCOUNT_ORDER:
            for page in buckets.get('unknown', []):
                all_unknown.append((account, page))

    if all_unknown:
        story.append(Spacer(1, 8*mm))
        story.append(Paragraph('❓ Unidentified SKUs Detail', styles['Heading2']))
        story.append(Spacer(1, 3*mm))
        story.append(Paragraph(
            'These labels could not be matched to the Master SKU file. Add them to the SKU editor to resolve.',
            styles['Normal']
        ))
        story.append(Spacer(1, 4*mm))

        # Group by (account, sku) for a cleaner count table
        unknown_counts = defaultdict(int)   # (account, sku) -> count
        for account, page in all_unknown:
            sku = page['skus'][0]['sku'] if page.get('skus') else 'Unknown'
            unknown_counts[(account, sku)] += 1

        unk_data = [['#', 'Account', 'SKU', 'Labels']]
        for i, ((account, sku), cnt) in enumerate(
            sorted(unknown_counts.items(), key=lambda x: (
                ACCOUNT_ORDER.index(x[0][0]) if x[0][0] in ACCOUNT_ORDER else 99,
                -x[1]
            )), 1
        ):
            unk_data.append([i, account, sku, cnt])

        unk_table = Table(unk_data, colWidths=[10*mm, 32*mm, 117*mm, 16*mm])
        unk_style = TableStyle([
            ('BACKGROUND',    (0,0), (-1,0),  colors.HexColor('#c0392b')),
            ('TEXTCOLOR',     (0,0), (-1,0),  colors.white),
            ('FONTNAME',      (0,0), (-1,0),  'Helvetica-Bold'),
            ('FONTSIZE',      (0,0), (-1,0),  9),
            ('ALIGN',         (0,0), (-1,-1), 'LEFT'),
            ('ALIGN',         (3,0), (3,-1),  'CENTER'),
            ('FONTSIZE',      (0,1), (-1,-1), 8),
            ('ROWBACKGROUNDS',(0,1), (-1,-1), [colors.HexColor('#fdf2f2'), colors.HexColor('#f8d7da')]),
            ('GRID',          (0,0), (-1,-1), 0.4, colors.HexColor('#cccccc')),
            ('TOPPADDING',    (0,0), (-1,-1), 4),
            ('BOTTOMPADDING', (0,0), (-1,-1), 4),
            ('LEFTPADDING',   (0,0), (-1,-1), 6),
        ])
        unk_table.setStyle(unk_style)
        story.append(unk_table)

    doc.build(story)


# ─────────────────────────────────────────────
# SALES ANALYTICS  helpers
# ─────────────────────────────────────────────

SALES_ACCOUNTS   = ['REFRESHWAVE', 'EONSPARK', 'HELLOHI', 'CUTEST CLUB']
SALES_DATA_DIR   = os.path.join(_data_dir, 'sales_data')
os.makedirs(SALES_DATA_DIR, exist_ok=True)
SALES_TTL_DAYS   = 60

REASON_MAP = {
    'order_cancelled':             'Buyer Cancelled',
    'ORC_validated with customer': 'ORC / CS Resolved',
    'shield_cancellation':         'Shield Cancel',
    'MISSHIPMENT':                 'Misshipment',
    'Attempts_Exhausted':          'Delivery Failed',
    'MISSING_ITEM':                'Missing Item',
    'DAMAGED_PRODUCT':             'Damaged Product',
    'QUALITY_ISSUE':               'Quality Issue',
    'Shipment_EOB_Ageing':         'Ageing / EOB',
    'DEFECTIVE_PRODUCT':           'Defective Product',
    'DAMAGED_SHIPMENT':            'Damaged Shipment',
    'not_serviceable':             'Not Serviceable',
    'Attempts_Exhausted':          'Delivery Failed',
}

def _sales_path(account):
    safe = re.sub(r'[^A-Za-z0-9_]', '_', account.upper())
    return os.path.join(SALES_DATA_DIR, f'sales_{safe}.json')

def _load_sales_store(account):
    """Load stored rows dict {date_str: [row, ...]} for an account."""
    p = _sales_path(account)
    if not os.path.exists(p):
        return {}
    try:
        with open(p) as f:
            return json.load(f)
    except Exception:
        return {}

def _save_sales_store(account, store):
    p  = _sales_path(account)
    tmp = p + '.tmp'
    with open(tmp, 'w') as f:
        json.dump(store, f)
    os.replace(tmp, p)

def _prune_old_dates(store):
    """Remove dates older than SALES_TTL_DAYS from today."""
    cutoff = (datetime.datetime.now(tz=IST) - datetime.timedelta(days=SALES_TTL_DAYS)).strftime('%Y-%m-%d')
    return {d: rows for d, rows in store.items() if d >= cutoff}

def _extract_product(sku):
    s = re.sub(r'\s*(Pack\s*\d+\w*|PCK\d*|\d+\s*PCK)\s*$', '', sku, flags=re.IGNORECASE).strip()
    s = re.sub(r'\s+(ES|RW|CC|HH)\s*$', '', s, flags=re.IGNORECASE).strip()
    return s or sku


def _fix_next_url(raw):
    """Normalise Flipkart's nextPageUrl which is sometimes a relative path."""
    if not raw:
        return None
    if raw.startswith('http'):
        return raw
    if raw.startswith('/sellers'):
        return f'{FK_API_BASE}{raw}'
    if raw.startswith('/'):
        return f'{FK_API_BASE}/sellers{raw}'
    return f'{FK_API_BASE}/sellers/{raw}'

def _df_to_store_rows(df):
    """Convert a filtered DataFrame to a {date_str: [row,...]} dict."""
    import pandas as pd
    store = defaultdict(list)
    for _, r in df.iterrows():
        d = str(r['date_str'])
        store[d].append({
            'sku':        r.get('sku_clean',''),
            'product':    r.get('product',''),
            'qty':        int(r.get('quantity', 1)),
            'status':     str(r.get('order_item_status','')),
            'ret_reason': str(r.get('return_reason','')) if str(r.get('return_reason','')) != 'nan' else '',
            'ret_sub':    str(r.get('return_sub_reason','')) if str(r.get('return_sub_reason','')) != 'nan' else '',
            'disp_breach':str(r.get('dispatch_sla_breached','')),
            'dlv_breach': str(r.get('delivery_sla_breached','')),
            'revenue':    float(r['selling_price']) * int(r.get('quantity', 1))
                          if 'selling_price' in df.columns and not pd.isna(r.get('selling_price'))
                          else 0.0,
        })
    return dict(store)


# ─────────────────────────────────────────────
# FLIPKART API — SALES SYNC HELPERS
# ─────────────────────────────────────────────

def _fk_compute_sla_breach(dispatch_by, dispatched_on, deliver_by, delivered_on):
    """Derive SLA breach flags from raw date strings. Returns ('Y'|'N'|'', 'Y'|'N'|'')"""
    def _parse(s):
        if not s: return None
        for fmt in ('%Y-%m-%dT%H:%M:%S', '%Y-%m-%d %H:%M:%S', '%Y-%m-%d'):
            try: return datetime.datetime.strptime(str(s)[:19], fmt)
            except Exception: pass
        return None
    db  = _parse(dispatch_by);   don  = _parse(dispatched_on)
    dlb = _parse(deliver_by);    dlon = _parse(delivered_on)
    disp_breach = ('Y' if don > db else 'N') if db and don else ''
    dlv_breach  = ('Y' if dlon > dlb else 'N') if dlb and dlon else ''
    return disp_breach, dlv_breach


def _fk_item_to_store_row(item, product_resolver):
    """Convert one orderItem dict from Flipkart API into our store row format."""
    sku_raw   = item.get('sku', '')
    sku_clean = re.sub(r'^"""SKU:|"""$', '', sku_raw).strip().strip('"')
    product   = product_resolver(sku_clean)
    qty       = int(item.get('quantity', 1))
    status    = item.get('status', '')
    price_comp = item.get('priceComponents', {}) or {}
    unit_price = float(price_comp.get('sellingPrice') or price_comp.get('customerPrice') or 0)
    revenue    = unit_price * qty
    ret_reason = (item.get('cancellationReason', '') or '').lower()
    ret_sub    = item.get('cancellationSubReason', '') or ''
    disp_breach, dlv_breach = _fk_compute_sla_breach(
        item.get('dispatchByDate') or item.get('dispatch_by_date') or item.get('__dispatchByDate'),
        item.get('dispatchedDate') or item.get('dispatched_date') or item.get('__dispatchedDate'),
        item.get('deliverByDate')  or item.get('deliver_by_date') or item.get('__deliverByDate'),
        item.get('deliveryDate')   or item.get('order_delivery_date') or item.get('__deliveryDate'),
    )
    order_date = item.get('orderDate', '') or item.get('order_date', '')
    # Handle Unix ms timestamps (13-digit numbers)
    if isinstance(order_date, (int, float)) or (isinstance(order_date, str) and str(order_date).isdigit() and len(str(order_date)) > 10):
        date_str = datetime.datetime.fromtimestamp(int(order_date)/1000, tz=IST).strftime('%Y-%m-%d')
    else:
        date_str = str(order_date)[:10] if order_date else ''
    return date_str, {
        'order_item_id': item.get('orderItemId', ''),   # for deduplication on merge
        'sku': sku_clean, 'product': product, 'qty': qty, 'status': status,
        'ret_reason': ret_reason, 'ret_sub': ret_sub,
        'disp_breach': disp_breach, 'dlv_breach': dlv_breach, 'revenue': revenue,
    }

def _is_genuine_return(row, valid_reasons):
    """A RETURNED row is a genuine return only if its reason is in valid_reasons.
    Otherwise it's treated as a cancellation (e.g. order_cancelled, shield_cancellation)."""
    if row.get('status') != 'RETURNED':
        return False
    reason = (row.get('ret_reason') or '').strip().lower()
    return reason in valid_reasons

def _compute_analytics(store):
    """Compute KPIs + chart data from a {date_str: [row,...]} store dict."""
    # Filter out internal __ keys before processing
    store = {k: v for k, v in store.items() if not k.startswith('__')}

    ACTIVE    = {'DELIVERED','READY_TO_SHIP','APPROVED','APPROVAL_HOLD','SHIPPED','READY_TO_DISPATCH','PACKED','PACKING_IN_PROGRESS'}
    REVENUE_STATES = {'DELIVERED','READY_TO_SHIP','APPROVED','APPROVAL_HOLD','SHIPPED','READY_TO_DISPATCH','PACKED','PACKING_IN_PROGRESS'}  # all active states
    RETURNED  = {'RETURNED', 'RETURN_REQUESTED'}
    CANCELLED = {'CANCELLED','RETURN_REQUESTED','REJECTED'}
    # Only these return reasons count as genuine returns; all others → cancellation
    # For API-sourced data where ret_reason is empty, treat all RETURNED status as genuine
    VALID_RETURN_REASONS = {
        'orc_validated with customer',
        'quality_issue',
        'missing_item',
        'customer rejection',
        '',  # API data often has no reason — count RETURNED status as genuine return
    }

    all_rows = [r for rows in store.values() for r in rows]
    if not all_rows:
        return None

    total_units    = sum(r['qty'] for r in all_rows)
    delivered      = sum(r['qty'] for r in all_rows if r['status'] == 'DELIVERED')
    returned_cnt   = sum(r['qty'] for r in all_rows if _is_genuine_return(r, VALID_RETURN_REASONS))
    cancelled_cnt  = sum(r['qty'] for r in all_rows if r['status'] in CANCELLED
                         or (r['status'] in RETURNED and not _is_genuine_return(r, VALID_RETURN_REASONS)))
    dispatch_breach = sum(1 for r in all_rows if r['disp_breach'] == 'Y')
    delivery_breach = sum(1 for r in all_rows if r['dlv_breach']  == 'Y')
    dispatched_tot  = sum(1 for r in all_rows if r['disp_breach'] in ('Y','N'))
    delivered_tot   = sum(1 for r in all_rows if r['dlv_breach']  in ('Y','N'))
    # Revenue — sum sellingPrice × qty for active (non-cancelled, non-returned) orders
    total_revenue   = sum(r.get('revenue', 0) for r in all_rows if r['status'] in REVENUE_STATES)

    all_dates  = sorted(store.keys())
    date_from  = all_dates[0]  if all_dates else ''
    date_to    = all_dates[-1] if all_dates else ''

    kpis = {
        'total_orders':        len(all_rows),
        'total_units':         total_units,
        'total_revenue':       round(total_revenue, 2),
        'delivered':           delivered,
        'returned':            returned_cnt,
        'cancelled':           cancelled_cnt,
        'delivered_pct':       round(delivered     / total_units * 100, 1) if total_units else 0,
        'returned_pct':        round(returned_cnt  / total_units * 100, 1) if total_units else 0,
        'cancelled_pct':       round(cancelled_cnt / total_units * 100, 1) if total_units else 0,
        'dispatch_breach_pct': round(dispatch_breach / dispatched_tot * 100, 1) if dispatched_tot else 0,
        'delivery_breach_pct': round(delivery_breach / delivered_tot  * 100, 1) if delivered_tot  else 0,
        'date_from': date_from,
        'date_to':   date_to,
    }

    # Product trend + returns/cancels — single pass for all per-product daily data
    prod_day          = defaultdict(lambda: defaultdict(int))
    prod_total        = defaultdict(int)
    prod_revenue      = defaultdict(float)          # product → total revenue
    prod_rev_daily    = defaultdict(lambda: defaultdict(float))  # product → date → revenue
    prod_ret_daily    = defaultdict(lambda: defaultdict(int))
    prod_cancel_daily = defaultdict(lambda: defaultdict(int))
    prod_orders_daily = defaultdict(lambda: defaultdict(int))
    daily_revenue     = defaultdict(float)          # date → revenue
    for d, rows in store.items():
        for r in rows:
            prod_orders_daily[r['product']][d] += r['qty']
            if r['status'] in ACTIVE:
                prod_day[r['product']][d]   += r['qty']
                prod_total[r['product']]    += r['qty']
                if r['status'] in REVENUE_STATES:
                    rev = r.get('revenue', 0)
                    prod_revenue[r['product']]         += rev
                    prod_rev_daily[r['product']][d]    += rev
                    daily_revenue[d]                   += rev
            if _is_genuine_return(r, VALID_RETURN_REASONS):
                prod_ret_daily[r['product']][d] += r['qty']
            elif r['status'] in CANCELLED or r['status'] in RETURNED:
                prod_cancel_daily[r['product']][d] += r['qty']

    top15 = [p for p, _ in sorted(prod_total.items(), key=lambda x: -x[1])[:15]]
    trend_series = []
    for prod in top15:
        trend_series.append({
            'name':        prod,
            'data':        {d: prod_day[prod].get(d, 0) for d in all_dates},
            'data_ret':    {d: prod_ret_daily[prod].get(d, 0) for d in all_dates},
            'data_cancel': {d: prod_cancel_daily[prod].get(d, 0) for d in all_dates},
            'revenue':     round(prod_revenue.get(prod, 0), 2),
            'rev_daily':   {d: round(prod_rev_daily[prod].get(d, 0), 2) for d in all_dates},
        })

    # Returns chart
    reason_counts = defaultdict(int)
    for r in all_rows:
        if r['status'] in (RETURNED | CANCELLED):
            label = REASON_MAP.get(r['ret_reason'], r['ret_reason']) if r['ret_reason'] else 'Unknown'
            reason_counts[label] += 1
    returns_chart = [
        {'reason': k, 'count': v}
        for k, v in sorted(reason_counts.items(), key=lambda x: -x[1])[:12]
    ]

    # ── Returns by product — aggregates from already-computed daily data ─────

    # Aggregate totals (full range) for sorting/ranking
    prod_returns = {p: sum(v.values()) for p, v in prod_ret_daily.items()}
    prod_orders  = {p: sum(v.values()) for p, v in prod_orders_daily.items()}
    prod_cancels_total = {p: sum(v.values()) for p, v in prod_cancel_daily.items()}

    top_ret_prods = sorted(prod_returns.items(), key=lambda x: -x[1])[:15]
    returns_by_product = [
        {
            'product':      p,
            'returns':      cnt,
            'total':        prod_orders.get(p, 0),
            'rate':         round(cnt / prod_orders[p] * 100, 1) if prod_orders.get(p) else 0,
            'daily_ret':    dict(prod_ret_daily[p]),
            'daily_orders': dict(prod_orders_daily[p]),
        }
        for p, cnt in top_ret_prods
    ]

    # ── Return reason drill-down: reason -> {sub_reason: count} ─────────────
    reason_drill = defaultdict(lambda: defaultdict(int))
    for r in all_rows:
        if _is_genuine_return(r, VALID_RETURN_REASONS):
            label = REASON_MAP.get(r['ret_reason'], r['ret_reason']) if r['ret_reason'] else 'Unknown'
            sub   = r.get('ret_sub', '') or r.get('ret_reason', '') or 'Unknown'
            reason_drill[label][sub] += 1
    returns_drill = {
        reason: [{'sub': s, 'count': c} for s, c in sorted(subs.items(), key=lambda x: -x[1])]
        for reason, subs in reason_drill.items()
    }

    # ── Daily return/cancel data for client-side date filtering ─────────────
    daily_returns  = defaultdict(int)   # date -> return qty
    daily_orders   = defaultdict(int)   # date -> total qty
    daily_cancels  = defaultdict(int)   # date -> cancel qty
    for d, rows in store.items():
        for r in rows:
            daily_orders[d] += r['qty']
            if _is_genuine_return(r, VALID_RETURN_REASONS):
                daily_returns[d] += r['qty']
            elif r['status'] in CANCELLED or r['status'] in RETURNED:
                daily_cancels[d] += r['qty']

    # ── Weekly return trend ───────────────────────────────────────────────────
    import datetime as _dt
    week_returns = defaultdict(int)
    week_orders  = defaultdict(int)
    for d in all_dates:
        try:
            dt = _dt.datetime.strptime(d, '%Y-%m-%d')
            wk = dt.strftime('%G-W%V')   # ISO week: 2026-W12
        except Exception:
            continue
        week_orders[wk]  += daily_orders.get(d, 0)
        week_returns[wk] += daily_returns.get(d, 0)
    all_weeks = sorted(set(list(week_orders.keys()) + list(week_returns.keys())))
    return_trend = [
        {
            'week':    w,
            'returns': week_returns.get(w, 0),
            'orders':  week_orders.get(w, 0),
            'rate':    round(week_returns.get(w, 0) / week_orders.get(w, 1) * 100, 1),
        }
        for w in all_weeks
    ]

    # ── Cancellations by product (top 15) ─────────────────────────────────────
    top_cancel_prods = sorted(prod_cancels_total.items(), key=lambda x: -x[1])[:15]
    cancels_by_product = [
        {
            'product':         p,
            'cancels':         cnt,
            'total':           prod_orders.get(p, 0),
            'rate':            round(cnt / prod_orders[p] * 100, 1) if prod_orders.get(p) else 0,
            'daily_cancel':    dict(prod_cancel_daily[p]),
            'daily_orders':    dict(prod_orders_daily[p]),
        }
        for p, cnt in top_cancel_prods
    ]

    # ── Per-date return/cancel totals for client-side date filter ─────────────
    daily_stats = [
        {
            'date':    d,
            'returns': daily_returns.get(d, 0),
            'cancels': daily_cancels.get(d, 0),
            'orders':  daily_orders.get(d, 0),
            'revenue': round(daily_revenue.get(d, 0), 2),
        }
        for d in all_dates
    ]

    # ── SKU breakdown per product (active orders only) ──────────────────────
    # Structure: { product: { sku: {total, daily: {date: qty}, revenue} } }
    prod_sku_daily   = defaultdict(lambda: defaultdict(lambda: defaultdict(int)))
    prod_sku_total   = defaultdict(lambda: defaultdict(int))
    prod_sku_revenue = defaultdict(lambda: defaultdict(float))
    for d, rows in store.items():
        for r in rows:
            if r['status'] in ACTIVE:
                prod_sku_daily[r['product']][r['sku']][d]   += r['qty']
                prod_sku_total[r['product']][r['sku']]      += r['qty']
                prod_sku_revenue[r['product']][r['sku']]    += r.get('revenue', 0)

    # For each product: store top 50 SKUs (table needs all; donut/line cap at 7 on frontend)
    SKU_STORE_LIMIT = 50
    sku_by_product = {}
    for prod, sku_totals in prod_sku_total.items():
        top_skus_list = sorted(sku_totals.items(), key=lambda x: -x[1])[:SKU_STORE_LIMIT]
        top_skus      = [s for s, _ in top_skus_list]
        others_daily  = defaultdict(int)
        for sku, day_map in prod_sku_daily[prod].items():
            if sku not in top_skus:
                for d, q in day_map.items():
                    others_daily[d] += q
        series = []
        for sku in top_skus:
            series.append({
                'sku':     sku,
                'total':   prod_sku_total[prod][sku],
                'revenue': round(prod_sku_revenue[prod].get(sku, 0), 2),
                'daily':   {d: prod_sku_daily[prod][sku].get(d, 0) for d in all_dates},
            })
        if others_daily:
            series.append({
                'sku':     'Others',
                'total':   sum(others_daily.values()),
                'revenue': 0.0,
                'daily':   {d: others_daily.get(d, 0) for d in all_dates},
            })
        sku_by_product[prod] = series

    return {
        'kpis':               kpis,
        'trend_dates':        all_dates,
        'trend_series':       trend_series,
        'daily_revenue':      {d: round(daily_revenue.get(d, 0), 2) for d in all_dates},
        'returns_chart':      returns_chart,
        'returns_by_product': returns_by_product,
        'returns_drill':      returns_drill,
        'return_trend':       return_trend,
        'cancels_by_product': cancels_by_product,
        'daily_stats':        daily_stats,
        'sku_by_product':     sku_by_product,
    }



def _fk_sync_sales(account, full_resync=False):
    """
    Fetch recent shipments from Flipkart API and merge into the persistent sales store.
    If full_resync=True, wipes the store first and fetches the full 60-day window.
    Otherwise incremental — only fetches dates after the latest date already stored (minus 2-day buffer).
    """
    import requests as _req

    token   = fk_get_token(account)
    headers = {'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'}
    base_url = f'{FK_API_BASE}/sellers/v3/shipments/filter/'

    now_ist   = datetime.datetime.now(tz=IST)
    cutoff    = (now_ist - datetime.timedelta(days=SALES_TTL_DAYS)).strftime('%Y-%m-%d')

    store     = _load_sales_store(account)
    store     = _prune_old_dates(store)
    if full_resync:
        # Full re-sync: fetch the entire 60-day window but KEEP existing rows —
        # upsert will overwrite stale API rows while preserving XLSX-uploaded history
        fetch_from = cutoff
    else:
        existing_dates = [k for k in store if not k.startswith('__')]
        if existing_dates:
            latest     = max(existing_dates)
            fetch_from = (datetime.datetime.strptime(latest, '%Y-%m-%d')
                          - datetime.timedelta(days=2)).strftime('%Y-%m-%d')
        else:
            fetch_from = cutoff
    fetch_to = now_ist.strftime('%Y-%m-%d')

    # Build product resolver
    sku_to_product = {}
    if os.path.exists(MASTER_SKU_PATH):
        try:
            with open(MASTER_SKU_PATH, 'rb') as f:
                master = load_sku_master(f.read())
            acct_master = get_account_master(master, account)
            for sku, info in acct_master.items():
                if info.get('product'):
                    sku_to_product[sku] = info['product']
        except Exception as me:
            print(f'[FKSync] Master SKU load failed: {me}')

    def resolve_product(sku_clean):
        def norm(s): return s.strip().title()
        if sku_clean in sku_to_product: return norm(sku_to_product[sku_clean])
        stripped = re.sub(r'\s*(Pack\s*\d+\w*|PCK\d*|\d+\s*PCK)\s*$', '', sku_clean, flags=re.IGNORECASE).strip()
        if stripped != sku_clean and stripped in sku_to_product: return norm(sku_to_product[stripped])
        for ms_key, prod_name in sku_to_product.items():
            ms = re.sub(r'\s*(Pack\s*\d+\w*|PCK\d*|\d+\s*PCK)\s*$', '', ms_key, flags=re.IGNORECASE).strip()
            if ms and (ms == stripped or ms == sku_clean): return norm(prod_name)
        return norm(stripped) if stripped else sku_clean

    new_rows      = defaultdict(list)
    total_fetched = 0

    # --- preDispatch: APPROVED, READY_TO_DISPATCH, PACKED (active unfulfilled orders) ---
    # Note: preDispatch filter does not support orderDate filter — fetch all and filter in Python
    payload = {
        'filter': {
            'type':   'preDispatch',
            'states': ['APPROVED', 'READY_TO_DISPATCH', 'PACKED', 'PACKING_IN_PROGRESS'],
            # No locationId — sales sync should fetch all locations for this seller account
        },
        'pagination': {'pageSize': 20},
    }
    next_url = base_url
    fetched  = 0
    while next_url and fetched < 5000:
        try:
            r = (_req.post(next_url, json=payload, headers=headers, timeout=30)
                 if next_url == base_url
                 else _req.get(next_url, headers=headers, timeout=30))
            if r.status_code != 200:
                print(f'[FKSync] preDispatch {r.status_code}: {r.text[:200]}')
                break
            data = r.json()
            # Log raw structure of first page only
            if fetched == 0 and next_url == base_url:
                import json as _jd
                _s = data.get('shipments', [{}])[0]
                _i = _s.get('orderItems', [{}])[0] if _s else {}
                print(f'[FKSync] preDispatch shipment keys: {list(_s.keys())}')
                print(f'[FKSync] preDispatch orderItem keys: {list(_i.keys())}')
                print(f'[FKSync] preDispatch sample shipment: { _jd.dumps({k:v for k,v in _s.items() if k != "orderItems"}) }')
                print(f'[FKSync] preDispatch sample orderItem: { _jd.dumps(_i)[:600] }')
            for shipment in data.get('shipments', []):
                raw_sd = shipment.get('orderDate', '')
                if isinstance(raw_sd, (int, float)) or (isinstance(raw_sd, str) and str(raw_sd).isdigit() and len(str(raw_sd)) > 10):
                    shipment_date = datetime.datetime.fromtimestamp(int(raw_sd)/1000, tz=IST).strftime('%Y-%m-%d')
                else:
                    shipment_date = str(raw_sd)[:10] if raw_sd else ''
                dispatch_after = str(shipment.get('dispatchAfterDate', '') or '')[:10]
                for item in shipment.get('orderItems', []):
                    # item.orderDate IS populated for preDispatch items
                    item_date = str(item.get('orderDate', '') or '')[:10]
                    if not item_date:
                        item_date = dispatch_after  # fallback to dispatchAfterDate
                    inject = {'orderDate': item_date} if item_date else {}
                    for sla_field in ['dispatchByDate','dispatchedDate','deliverByDate','deliveryDate']:
                        if not item.get(sla_field) and shipment.get(sla_field):
                            inject[sla_field] = shipment[sla_field]
                    if inject:
                        item = {**item, **inject}
                    ds, row = _fk_item_to_store_row(item, resolve_product)
                    if ds and ds >= cutoff:
                        new_rows[ds].append(row)
                        fetched += 1
            if not data.get('hasMore') or not data.get('nextPageUrl'):
                break
            next_url = _fix_next_url(data['nextPageUrl'])
        except Exception as e:
            print(f'[FKSync] preDispatch error: {e}')
            break
    total_fetched += fetched
    print(f'[FKSync] preDispatch → {fetched} items')

    # --- postDispatch: SHIPPED + DELIVERED ---
    # Split into 14-day windows to stay under Flipkart's 5000-item cap per request
    from_dt     = datetime.datetime.strptime(fetch_from, '%Y-%m-%d')
    to_dt       = datetime.datetime.strptime(fetch_to,   '%Y-%m-%d')
    windows     = []
    cur = from_dt
    while cur <= to_dt:
        w_end = min(cur + datetime.timedelta(days=13), to_dt)
        windows.append((cur.strftime('%Y-%m-%d'), w_end.strftime('%Y-%m-%d')))
        cur = w_end + datetime.timedelta(days=1)

    total_post_fetched = 0
    for w_from, w_to in windows:
        payload = {
            'filter': {
                'type': 'postDispatch',
                'states': ['SHIPPED', 'DELIVERED'],
                'orderDate': {
                    'from': f'{w_from}T00:00:00.000Z',
                    'to':   f'{w_to}T23:59:59.000Z',
                },
            },
            'pagination': {'pageSize': 20},
        }
        next_url = base_url
        fetched  = 0
        while next_url and fetched < 5000:
            try:
                r = (_req.post(next_url, json=payload, headers=headers, timeout=30)
                     if next_url == base_url
                     else _req.get(next_url, headers=headers, timeout=30))
                if r.status_code != 200:
                    print(f'[FKSync] postDispatch {w_from}→{w_to} {r.status_code}: {r.text[:200]}')
                    break
                data = r.json()
                for shipment in data.get('shipments', []):
                    shipment_dispatch_after = str(shipment.get('dispatchAfterDate', '') or '')[:10]
                    shipment_fallback_date  = str(shipment.get('updatedAt', '') or '')[:10]
                    for item in shipment.get('orderItems', []):
                        item_order_date = str(item.get('orderDate', '') or '')[:10]
                        if not item_order_date:
                            item_order_date = shipment_dispatch_after or shipment_fallback_date
                        item = {**item, 'orderDate': item_order_date}
                        ds, row = _fk_item_to_store_row(item, resolve_product)
                        if ds and ds >= cutoff:
                            new_rows[ds].append(row)
                            fetched += 1
                if not data.get('hasMore') or not data.get('nextPageUrl'):
                    break
                next_url = _fix_next_url(data['nextPageUrl'])
            except Exception as e:
                print(f'[FKSync] postDispatch error: {e}')
                break
        total_post_fetched += fetched
        print(f'[FKSync] postDispatch {w_from}→{w_to} → {fetched} items')

    total_fetched += total_post_fetched
    print(f'[FKSync] postDispatch total → {total_post_fetched} items')
    if new_rows:
        date_counts = {d: len(v) for d,v in new_rows.items() if not d.startswith('__')}
        print(f'[FKSync] postDispatch date distribution: {dict(sorted(date_counts.items()))}')

    # --- cancelled orders (all 3 cancellation types) ---
    for ctype in ['buyerCancellation', 'sellerCancellation', 'marketplaceCancellation']:
        payload = {
            'filter': {
                'type': 'cancelled', 'states': ['CANCELLED'],
                'cancellationType': ctype,
                'cancellationDate': {
                    'from': f'{fetch_from}T00:00:00.000Z',
                    'to':   f'{fetch_to}T23:59:59.000Z',
                },
            },
            'pagination': {'pageSize': 20},
        }
        next_url = base_url
        fetched  = 0
        while next_url and fetched < 5000:
            try:
                r = (_req.post(next_url, json=payload, headers=headers, timeout=30)
                     if next_url == base_url
                     else _req.get(next_url, headers=headers, timeout=30))
                if r.status_code != 200: break
                data = r.json()
                for shipment in data.get('shipments', []):
                    raw_sd = shipment.get('orderDate', '')
                    if isinstance(raw_sd, (int, float)) or (isinstance(raw_sd, str) and str(raw_sd).isdigit() and len(str(raw_sd)) > 10):
                        import datetime as _dt
                        shipment_date = _dt.datetime.fromtimestamp(int(raw_sd)/1000, tz=IST).strftime('%Y-%m-%d')
                    else:
                        shipment_date = str(raw_sd)[:10] if raw_sd else ''
                    for item in shipment.get('orderItems', []):
                        inject = {}
                        if not item.get('orderDate') and shipment_date:
                            inject['orderDate'] = shipment_date
                        for sla_field in ['dispatchByDate','dispatchedDate','deliverByDate','deliveryDate']:
                            if not item.get(sla_field) and shipment.get(sla_field):
                                inject[sla_field] = shipment[sla_field]
                        if inject:
                            item = {**item, **inject}
                        ds, row = _fk_item_to_store_row(item, resolve_product)
                        if ds and ds >= cutoff:
                            new_rows[ds].append(row)
                            fetched += 1
                if not data.get('hasMore') or not data.get('nextPageUrl'):
                    break
                next_url = _fix_next_url(data['nextPageUrl'])
            except Exception as e:
                print(f'[FKSync] {ctype} error: {e}')
                break
        total_fetched += fetched
        print(f'[FKSync] {ctype} → {fetched} items')

    # Note: RETURNED status is not supported by the postDispatch filter API.
    # Returns data comes from the XLSX upload. Skipping returns API fetch.
    print(f'[FKSync] returns → skipped (not supported by API)')

    total_new = sum(len(v) for v in new_rows.values())
    print(f'[FKSync] {account} fetch complete — {total_new} new rows across {len(new_rows)} dates. Saving...')
    # Merge new_rows into store — upsert by order_item_id so we never lose existing orders.
    # When API rows exist for a date, they supersede any XLSX-uploaded rows (no order_item_id)
    # for that date, since those are stale pre-API data for orders now tracked via API.
    for d, api_rows in new_rows.items():
        existing = store.get(d, [])
        # Index existing rows by order_item_id
        indexed = {r['order_item_id']: r for r in existing if r.get('order_item_id')}
        # Drop XLSX rows (no order_item_id) for this date — API data supersedes them
        # This prevents double-counting orders that were in old XLSX uploads
        # Overwrite/add API rows
        for row in api_rows:
            oid = row.get('order_item_id', '')
            if oid:
                indexed[oid] = row
        store[d] = list(indexed.values())

    # Global cross-date dedup — same order_item_id can appear on different dates
    # if preDispatch and postDispatch bucket it differently. Keep the one with
    # the most "final" status (DELIVERED > SHIPPED > others), preferring later status.
    STATUS_RANK = {'DELIVERED': 10, 'RETURNED': 9, 'RETURN_REQUESTED': 8,
                   'SHIPPED': 7, 'READY_TO_SHIP': 6, 'PACKED': 5,
                   'READY_TO_DISPATCH': 4, 'APPROVED': 3, 'CANCELLED': 2}
    seen_oiids  = {}   # order_item_id → (date, rank)
    all_dates   = [k for k in store if not k.startswith('__')]
    for d in sorted(all_dates):
        rows = store[d]
        kept = []
        for row in rows:
            oid  = row.get('order_item_id', '')
            if not oid:
                kept.append(row)
                continue
            rank = STATUS_RANK.get(row.get('status', ''), 0)
            if oid not in seen_oiids:
                seen_oiids[oid] = (d, rank)
                kept.append(row)
            else:
                prev_date, prev_rank = seen_oiids[oid]
                if rank > prev_rank:
                    # This version has a better status — replace previous
                    seen_oiids[oid] = (d, rank)
                    kept.append(row)
                    # Remove from previous date
                    store[prev_date] = [r for r in store[prev_date]
                                        if r.get('order_item_id') != oid]
                # else: keep previous, skip this one
        store[d] = kept
    dedup_removed = sum(len(store.get(d,[])) for d in all_dates)
    print(f'[FKSync] After global dedup: {dedup_removed} rows across {len(all_dates)} dates')

    store['__meta__'] = {
        'updated_at':   now_ist.strftime('%d %b %Y, %H:%M IST'),
        'account':      account,
        'sync_method':  'api',
        'fetch_from':   fetch_from,
        'fetch_to':     fetch_to,
    }
    _save_sales_store(account, store)

    return {
        'ok': True, 'account': account,
        'total_fetched': total_fetched,
        'fetch_from': fetch_from, 'fetch_to': fetch_to,
        'new_dates': len(new_rows),
    }

@app.route('/api/sales-upload/<account>', methods=['POST'])
def sales_upload(account):
    """
    Upload an Orders XLSX for one account. Merges into persistent store,
    newer upload wins on overlapping dates. Prunes data older than 60 days.
    """
    account = account.upper().replace('-', ' ')
    xlsx_file = request.files.get('xlsx')
    if not xlsx_file:
        return jsonify({'error': 'No file provided'}), 400
    try:
        import pandas as pd
        from io import BytesIO

        data = xlsx_file.read()
        df   = pd.read_excel(BytesIO(data), sheet_name='Orders')

        df['sku_clean']  = df['sku'].str.replace(r'"""SKU:', '', regex=True).str.replace('"""', '', regex=True).str.strip()
        df['order_date'] = pd.to_datetime(df['order_date'], errors='coerce')
        df['date_str']   = df['order_date'].dt.strftime('%Y-%m-%d')

        # ── Map SKU → product name using Master SKU file ──────────────────────
        # Falls back to regex-extracted name if master not available or SKU not found
        sku_to_product = {}
        if os.path.exists(MASTER_SKU_PATH):
            try:
                with open(MASTER_SKU_PATH, 'rb') as f:
                    master = load_sku_master(f.read())
                acct_master = get_account_master(master, account)
                for sku, info in acct_master.items():
                    if info.get('product'):
                        sku_to_product[sku] = info['product']
            except Exception as me:
                print(f'[SalesUpload] Master SKU lookup failed: {me}')

        def resolve_product(sku_clean):
            # Normalise helper — title-case for consistent cross-account grouping
            def norm(s): return s.strip().title()
            # 1. Exact match
            if sku_clean in sku_to_product:
                return norm(sku_to_product[sku_clean])
            # 2. Strip pack suffix from orders SKU and try again
            #    e.g. "Zippd Natural Detox Foot Pad 3PCK" -> "Zippd Natural Detox Foot Pad"
            stripped = re.sub(r'\s*(Pack\s*\d+\w*|PCK\d*|\d+\s*PCK)\s*$', '', sku_clean, flags=re.IGNORECASE).strip()
            if stripped != sku_clean and stripped in sku_to_product:
                return norm(sku_to_product[stripped])
            # 3. Strip pack suffix from master SKU keys and compare
            for master_sku, prod_name in sku_to_product.items():
                ms = re.sub(r'\s*(Pack\s*\d+\w*|PCK\d*|\d+\s*PCK)\s*$', '', master_sku, flags=re.IGNORECASE).strip()
                if ms and (ms == stripped or ms == sku_clean):
                    return norm(prod_name)
            # 4. Fallback: return regex-stripped SKU (no master match found)
            return norm(stripped) if stripped else sku_clean

        df['product'] = df['sku_clean'].apply(resolve_product)

        # Filter to last 60 days
        cutoff = (datetime.datetime.now(tz=IST) - datetime.timedelta(days=SALES_TTL_DAYS)).strftime('%Y-%m-%d')
        df = df[df['date_str'] >= cutoff].copy()

        # Convert to store rows
        new_rows = _df_to_store_rows(df)

        # Load existing, prune, then overlay new dates (newer wins)
        store = _load_sales_store(account)
        store = _prune_old_dates(store)
        # Explicitly remove existing entries for dates in the new upload
        # so corrected product names take effect immediately on re-upload
        for d in new_rows:
            store.pop(d, None)
        store.update(new_rows)

        # Record upload timestamp
        store['__meta__'] = {
            'updated_at': datetime.datetime.now(tz=IST).strftime('%d %b %Y, %H:%M IST'),
            'account':    account,
        }
        _save_sales_store(account, store)

        # Return computed analytics immediately
        clean_store = {k: v for k, v in store.items() if not k.startswith('__')}
        result = _compute_analytics(clean_store)
        if result:
            result['updated_at'] = store['__meta__']['updated_at']
        return jsonify(result or {'error': 'No data after filtering'})

    except Exception as e:
        traceback.print_exc()
        return jsonify({'error': str(e)}), 500


@app.route('/api/sales-debug/<account>', methods=['GET'])
def sales_debug(account):
    """Debug: show raw stored data summary for an account."""
    account = account.upper().replace('-', ' ')
    store = _load_sales_store(account)
    all_rows = [r for k, v in store.items() if not k.startswith('__') for r in v]
    RETURNED = {'RETURNED','RETURN_REQUESTED'}

    # Per-product returns
    product_returns = {}
    for r in all_rows:
        p = r.get('product','?')
        if r.get('status') in RETURNED:
            product_returns[p] = product_returns.get(p, 0) + r.get('qty', 1)
    top = sorted(product_returns.items(), key=lambda x: -x[1])[:20]

    # SKU-level breakdown for sp4 toothpaste diagnosis
    sku_returns = {}
    for r in all_rows:
        if r.get('status') in RETURNED:
            key = (r.get('sku','?'), r.get('product','?'))
            sku_returns[key] = sku_returns.get(key, 0) + r.get('qty', 1)
    # Filter to toothpaste-related
    tooth_skus = {k: v for k, v in sku_returns.items()
                  if any(x in k[0].lower() or x in k[1].lower()
                         for x in ['tooth','sp4','sp 4','herbheal','manicure'])}
    tooth_list = sorted(tooth_skus.items(), key=lambda x: -x[1])

    return jsonify({
        'account': account,
        'total_rows': len(all_rows),
        'date_range': [min((k for k in store if not k.startswith('__')), default=''), max((k for k in store if not k.startswith('__')), default='')],
        'unique_dates': len([k for k in store if not k.startswith('__')]),
        'top_returns_by_product': [{'product': p, 'returns': c} for p, c in top],
        'tooth_sku_breakdown': [{'sku': k[0], 'product': k[1], 'returns': v} for k, v in tooth_list],
        'meta': store.get('__meta__', {}),
    })

@app.route('/api/sales-debug/<account>/dates', methods=['GET'])
def sales_debug_dates(account):
    """Debug: show raw rows for specific dates."""
    account = account.upper().replace('-', ' ')
    dates = request.args.get('dates', '').split(',')
    store = _load_sales_store(account)
    result = {}
    for d in dates:
        d = d.strip()
        rows = store.get(d, [])
        result[d] = {
            'count': len(rows),
            'statuses': {},
            'sample': rows[:3],
        }
        for r in rows:
            s = r.get('status', 'unknown')
            result[d]['statuses'][s] = result[d]['statuses'].get(s, 0) + 1
    # Also show all keys that look numeric (unix timestamp bug)
    numeric_keys = [k for k in store if not k.startswith('__') and not k.startswith('2')]
    result['__numeric_keys__'] = numeric_keys[:10]
    result['__all_date_keys__'] = sorted([k for k in store if not k.startswith('__')])[-10:]
    return jsonify(result)


def sales_clear(account):
    """Delete stored sales data for an account so it can be re-uploaded cleanly."""
    account = account.upper().replace('-', ' ')
    p = _sales_path(account)
    if os.path.exists(p):
        os.remove(p)
    return jsonify({'ok': True, 'account': account})


@app.route('/api/sales-data/<account>', methods=['GET'])
def sales_data(account):
    """Return stored analytics for one account (no upload needed)."""
    account = account.upper().replace('-', ' ')
    if account == 'CONSOLIDATED':
        # Merge all accounts
        merged = {}
        for acc in SALES_ACCOUNTS:
            store = _load_sales_store(acc)
            store = _prune_old_dates(store)
            for d, rows in store.items():
                if d.startswith('__'):
                    continue
                if d not in merged:
                    merged[d] = []
                merged[d].extend(rows)
        result = _compute_analytics(merged)
        if not result:
            return jsonify({'empty': True})
        # Build per-account daily units + revenue for stacked charts
        ACTIVE_S  = {'DELIVERED','READY_TO_SHIP','APPROVED','APPROVAL_HOLD','SHIPPED','READY_TO_DISPATCH','PACKED','PACKING_IN_PROGRESS'}
        REV_S     = ACTIVE_S
        acct_daily = {}   # account → {date: {product: units}}
        acct_rev   = {}   # account → {date: revenue}
        for acc in SALES_ACCOUNTS:
            store = _load_sales_store(acc)
            store = _prune_old_dates(store)
            day_prod = defaultdict(lambda: defaultdict(int))
            day_rev  = defaultdict(float)
            for d, rows in store.items():
                if d.startswith('__'): continue
                for r in rows:
                    if r['status'] in ACTIVE_S:
                        day_prod[d][r['product']] += r['qty']
                        if r['status'] in REV_S:
                            day_rev[d] += r.get('revenue', 0)
            acct_daily[acc] = {d: dict(v) for d, v in day_prod.items()}
            acct_rev[acc]   = {d: round(v, 2) for d, v in day_rev.items()}
        result['account_daily'] = acct_daily
        result['account_rev']   = acct_rev
        # Collect per-account last-updated
        updates = {}
        for acc in SALES_ACCOUNTS:
            s = _load_sales_store(acc)
            meta = s.get('__meta__', {})
            if meta.get('updated_at'):
                updates[acc] = meta['updated_at']
        result['account_updates'] = updates
        return jsonify(result)
    else:
        store = _load_sales_store(account)
        store = _prune_old_dates(store)
        meta  = store.pop('__meta__', {})
        clean = {k: v for k, v in store.items() if not k.startswith('__')}
        if not clean:
            return jsonify({'empty': True})
        result = _compute_analytics(clean)
        if result and meta.get('updated_at'):
            result['updated_at'] = meta['updated_at']
        # Add order IDs for cross-referencing with ads campaign order data
        if result:
            order_ids = set()
            for rows in clean.values():
                for r in rows:
                    oid = r.get('order_item_id', '')
                    if oid:
                        # Campaign Order uses OD prefix, our store uses numeric ID
                        order_ids.add(oid)
                        order_ids.add('OD' + oid)
            result['order_ids'] = list(order_ids)
        return jsonify(result or {'empty': True})


@app.route('/api/sales-sync/<account>', methods=['POST'])
def sales_sync(account):
    """
    Trigger a Flipkart API sync for the given account.
    Runs in a background thread to avoid HTTP timeout on large syncs.
    """
    import threading
    account = account.upper().replace('-', ' ')
    if account not in SALES_ACCOUNTS:
        return jsonify({'error': f'Unknown account: {account}'}), 400
    app_id, _ = _fk_credentials(account)
    if not app_id:
        return jsonify({'error': f'No Flipkart API credentials configured for {account}. '
                                  f'Set {_fk_env_key(account)}_APP_ID and _APP_SECRET in Railway.'}), 400
    body = request.get_json() or {}
    full_resync = bool(body.get('full_resync', False))

    # Check if a sync is already running for this account
    sync_key = f'__syncing_{account}__'
    store_check = _load_sales_store(account)
    force = bool((request.get_json() or {}).get('force', False))
    if store_check.get(sync_key) and not force:
        # Clear stale flag if it's been stuck (full_resync button implies user wants to force)
        if full_resync:
            store_check.pop(sync_key, None)
            _save_sales_store(account, store_check)
            print(f'[BgSync] Cleared stale sync flag for {account} (full_resync=True)')
        else:
            return jsonify({'ok': True, 'status': 'already_running',
                            'message': 'Sync already in progress for this account.'})

    def _bg_sync():
        try:
            # Mark sync in progress
            s = _load_sales_store(account)
            s[sync_key] = True
            _save_sales_store(account, s)
            _fk_sync_sales(account, full_resync=full_resync)
            print(f'[BgSync] {account} completed successfully')
        except Exception as e:
            import traceback as _tb2
            print(f'[BgSync] {account} error: {type(e).__name__}: {e}')
            _tb2.print_exc()
        finally:
            # Always clear sync flag
            try:
                s = _load_sales_store(account)
                s.pop(sync_key, None)
                _save_sales_store(account, s)
                print(f'[BgSync] {account} sync flag cleared')
            except Exception as fe:
                print(f'[BgSync] {account} failed to clear flag: {fe}')

    t = threading.Thread(target=_bg_sync, daemon=True)
    t.start()
    return jsonify({'ok': True, 'status': 'started',
                    'message': f'{"Full re-sync" if full_resync else "Sync"} started in background for {account}. Refresh in 30–60 seconds.'})


@app.route('/api/sales-backfill/<account>', methods=['POST'])
def sales_backfill(account):
    """
    Backfill sales data from a specific date.
    Body: { "from_date": "YYYY-MM-DD" }
    Runs in background thread like regular sync.
    """
    import threading
    account = account.upper().replace('-', ' ')
    if account not in SALES_ACCOUNTS:
        return jsonify({'error': f'Unknown account: {account}'}), 400
    app_id, _ = _fk_credentials(account)
    if not app_id:
        return jsonify({'error': f'No API credentials for {account}. '
                                  f'Set {_fk_env_key(account)}_APP_ID and _APP_SECRET in Railway.'}), 400
    body = request.get_json() or {}
    from_date = body.get('from_date', '').strip()
    if not from_date:
        return jsonify({'error': 'from_date is required (YYYY-MM-DD)'}), 400
    try:
        datetime.datetime.strptime(from_date, '%Y-%m-%d')
    except ValueError:
        return jsonify({'error': 'from_date must be YYYY-MM-DD'}), 400

    sync_key = f'__syncing_{account}__'
    if _load_sales_store(account).get(sync_key):
        return jsonify({'ok': True, 'status': 'already_running',
                        'message': 'Sync already in progress for this account.'})

    def _bg_backfill():
        try:
            s = _load_sales_store(account)
            s[sync_key] = True
            _save_sales_store(account, s)
            # Temporarily override the fetch window by patching the store
            # so _fk_sync_sales fetches from from_date regardless of existing data
            _fk_sync_sales_from(account, from_date)
            print(f'[Backfill] {account} from {from_date} completed')
        except Exception as e:
            print(f'[Backfill] {account} error: {e}')
            traceback.print_exc()
        finally:
            try:
                s = _load_sales_store(account)
                s.pop(sync_key, None)
                _save_sales_store(account, s)
            except Exception as fe:
                print(f'[Backfill] {account} flag clear failed: {fe}')

    t = threading.Thread(target=_bg_backfill, daemon=True)
    t.start()
    return jsonify({'ok': True, 'status': 'started',
                    'message': f'Backfill from {from_date} started for {account}. '
                               f'This may take several minutes depending on order volume.'})


def _fk_sync_sales_from(account, from_date):
    """
    Backfill sales from a specific date.
    Works by temporarily injecting a sentinel date into the store so that
    _fk_sync_sales picks up from from_date instead of its default window.
    After the sync, the sentinel is removed.
    """
    # Calculate how many days back from_date is
    now_ist  = datetime.datetime.now(tz=IST)
    from_dt  = datetime.datetime.strptime(from_date, '%Y-%m-%d').replace(tzinfo=IST)
    days_back = (now_ist - from_dt).days + 1

    # Temporarily widen SALES_TTL_DAYS so _fk_sync_sales can reach the date
    # by injecting a fake early date into the store — _fk_sync_sales will see
    # it as the "latest existing date" and fetch from 2 days before it
    store = _load_sales_store(account)
    original_meta = store.get('__meta__', {})

    # Insert a sentinel date 2 days after from_date so fetch_from = from_date
    sentinel_date = (from_dt + datetime.timedelta(days=2)).strftime('%Y-%m-%d')
    store[sentinel_date] = store.get(sentinel_date, [])
    _save_sales_store(account, store)

    try:
        # Override TTL if needed so the date isn't pruned
        original_ttl = globals().get('SALES_TTL_DAYS', 60)
        if days_back > original_ttl:
            import sys
            _mod = sys.modules[__name__]
            setattr(_mod, 'SALES_TTL_DAYS', days_back + 5)
        _fk_sync_sales(account, full_resync=False)
        print(f'[Backfill] {account} backfill from {from_date} completed')
    finally:
        # Restore TTL
        import sys
        _mod = sys.modules[__name__]
        setattr(_mod, 'SALES_TTL_DAYS', 60)
        # Remove sentinel if still there and empty
        store2 = _load_sales_store(account)
        if sentinel_date in store2 and store2[sentinel_date] == []:
            del store2[sentinel_date]
            _save_sales_store(account, store2)


@app.route('/api/sales-store-export/<account>', methods=['GET'])
def sales_store_export(account):
    account = account.upper().replace('-', ' ')
    store = _load_sales_store(account)
    data  = {k: v for k, v in store.items() if not k.startswith('__')}
    resp  = jsonify({'account': account, 'dates': data, 'meta': store.get('__meta__', {})})
    resp.headers['Content-Disposition'] = f'attachment; filename="{account}_store.json"'
    return resp


@app.route('/api/sales-raw-export/<account>', methods=['GET'])
def sales_raw_export(account):
    """Export raw store data as JSON for analysis."""
    account = account.upper().replace('-', ' ')
    store = _load_sales_store(account)
    dates = sorted([k for k in store if not k.startswith('__')])
    # Build flat list of all rows with date attached
    rows = []
    for d in dates:
        for r in store[d]:
            rows.append({**r, 'date': d})
    return jsonify({
        'account': account,
        'total_rows': len(rows),
        'dates': len(dates),
        'date_range': {'from': dates[0] if dates else None, 'to': dates[-1] if dates else None},
        'rows': rows,
    })


@app.route('/api/sales-store-debug/<account>', methods=['GET'])
def sales_store_debug(account):
    """Show what dates and row counts are stored for an account."""
    account = account.upper().replace('-', ' ')
    store = _load_sales_store(account)
    dates = sorted([k for k in store if not k.startswith('__')])
    return jsonify({
        'account': account,
        'total_dates': len(dates),
        'date_row_counts': {d: len(store[d]) for d in dates},
        'meta': store.get('__meta__', {}),
    })


@app.route('/api/version', methods=['GET'])
def get_version():
    """Returns build version to confirm latest deploy is live."""
    return jsonify({'build': '2026-05-08-v2', 'postdispatch_format': 'T00:00:00.000Z'})


@app.route('/api/sales-debug-postdispatch/<account>', methods=['GET'])
def sales_debug_postdispatch(account):
    """Debug endpoint — calls postDispatch API directly and returns raw response."""
    import requests as _req
    account  = account.upper().replace('-', ' ')
    token    = fk_get_token(account)
    headers  = {'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'}
    base_url = f'{FK_API_BASE}/sellers/v3/shipments/filter/'
    now_ist  = datetime.datetime.now(tz=IST)
    from_dt  = (now_ist - datetime.timedelta(days=7)).strftime('%Y-%m-%d')
    to_dt    = now_ist.strftime('%Y-%m-%d')

    # Try both formats so we can see which one works
    results = {}
    for fmt_name, from_str, to_str in [
        ('Z_format',   f'{from_dt}T00:00:00.000Z',        f'{to_dt}T23:59:59.000Z'),
        ('IST_format', f'{from_dt}T00:00:00+05:30',        f'{to_dt}T23:59:59+05:30'),
        ('date_only',  from_dt,                             to_dt),
    ]:
        payload = {
            'filter': {
                'type':   'postDispatch',
                'states': ['SHIPPED', 'DELIVERED'],
                'orderDate': {'from': from_str, 'to': to_str},
            },
            'pagination': {'pageSize': 5},
        }
        try:
            r = _req.post(base_url, json=payload, headers=headers, timeout=30)
            results[fmt_name] = {
                'status':  r.status_code,
                'payload_sent': payload,
                'response': r.json() if r.headers.get('content-type','').startswith('application/json') else r.text[:500],
            }
        except Exception as e:
            results[fmt_name] = {'error': str(e)}

    return jsonify(results)


@app.route('/api/sales-sync-clear/<account>', methods=['POST'])
def sales_sync_clear(account):
    """Clear a stuck sync flag."""
    account = account.upper().replace('-', ' ')
    store = _load_sales_store(account)
    sync_key = f'__syncing_{account}__'
    store.pop(sync_key, None)
    _save_sales_store(account, store)
    return jsonify({'ok': True, 'message': f'Sync flag cleared for {account}'})


@app.route('/api/sales-sync-status', methods=['GET'])
def sales_sync_status():
    """Return sync status for all accounts — which have API credentials, last sync time."""
    results = {}
    for account in SALES_ACCOUNTS:
        app_id, _ = _fk_credentials(account)
        store = _load_sales_store(account)
        meta  = store.get('__meta__', {})
        sync_key = f'__syncing_{account}__'
        results[account] = {
            'api_configured': bool(app_id),
            'sync_method':    meta.get('sync_method', 'xlsx'),
            'updated_at':     meta.get('updated_at', 'never'),
            'fetch_from':     meta.get('fetch_from', ''),
            'fetch_to':       meta.get('fetch_to', ''),
            'syncing':        bool(store.get(sync_key, False)),
        }
    return jsonify(results)


# ─────────────────────────────────────────────
# ADS ANALYTICS  helpers
# ─────────────────────────────────────────────

ADS_DATA_DIR  = os.path.join(_data_dir, 'ads_data')
os.makedirs(ADS_DATA_DIR, exist_ok=True)
ADS_TTL_DAYS  = 60

# How many metadata rows to skip per report type
ADS_SKIP_ROWS = {
    'campaignOrder':   2,
    'consolidated':    2,
    'consolidatedFSN': 2,
    'keyword':         2,
    'pla':             4,
    'placement':       2,
    'searchTerm':      2,
}

def _ads_path(account):
    safe = re.sub(r'[^A-Za-z0-9_]', '_', account.upper())
    return os.path.join(ADS_DATA_DIR, f'ads_{safe}.json')

def _load_ads_store(account):
    p = _ads_path(account)
    if not os.path.exists(p):
        return {}
    try:
        with open(p) as f:
            return json.load(f)
    except Exception:
        return {}

def _save_ads_store(account, store):
    p   = _ads_path(account)
    tmp = p + '.tmp'
    with open(tmp, 'w') as f:
        json.dump(store, f)
    os.replace(tmp, p)

def _prune_ads_store(store):
    """Remove date-keyed entries older than ADS_TTL_DAYS."""
    cutoff = (datetime.datetime.now(tz=IST) - datetime.timedelta(days=ADS_TTL_DAYS)).strftime('%Y-%m-%d')
    pruned = {}
    for k, v in store.items():
        # keep meta keys and non-date keys always; prune only date-shaped keys
        if re.match(r'^\d{4}-\d{2}-\d{2}$', k):
            if k >= cutoff:
                pruned[k] = v
        else:
            pruned[k] = v
    return pruned

import gc as _gc


def _detect_skiprows(data_bytes, fallback=2, scan=12):
    """Find the real header row.

    Flipkart prepends a variable number of metadata/note lines (Start Time,
    End Time, and sometimes multi-line notes). The keyword report gained two
    note lines, which silently shifted its header and made the whole report
    parse into a single junk column. Detecting the header row makes this
    self-healing instead of a config value that rots.
    """
    try:
        head = data_bytes[:65536].decode('utf-8', errors='replace').split('\n')
    except Exception:
        return fallback
    best, best_fields = None, 0
    for i, line in enumerate(head[:scan]):
        low = line.lower()
        # The header always carries an id/name column and several commas.
        fields = line.count(',') + 1
        looks_header = ('campaign id' in low or 'campaign name' in low
                        or 'listing id' in low or 'search term' in low
                        or 'fsn' in low and fields > 3)
        if looks_header and fields > best_fields:
            best, best_fields = i, fields
    return best if best is not None else fallback


def _parse_csv_bytes(data_bytes, report_type, max_rows=None, sort_col='Views'):
    """Parse CSV bytes into a list of dicts, applying the correct skip rows.

    Memory matters here: a search-term export can be 28 MB / 190k rows, and
    holding the DataFrame plus two full dict copies of that peaks near 700 MB,
    which OOM-kills the container (Railway then returns a bare 502 with no
    application log). So we trim inside the DataFrame — before materialising
    any dicts — and build the cleaned rows in a single pass.
    """
    import pandas as pd
    import math
    from io import BytesIO
    skip = _detect_skiprows(data_bytes, ADS_SKIP_ROWS.get(report_type, 2))
    df   = pd.read_csv(BytesIO(data_bytes), skiprows=skip)
    df.columns = [c.strip() for c in df.columns]

    # Trim while still a DataFrame — the row cap used to be applied only after
    # every report had been converted to dicts, so peak memory was unbounded.
    if max_rows and len(df) > max_rows:
        if sort_col in df.columns:
            df = df.nlargest(max_rows, sort_col, keep='first')
        else:
            df = df.head(max_rows)

    # One pass: to_dict + NaN/Inf cleaning together, so only one copy exists.
    clean = []
    for row in df.to_dict(orient='records'):
        clean.append({
            k: (None if isinstance(v, float) and (math.isnan(v) or math.isinf(v)) else v)
            for k, v in row.items()
        })
    del df
    return clean

def _merge_ads_rows(existing_rows, new_rows):
    """Merge two lists of row dicts — new rows appended, no dedup needed (date-bucketed)."""
    return new_rows   # for date-bucketed store, new fully replaces

@app.route('/api/ads-upload/<account>', methods=['POST'])
def ads_upload(account):
    """
    Receive up to 7 CSVs for one ads account. Parse server-side, merge into
    persistent JSON store (60-day TTL, newer upload wins per date bucket).
    """
    account = account.upper().replace('-', ' ')
    print(f'[AdsUpload] start {account}')
    try:
        import pandas as pd

        # Load + prune existing store
        store = _load_ads_store(account)
        store = _prune_ads_store(store)

        # Collect uploaded files
        file_keys = ['campaignOrder', 'consolidated', 'consolidatedFSN',
                     'keyword', 'pla', 'placement', 'searchTerm']
        parsed = {}
        date_from, date_to = None, None

        # Row caps, applied during parse (see _parse_csv_bytes) so a huge
        # report is never fully materialised as dicts.
        ROW_CAPS = {
            'searchTerm':    2000,   # exports run to ~190k rows
            'campaignOrder': 5000,
            'keyword':       3000,
            'placement':     2000,
        }

        for key in file_keys:
            f = request.files.get(key)
            if not f:
                continue
            raw = f.read()

            # Extract date range from first two rows
            import io as _io
            text_lines = raw.decode('utf-8-sig', errors='replace').splitlines()
            if len(text_lines) > 0 and 'Start Time' in text_lines[0]:
                parts = text_lines[0].split(',')
                if len(parts) > 1:
                    date_from = parts[1].strip()[:10]   # YYYY-MM-DD
            if len(text_lines) > 1 and 'End Time' in text_lines[1]:
                parts = text_lines[1].split(',')
                if len(parts) > 1:
                    date_to = parts[1].strip()[:10]

            try:
                parsed[key] = _parse_csv_bytes(raw, key, max_rows=ROW_CAPS.get(key))
                print(f'[AdsUpload] {account}/{key}: {len(raw)/1e6:.1f}MB -> '
                      f'{len(parsed[key])} rows')
            except Exception as pe:
                print(f'[AdsUpload] Failed to parse {key}: {pe}')
                continue
            finally:
                # Release the raw bytes before reading the next file.
                del raw
                text_lines = None
                _gc.collect()

        if not parsed:
            return jsonify({'error': 'No valid files uploaded'}), 400

        # Auto-correct consolidated/consolidatedFSN swap:
        # The correct 'consolidated' key must have 'Ad Spend' (campaign-level spend data).
        # If the user uploaded them in the wrong slots, fix it here at storage time.
        def _has_spend(rows):
            return bool(rows) and 'Ad Spend' in (rows[0] if rows else {})

        c     = parsed.get('consolidated', [])
        c_fsn = parsed.get('consolidatedFSN', [])
        if c and c_fsn:
            if not _has_spend(c) and _has_spend(c_fsn):
                # Swap: consolidatedFSN has spend, consolidated has order data
                parsed['consolidated'], parsed['consolidatedFSN'] = c_fsn, c
        elif c and not _has_spend(c) and not c_fsn:
            # Only consolidated uploaded but it's the wrong one — move it
            parsed['consolidatedFSN'] = c
            del parsed['consolidated']
        elif c_fsn and _has_spend(c_fsn) and not c:
            # Only consolidatedFSN uploaded and it has spend — promote it
            parsed['consolidated'] = c_fsn
            del parsed['consolidatedFSN']

        # Store under a composite key: date range + each report type
        # Use date_from as the bucket key (or 'undated' fallback)
        bucket_key = date_from or 'undated'

        # Merge: for same bucket, new upload wins entirely
        if bucket_key not in store:
            store[bucket_key] = {}
        for key, rows in parsed.items():
            store[bucket_key][key] = rows

        # Also keep track of overall date range in meta
        store['__meta__'] = {
            'updated_at': datetime.datetime.now(tz=IST).strftime('%d %b %Y, %H:%M IST'),
            'account':    account,
            'date_from':  date_from,
            'date_to':    date_to,
        }

        _save_ads_store(account, store)

        # Return merged data across all buckets
        result = _build_ads_response(store)
        return jsonify(result)

    except Exception as e:
        traceback.print_exc()
        return jsonify({'error': str(e)}), 500


@app.route('/api/ads-data/<account>', methods=['GET'])
def ads_data_get(account):
    """Return stored ads analytics for one account, or CONSOLIDATED."""
    account = account.upper().replace('-', ' ')

    if account == 'CONSOLIDATED':
        merged_store = {'__meta__': {'account': 'CONSOLIDATED'}}
        any_data = False
        for acc in SALES_ACCOUNTS:   # reuse same account list
            s = _load_ads_store(acc)
            s = _prune_ads_store(s)
            for bucket, reports in s.items():
                if bucket.startswith('__'):
                    continue
                any_data = True
                if bucket not in merged_store:
                    merged_store[bucket] = {}
                for report_key, rows in reports.items():
                    if report_key not in merged_store[bucket]:
                        merged_store[bucket][report_key] = []
                    merged_store[bucket][report_key].extend(rows)
        if not any_data:
            return jsonify({'empty': True})
        result = _build_ads_response(merged_store)
        # Add per-account update times
        updates = {}
        for acc in SALES_ACCOUNTS:
            s = _load_ads_store(acc)
            meta = s.get('__meta__', {})
            if meta.get('updated_at'):
                updates[acc] = meta['updated_at']
        result['account_updates'] = updates
        return jsonify(result)
    else:
        store = _load_ads_store(account)
        store = _prune_ads_store(store)
        if not any(not k.startswith('__') for k in store):
            return jsonify({'empty': True})
        result = _build_ads_response(store)
        return jsonify(result)




@app.route('/api/ads-colcheck/<account>', methods=['GET'])
def ads_colcheck(account):
    """Debug: show column names in stored campaignOrder for an account."""
    account = account.upper().replace('-', ' ')
    store = _load_ads_store(account)
    store = _prune_ads_store(store)
    result = _build_ads_response(store)
    data = result.get('data', {})
    co = data.get('campaignOrder', [])
    return jsonify({
        'account': account,
        'campaignOrder_rows': len(co),
        'campaignOrder_columns': list(co[0].keys()) if co else [],
        'campaignOrder_sample': co[0] if co else {},
        'available_report_types': list(data.keys()),
    })

@app.route('/api/ads-status/<account>', methods=['GET'])
def ads_status(account):
    """Quick status check — returns meta + bucket keys without full data."""
    account = account.upper().replace('-', ' ')
    store = _load_ads_store(account)
    if not store:
        return jsonify({'exists': False})
    meta = store.get('__meta__', {})
    buckets = {k: list(v.keys()) if isinstance(v, dict) else type(v).__name__
               for k, v in store.items() if not k.startswith('__')}
    return jsonify({
        'exists': True,
        'meta': meta,
        'buckets': buckets,
        'file_path': _ads_path(account),
    })

@app.route('/api/ads-debug/<account>', methods=['GET'])
def ads_debug(account):
    """Temporary debug endpoint — shows what's stored for an account."""
    account = account.upper().replace('-', ' ')
    store = _load_ads_store(account)
    result = {}
    for bucket, reports in store.items():
        if bucket.startswith('__'):
            result[bucket] = reports
            continue
        if not isinstance(reports, dict):
            continue
        result[bucket] = {}
        for key, rows in reports.items():
            sample = rows[0] if rows else {}
            result[bucket][key] = {
                'row_count': len(rows),
                'columns': list(sample.keys()) if sample else [],
                'sample_row': {k: str(v)[:80] for k, v in list(sample.items())[:6]} if sample else {}
            }
    return jsonify(result)

@app.route('/api/ads-clear/<account>', methods=['POST'])
def ads_clear(account):
    """Delete stored ads data for an account."""
    account = account.upper().replace('-', ' ')
    p = _ads_path(account)
    if os.path.exists(p):
        os.remove(p)
    return jsonify({'ok': True})


def _build_ads_response(store):
    """Merge all date buckets in store into a flat data dict for the frontend."""
    meta = store.get('__meta__', {})

    # Merge rows across all date buckets
    merged = {}   # report_key -> [rows]
    for bucket, reports in store.items():
        if bucket.startswith('__'):
            continue
        if not isinstance(reports, dict):
            continue
        for key, rows in reports.items():
            if key not in merged:
                merged[key] = []
            merged[key].extend(rows)

    # Auto-correct common swap: if 'consolidated' lacks 'Ad Spend' but 'consolidatedFSN'
    # has it, swap them so the frontend KPI block always reads spend from 'consolidated'
    def _has_spend(rows):
        return bool(rows) and 'Ad Spend' in (rows[0] if rows else {})

    consol     = merged.get('consolidated', [])
    consol_fsn = merged.get('consolidatedFSN', [])
    if not _has_spend(consol) and _has_spend(consol_fsn):
        merged['consolidated'], merged['consolidatedFSN'] = consol_fsn, consol

    return {
        'data':       merged,
        'updated_at': meta.get('updated_at', ''),
        'date_from':  meta.get('date_from', ''),
        'date_to':    meta.get('date_to', ''),
    }

# ─────────────────────────────────────────────
# ROUTES
# ─────────────────────────────────────────────

@app.route('/')
def index():
    with open(os.path.join(os.path.dirname(__file__), 'templates', 'index.html'), 'r') as f:
        return Response(f.read(), mimetype='text/html')


# ─────────────────────────────────────────────
# TELEGRAM RELAY (for Zenaura Ops on HuggingFace)
#
# HF Spaces cannot reach api.telegram.org — the connection is accepted then
# dropped at the connect timeout. Railway can, so Zenaura Ops posts here and
# this forwards. Guarded by a shared secret: without it this endpoint would be
# an open Telegram proxy for anyone who found the URL.
# ─────────────────────────────────────────────

TG_RELAY_SECRET = os.environ.get('TG_RELAY_SECRET', '').strip()

# Only methods the dispatch reporter needs. An open method list would let a
# caller read updates or change the bot's settings.
TG_RELAY_FILE_MAX = 20 * 1024 * 1024   # Telegram's own getFile cap
TG_RELAY_ALLOWED = {'sendMessage', 'sendDocument', 'getMe', 'getFile'}


@app.route('/api/tg-relay/<method>', methods=['POST'])
def tg_relay(method):
    if not TG_RELAY_SECRET:
        return jsonify({'ok': False,
                        'error': 'TG_RELAY_SECRET is not set on this server'}), 503
    if request.headers.get('X-Relay-Secret', '') != TG_RELAY_SECRET:
        return jsonify({'ok': False, 'error': 'bad relay secret'}), 403
    if method not in TG_RELAY_ALLOWED:
        return jsonify({'ok': False, 'error': f'method not allowed: {method}'}), 403
    if not TELEGRAM_TOKEN:
        return jsonify({'ok': False, 'error': 'TELEGRAM_TOKEN is not set on this server'}), 503

    url = f'{TELEGRAM_API}/{method}'
    try:
        import requests as _req
        if request.files:
            files = {k: (f.filename, f.stream, f.mimetype)
                     for k, f in request.files.items()}
            r = _req.post(url, data=request.form.to_dict(), files=files, timeout=300)
        elif request.is_json:
            r = _req.post(url, json=request.get_json(silent=True) or {}, timeout=90)
        else:
            r = _req.post(url, data=request.form.to_dict(), timeout=90)
    except Exception as e:
        print(f'[TG Relay] {method} failed: {e}')
        return jsonify({'ok': False, 'error': f'{type(e).__name__}: {e}'}), 502

    print(f'[TG Relay] {method} -> {r.status_code}')
    # Pass Telegram's own status through so the caller can tell a bad chat id
    # (400, no point retrying) from a transient failure (5xx, worth retrying).
    return Response(r.content, status=r.status_code,
                    mimetype=r.headers.get('Content-Type', 'application/json'))


@app.route('/api/tg-relay/file/<path:file_path>', methods=['GET'])
def tg_relay_file(file_path):
    """Download a file Telegram has already given a file_path for (getFile).

    Telegram serves file bytes from /file/bot<token>/<file_path>, outside the
    method API, so the generic relay route cannot reach them. Same shared-secret
    guard; size-capped; path validated so it cannot be bent into another URL.
    """
    if not TG_RELAY_SECRET:
        return jsonify({'ok': False,
                        'error': 'TG_RELAY_SECRET is not set on this server'}), 503
    if request.headers.get('X-Relay-Secret', '') != TG_RELAY_SECRET:
        return jsonify({'ok': False, 'error': 'bad relay secret'}), 403
    if not TELEGRAM_TOKEN:
        return jsonify({'ok': False, 'error': 'TELEGRAM_TOKEN is not set on this server'}), 503
    if '..' in file_path or not re.fullmatch(r'[A-Za-z0-9_\-./]+', file_path):
        return jsonify({'ok': False, 'error': 'bad file path'}), 400
    try:
        import requests as _req
        r = _req.get(f'https://api.telegram.org/file/bot{TELEGRAM_TOKEN}/{file_path}',
                     timeout=60, stream=True)
        body = r.raw.read(TG_RELAY_FILE_MAX + 1, decode_content=True)
    except Exception as e:
        print(f'[TG Relay] file failed: {e}')
        return jsonify({'ok': False, 'error': f'{type(e).__name__}'}), 502
    if len(body) > TG_RELAY_FILE_MAX:
        return jsonify({'ok': False, 'error': 'file too large'}), 413
    print(f'[TG Relay] file -> {r.status_code} ({len(body)} bytes)')
    return Response(body, status=r.status_code,
                    mimetype=r.headers.get('Content-Type', 'application/octet-stream'))



# ─────────────────────────────────────────────
# ZENAURA SPACE KEEP-ALIVE
#
# The Zenaura Ops Space on HuggingFace sleeps when idle. cron-job.org's pings
# were not enough to prevent it: a ping on a cold Space only *starts* the wake,
# and the caller gives up at 30s while HF is still booting, so the dispatch
# never fires. Railway is always on, so it pings with a timeout long enough to
# let a cold start finish, and does so often enough that the Space stays warm.
# ─────────────────────────────────────────────

ZENAURA_KEEPALIVE_URL = os.environ.get('ZENAURA_KEEPALIVE_URL', '').strip().rstrip('/')
KEEPALIVE_EVERY_MIN   = int(os.environ.get('KEEPALIVE_EVERY_MIN', 10))
# Generous on purpose: a cold HF Space can take well over a minute to serve its
# first request, and giving up early is exactly the failure we are fixing.
KEEPALIVE_TIMEOUT_S   = int(os.environ.get('KEEPALIVE_TIMEOUT_S', 180))

_KEEPALIVE_STATE = {'last_ok': None, 'last_error': None, 'last_ms': None,
                    'woke_count': 0, 'checks': 0}


def _keepalive_ping():
    """Ping the Space once. Returns (ok, detail, seconds)."""
    import requests as _req
    url = f'{ZENAURA_KEEPALIVE_URL}/api/auto-dispatch/last-run'
    t0 = _ad_time.monotonic()
    try:
        r = _req.get(url, timeout=(10, KEEPALIVE_TIMEOUT_S))
        took = _ad_time.monotonic() - t0
        return (r.status_code < 500), f'HTTP {r.status_code}', took
    except Exception as e:
        return False, f'{type(e).__name__}: {e}', _ad_time.monotonic() - t0


def _keepalive_loop():
    print(f'[KeepAlive] watching {ZENAURA_KEEPALIVE_URL} '
          f'every {KEEPALIVE_EVERY_MIN} min')
    while True:
        ok, detail, took = _keepalive_ping()
        _KEEPALIVE_STATE['checks'] += 1
        _KEEPALIVE_STATE['last_ms'] = int(took * 1000)
        if ok:
            _KEEPALIVE_STATE['last_ok'] = _ad_time.time()
            _KEEPALIVE_STATE['last_error'] = None
            # A slow response means the Space had gone to sleep and this ping
            # woke it. Worth counting: if it keeps climbing, the ping interval
            # is too long for HF's idle timeout.
            if took > 15:
                _KEEPALIVE_STATE['woke_count'] += 1
                print(f'[KeepAlive] woke the Space ({took:.0f}s)')
        else:
            _KEEPALIVE_STATE['last_error'] = detail
            print(f'[KeepAlive] FAILED after {took:.0f}s: {detail}')
            # One immediate retry: the first request to a sleeping Space often
            # errors while the second, moments later, succeeds.
            _ad_time.sleep(20)
            ok2, detail2, took2 = _keepalive_ping()
            if ok2:
                _KEEPALIVE_STATE['last_ok'] = _ad_time.time()
                _KEEPALIVE_STATE['last_error'] = None
                _KEEPALIVE_STATE['woke_count'] += 1
                print(f'[KeepAlive] recovered on retry ({took2:.0f}s)')
            else:
                _KEEPALIVE_STATE['last_error'] = detail2
        _ad_time.sleep(max(KEEPALIVE_EVERY_MIN, 1) * 60)


def _start_keepalive():
    """Start the keep-alive thread, if a target URL is configured."""
    if not ZENAURA_KEEPALIVE_URL:
        print('[KeepAlive] ZENAURA_KEEPALIVE_URL not set — keep-alive disabled')
        return
    t = _ad_threading.Thread(target=_keepalive_loop, daemon=True,
                             name='zenaura-keepalive')
    t.start()


@app.route('/api/keepalive-status', methods=['GET'])
def keepalive_status():
    """Is the Space being kept awake, and when was it last confirmed up?"""
    st = dict(_KEEPALIVE_STATE)
    if st.get('last_ok'):
        st['last_ok_ago_s'] = int(_ad_time.time() - st['last_ok'])
        st['last_ok'] = datetime.datetime.fromtimestamp(
            st['last_ok']).strftime('%d %b %Y, %H:%M')
    st['target'] = ZENAURA_KEEPALIVE_URL or None
    st['every_min'] = KEEPALIVE_EVERY_MIN
    st['enabled'] = bool(ZENAURA_KEEPALIVE_URL)
    return jsonify(st)



@app.route('/api/master-sku-map', methods=['GET'])
def master_sku_map():
    """Return SKU -> ProductName mapping from master SKU file."""
    if not os.path.exists(MASTER_SKU_PATH):
        return jsonify({'error': 'Master SKU not uploaded'}), 404
    try:
        import pandas as pd
        df = pd.read_excel(MASTER_SKU_PATH)
        mapping = {}
        for _, row in df.iterrows():
            sku = str(row.get('SKU', '')).strip()
            p1  = str(row.get('ProductName 1', '')).strip() if pd.notna(row.get('ProductName 1')) else ''
            if sku and p1 and sku != 'nan':
                mapping[sku] = p1
        return jsonify({'mapping': mapping})
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/api/master-status')
def master_status():
    """Check if a master SKU file is stored on the server."""
    exists = os.path.exists(MASTER_SKU_PATH)
    mtime = None
    if exists:
        import datetime
        mtime = datetime.datetime.fromtimestamp(os.path.getmtime(MASTER_SKU_PATH), tz=IST).strftime('%d %b %Y, %H:%M IST')
    return jsonify({'exists': exists, 'updated': mtime})

@app.route('/api/upload-master', methods=['POST'])
def upload_master():
    """Save a new master SKU file, overwriting any existing one."""
    sku_file = request.files.get('sku_csv')
    if not sku_file:
        return jsonify({'error': 'No file provided'}), 400
    sku_file.save(MASTER_SKU_PATH)
    import datetime
    mtime = datetime.datetime.fromtimestamp(os.path.getmtime(MASTER_SKU_PATH), tz=IST).strftime('%d %b %Y, %H:%M IST')
    return jsonify({'ok': True, 'updated': mtime})


@app.route('/api/preflight', methods=['POST'])
def preflight():
    """
    Lightweight pre-sort scan. Called before the user confirms sorting.
    1. Detects accounts + label counts from uploaded PDFs (Feature 1).
    2. Checks for duplicate Order IDs against the 72-hour DB (Feature 2).
    Returns JSON the frontend uses to render confirmation modals.
    """
    req_tmp = tempfile.mkdtemp(prefix='fk_pre_')
    try:
        pdf_files = request.files.getlist('pdfs')
        if not pdf_files:
            return jsonify({'error': 'No PDF files provided'}), 400

        # Save uploads
        pdf_paths = []
        for upload in pdf_files:
            safe_fname = re.sub(r'[^A-Za-z0-9._-]', '_', os.path.basename(upload.filename))
            path = os.path.join(req_tmp, safe_fname)
            upload.save(path)
            pdf_paths.append(path)

        # Scan pages — extract account, order ID per page
        account_counts  = defaultdict(int)           # account -> label count
        account_oid_list = defaultdict(list)         # account -> [oid, ...] (allows dupes)

        for pdf_path in pdf_paths:
            reader = PdfReader(pdf_path)
            for page in reader.pages:
                text    = page.extract_text() or ''
                account = detect_account(text)
                account_counts[account] += 1
                for key in extract_label_keys(text):
                    # key = (order_id, awb) — same OID + different AWB = distinct label
                    account_oid_list[account].append(key)
            del reader
            gc.collect()

        # Detect within-batch duplicates: same (OID, AWB) pair seen more than once
        # Same OID but different AWB = different label = NOT a duplicate
        batch_dupes = {}
        for account, keys in account_oid_list.items():
            seen = set(); dupes = set()
            for key in keys:
                if key in seen:
                    dupes.add(key[0])   # report the OID (AWB implied same)
                seen.add(key)
            if dupes:
                batch_dupes[account] = sorted(dupes)

        # Unique (OID, AWB) keys per account — for DB check extract just OIDs
        # but only flag as DB-dupe if the exact (OID, AWB) combo was sorted before
        account_oids = {acc: set(k[0] for k in keys) for acc, keys in account_oid_list.items()}
        account_keys = {acc: set(keys) for acc, keys in account_oid_list.items()}

        # Check duplicates against 72h DB (stored as OID -> {awb: timestamp})
        db = _load_order_db()
        db_dupes = {}
        for account, keys in account_keys.items():
            existing = db.get(account, {})
            dupes = []
            for oid, awb in keys:
                if oid in existing:
                    # Check if this specific AWB was already sorted
                    stored = existing[oid]
                    if isinstance(stored, dict):
                        if awb in stored:   # exact (OID, AWB) match
                            dupes.append(oid)
                    else:
                        # Legacy format (timestamp only, no AWB stored) — flag by OID
                        dupes.append(oid)
            if dupes:
                db_dupes[account] = sorted(set(dupes))

        # Merge both duplicate sources — batch dupes take priority in the warning
        duplicates = {}
        all_dup_accounts = set(list(batch_dupes.keys()) + list(db_dupes.keys()))
        for account in all_dup_accounts:
            combined = sorted(set(batch_dupes.get(account, []) + db_dupes.get(account, [])))
            duplicates[account] = combined

        # Build account summary in KNOWN_ACCOUNTS order, unknowns appended
        ordered_accounts = []
        for acc in KNOWN_ACCOUNTS:
            if acc in account_counts:
                ordered_accounts.append({
                    'account': acc,
                    'label_count': account_counts[acc],
                    'order_count': len(account_oids[acc]),
                })
        for acc in account_counts:
            if acc not in KNOWN_ACCOUNTS:
                ordered_accounts.append({
                    'account': acc,
                    'label_count': account_counts[acc],
                    'order_count': len(account_oids[acc]),
                })

        return jsonify({
            'accounts':    ordered_accounts,
            'duplicates':  db_dupes,           # only historical — shown in popup
            'batch_dupes': batch_dupes,         # within-batch — auto-excluded silently
            'has_dupes':   bool(db_dupes),      # popup only for historical dupes
            'has_batch_dupes': bool(batch_dupes),
        })

    except Exception as e:
        traceback.print_exc()
        return jsonify({'error': str(e)}), 500
    finally:
        shutil.rmtree(req_tmp, ignore_errors=True)
        gc.collect()

@app.route('/api/sort', methods=['POST'])
def sort_labels():
    # Per-request temp dir — cleaned up on completion regardless of success/failure
    req_tmp = tempfile.mkdtemp(prefix='fk_sort_')
    try:
        pdf_files = request.files.getlist('pdfs')
        if not pdf_files:
            return jsonify({'error': 'No PDF files provided'}), 400
        if not os.path.exists(MASTER_SKU_PATH):
            return jsonify({'error': 'No Master SKU file found on server. Please upload one first.'}), 400

        # Excluded order IDs sent by frontend when user chose "Remove Duplicates"
        # Format: JSON-encoded dict {account: [oid, ...]}
        exclude_raw   = request.form.get('exclude_order_ids', '{}')
        try:
            exclude_map = json.loads(exclude_raw)  # {account: [oid, ...]} — user-chosen DB dupes
        except Exception:
            exclude_map = {}

        batch_exclude_raw = request.form.get('batch_exclude_oids', '{}')
        try:
            batch_exclude_map = json.loads(batch_exclude_raw)  # {account: [oid, ...]} — auto batch dupes
        except Exception:
            batch_exclude_map = {}

        # Only exclude historical dupes chosen by user — within-batch dedup is per-page below
        exclude_oids = set(oid for oids in exclude_map.values() for oid in oids)

        _seen_batch_keys = set()  # tracks (oid_tuple, awb) to keep first occurrence, skip repeats

        # ── Load master SKU (small xlsx, fine in RAM) ──────────────────────────
        with open(MASTER_SKU_PATH, 'rb') as f:
            master = load_sku_master(f.read())
        gc.collect()

        # ── Save uploaded PDFs to per-request temp dir ─────────────────────────
        pdf_paths = []
        for upload in pdf_files:
            # Sanitise filename
            safe_fname = re.sub(r'[^A-Za-z0-9._-]', '_', os.path.basename(upload.filename))
            path = os.path.join(req_tmp, safe_fname)
            upload.save(path)
            pdf_paths.append(path)

        # ── Step 1: Extract text using pypdf (no rendering = low RAM) ──────────
        # pypdf extracts embedded text directly — 10-20x less memory than pdfplumber
        account_pages = defaultdict(list)
        for pdf_path in pdf_paths:
            reader = PdfReader(pdf_path)
            for i, page in enumerate(reader.pages):
                text = page.extract_text() or ''
                account = detect_account(text)
                skus = extract_skus_from_page(text)
                order_ids  = extract_order_ids(text)
                page_awb   = extract_awb(text)
                # Skip page if its OID is in the historical exclude set (user chose to remove)
                if exclude_oids and any(oid in exclude_oids for oid in order_ids):
                    del text
                    continue
                # Within-batch dedup: keep first occurrence of each (oid, awb), skip repeats
                page_key = (tuple(sorted(order_ids)), page_awb)
                if page_key in _seen_batch_keys:
                    del text
                    continue
                _seen_batch_keys.add(page_key)
                account_pages[account].append({
                    'orig_path': pdf_path,
                    'orig_idx': i,
                    'skus': skus,
                    'text': text,
                    'order_ids': order_ids,
                })
                del text
            del reader   # release file handle + internal buffers immediately
            gc.collect()

        # ── Step 2: Per-account: classify → sort → write output PDFs ──────────
        output_files = []
        all_account_data = {}  # {account: {normal, dual, mixed, unknown}} for consolidated

        total_pages = sum(len(v) for v in account_pages.values())
        if not account_pages or total_pages == 0:
            return jsonify({'error': 'All labels were excluded as duplicates. This usually means the uploaded PDFs are identical to each other (same-batch duplicates). Nothing to sort.'}), 400

        for account, pages in account_pages.items():
            account_sku_map = get_account_master(master, account)
            normal, dual, mixed, unknown = classify_pages(pages, account_sku_map)
            sorted_normal = sort_normal(normal)
            sorted_dual   = sort_normal(dual)
            ordered = sorted_normal + sorted_dual + unknown + mixed

            # Store for consolidated PDF
            all_account_data[account] = {
                'normal':  sorted_normal + sorted_dual,
                'dual':    [],   # already merged into normal above
                'mixed':   mixed,
                'unknown': unknown,
            }

            safe_name = re.sub(r'[^A-Za-z0-9_]', '_', account)
            labels_path = os.path.join(req_tmp, f'{safe_name}_sorted_labels.pdf')

            # Build sorted labels PDF one source-PDF at a time to cap peak RAM.
            # We open each source PDF, copy its needed pages, then close it before
            # moving to the next — so at most ONE source PDF is open at a time.
            pages_by_pdf = defaultdict(list)  # {src_path: [(output_pos, page_idx)]}
            for pos, pd_item in enumerate(ordered):
                pages_by_pdf[pd_item['orig_path']].append((pos, pd_item['orig_idx']))

            page_slots = [None] * len(ordered)
            for pdf_src, idx_pairs in pages_by_pdf.items():
                reader = PdfReader(pdf_src)
                for pos, page_idx in idx_pairs:
                    page_slots[pos] = reader.pages[page_idx]
                # NOTE: We intentionally keep reader alive until after writer.write()
                # because pypdf pages hold a reference back to their reader.
                # We collect all readers, write the PDF, then delete them all.
                pages_by_pdf[pdf_src] = (reader, idx_pairs)  # store reader ref

            writer = PdfWriter()
            for page in page_slots:
                writer.add_page(page)
            with open(labels_path, 'wb') as f:
                writer.write(f)

            # Now safe to free everything
            del writer, page_slots
            for pdf_src, (reader, _) in pages_by_pdf.items():
                del reader
            del pages_by_pdf
            gc.collect()

            # Build summary PDF
            summary_path = os.path.join(req_tmp, f'{safe_name}_summary.pdf')
            build_summary_pdf(account, normal, dual, mixed, unknown, account_sku_map, summary_path)

            # Persist to Railway Volume (atomic: copy then rename avoids partial writes)
            persist_labels  = os.path.join(OUTPUT_DIR, f'{safe_name}_labels.pdf')
            persist_summary = os.path.join(OUTPUT_DIR, f'{safe_name}_summary.pdf')
            _atomic_copy(labels_path,  persist_labels)
            _atomic_copy(summary_path, persist_summary)

            # Telegram notification — send both PDFs immediately after persisting
            try:
                tg_notify_sort_done(
                    account=account,
                    total=len(pages),
                    normal_count=len(normal),
                    mixed_count=len(mixed),
                    unknown_count=len(unknown),
                    labels_path=persist_labels,
                    summary_path=persist_summary,
                )
            except Exception as tg_err:
                print(f'[Telegram notify] {tg_err}')

            # Update metadata JSON
            meta = {}
            if os.path.exists(OUTPUTS_META):
                with open(OUTPUTS_META, 'r') as mf:
                    try:
                        meta = json.load(mf)
                    except json.JSONDecodeError:
                        meta = {}
            meta[account] = {
                'timestamp': datetime.datetime.now(tz=IST).strftime('%d %b %Y, %H:%M IST'),
                'total': len(pages),
                'sku_count': len(normal),
                'labels_file': f'{safe_name}_labels.pdf',
                'summary_file': f'{safe_name}_summary.pdf',
            }
            with open(OUTPUTS_META, 'w') as mf:
                json.dump(meta, mf)

            output_files.append({
                'name': account,
                'total': len(pages),
                'sku_count': len(normal),
                'labels_file': f'{safe_name}_labels.pdf',
                'summary_file': f'{safe_name}_summary.pdf',
            })

            # Free page data before next account
            del normal, dual, mixed, unknown, ordered, pages
            gc.collect()

        # ── Step 3: Build consolidated PDF if multiple accounts detected ──────
        active_accounts = [a for a in ACCOUNT_ORDER if a in all_account_data]
        if len(active_accounts) >= 1:
            consolidated_labels_path  = os.path.join(req_tmp, 'consolidated_labels.pdf')
            consolidated_summary_path = os.path.join(req_tmp, 'consolidated_summary.pdf')
            build_consolidated_pdf(all_account_data, consolidated_labels_path)
            build_consolidated_summary_pdf(all_account_data, consolidated_summary_path)

            persist_con_labels  = os.path.join(OUTPUT_DIR, 'consolidated_labels.pdf')
            persist_con_summary = os.path.join(OUTPUT_DIR, 'consolidated_summary.pdf')
            _atomic_copy(consolidated_labels_path,  persist_con_labels)
            _atomic_copy(consolidated_summary_path, persist_con_summary)

            # Update meta with consolidated entry
            meta = {}
            if os.path.exists(OUTPUTS_META):
                with open(OUTPUTS_META, 'r') as mf:
                    try: meta = json.load(mf)
                    except: pass
            meta['__consolidated__'] = {
                'timestamp': datetime.datetime.now(tz=IST).strftime('%d %b %Y, %H:%M IST'),
                'accounts':  active_accounts,
                'labels_file':  'consolidated_labels.pdf',
                'summary_file': 'consolidated_summary.pdf',
            }
            with open(OUTPUTS_META, 'w') as mf:
                json.dump(meta, mf)

        # ── Record sorted Order IDs into 72h DB ──────────────────────────────
        account_sorted_keys = {}
        for account, pages in account_pages.items():
            keys = set()
            for pg in pages:
                awb = extract_awb(pg.get('text', '') or '')
                for oid in pg.get('order_ids', []):
                    keys.add((oid, awb))
            if keys:
                account_sorted_keys[account] = list(keys)
        if account_sorted_keys:
            try:
                _record_order_ids(account_sorted_keys)
            except Exception as db_err:
                print(f'[OrderDB] Failed to record: {db_err}')

        return jsonify({'accounts': output_files})

    except Exception as e:
        traceback.print_exc()
        return jsonify({'error': str(e)}), 500

    finally:
        # Always clean up the per-request temp dir — critical for RAM & disk
        try:
            shutil.rmtree(req_tmp, ignore_errors=True)
        except Exception:
            pass
        gc.collect()


@app.route('/api/debug-pdf', methods=['POST'])
def debug_pdf():
    """Upload one PDF and return raw extracted text per page — for diagnosing SKU extraction."""
    pdf_file = request.files.get('pdf')
    if not pdf_file:
        return jsonify({'error': 'No PDF provided'}), 400
    req_tmp = tempfile.mkdtemp(prefix='fk_dbg_')
    try:
        path = os.path.join(req_tmp, 'debug.pdf')
        pdf_file.save(path)
        reader = PdfReader(path)
        pages_out = []
        for i, page in enumerate(reader.pages[:5]):  # first 5 pages only
            text = page.extract_text() or ''
            lines = text.split('\n')
            pages_out.append({
                'page': i,
                'raw_text': text,
                'lines': lines,
                'account_detected': detect_account(text),
                'skus_found': extract_skus_from_page(text),
            })
        return jsonify({'pages': pages_out})
    finally:
        shutil.rmtree(req_tmp, ignore_errors=True)


# ─────────────────────────────────────────────
# LISTINGS API — FETCH / UPDATE PRICE / UPDATE INVENTORY
# ─────────────────────────────────────────────

@app.route('/api/listings/<account>', methods=['GET'])
def listings_get(account):
    """
    Fetch one page of ACTIVE listings for the given account from Flipkart API.
    Query params:
      - page_id: encrypted page cursor from previous response (omit for first page)
    Step 1: POST /sellers/listings/v3/search  — one page (500 SKUs), returns sku_id + product_id
    Step 2: POST /sellers/listings/v3/details — batches of 10, returns price + inventory
    Returns: { listings, next_page_id, has_more, total_this_page }
    """
    import requests as _req
    account = account.upper().replace('-', ' ')
    if account not in KNOWN_ACCOUNTS:
        return jsonify({'error': f'Unknown account: {account}'}), 400
    page_id = request.args.get('page_id', None) or None   # None means first page
    try:
        token   = fk_get_token(account)
        headers = {
            'Authorization': f'Bearer {token}',
            'Content-Type':  'application/json',
        }

        # ── Step 1: fetch ONE search page (up to 500 sku_ids) ──
        search_url  = f'{FK_API_BASE}/sellers/listings/v3/search'
        payload     = {'filters': {'listing_status': 'ACTIVE'}, 'page_id': page_id}
        r = _req.post(search_url, json=payload, headers=headers, timeout=30)
        if r.status_code != 200:
            return jsonify({'error': f'Flipkart API error [{r.status_code}]: {r.text[:300]}'}), 502
        data = r.json()

        raw_listings = data.get('listings', [])
        sku_entries  = []
        if isinstance(raw_listings, list):
            for item in raw_listings:
                sid = item.get('sku_id') or item.get('skuId', '')
                if sid:
                    pid = item.get('product_id') or item.get('productId', '')
                    sku_entries.append({'sku_id': sid, 'product_id': pid})
            # Log first item keys to understand structure
            if raw_listings:
                print(f'[Listings] search item keys: {list(raw_listings[0].keys())}')
                print(f'[Listings] search sample: sku_id={raw_listings[0].get("sku_id") or raw_listings[0].get("skuId")}, product_id={raw_listings[0].get("product_id") or raw_listings[0].get("productId")}')
        elif isinstance(raw_listings, dict):
            for sid, item in raw_listings.items():
                sku_entries.append({'sku_id': sid, 'product_id': item.get('product_id') or item.get('productId', '')})

        next_page_id = data.get('next_page_id') or None
        has_more     = bool(data.get('has_more')) and bool(next_page_id)

        if not sku_entries:
            return jsonify({'ok': True, 'account': account, 'listings': [],
                            'next_page_id': None, 'has_more': False, 'total_this_page': 0})

        # ── Step 2: fetch details in batches of 10 ──
        details_url = f'{FK_API_BASE}/sellers/listings/v3/details'
        detail_map  = {}
        sku_ids       = [e['sku_id'] for e in sku_entries]
        sku_entry_map = {e['sku_id']: e for e in sku_entries}
        for i in range(0, len(sku_ids), 10):
            batch = sku_ids[i:i+10]
            dr = _req.post(details_url, json={'sku_ids': batch}, headers=headers, timeout=30)
            if dr.status_code == 200:
                raw = dr.json()
                # Log first item to see actual field names
                avail = raw.get('available', {})
                if avail:
                    first_sku, first_det = next(iter(avail.items()))
                    print(f'[Listings] detail keys for {first_sku}: {list(first_det.keys())}')
                    print(f'[Listings] product_id variants: product_id={first_det.get("product_id")}, productId={first_det.get("productId")}, product_Id={first_det.get("product_Id")}')
                for sku_id, det in avail.items():
                    price = det.get('price', {})
                    locs  = det.get('locations', [])
                    stock = sum(loc.get('inventory', 0) for loc in locs if loc.get('status') == 'ENABLED')
                    # Extract dimensions from packages
                    pkgs = det.get('packages', [])
                    dims = {}
                    if pkgs and isinstance(pkgs, list) and pkgs[0].get('dimensions'):
                        d = pkgs[0]['dimensions']
                        dims = {
                            'length':  d.get('length',  0),
                            'breadth': d.get('breadth', 0),
                            'height':  d.get('height',  0),
                            'width':   d.get('width',   0),
                        }
                    detail_map[sku_id] = {
                        'selling_price': price.get('selling_price', ''),
                        'mrp':           price.get('mrp', ''),
                        'mop':           price.get('mop', ''),
                        'stock_count':   stock,
                        'fsn':           det.get('fsn', ''),
                        'locations':     [{'id': loc.get('id',''), 'status': loc.get('status','ENABLED')} for loc in locs],
                        'dimensions':    dims,
                    }

        # ── Merge ──
        listings = []
        for e in sku_entries:
            sid = e['sku_id']
            det = detail_map.get(sid, {})
            listings.append({
                'sku_id':        sid,
                'product_id':    e['product_id'],
                'fsn':           det.get('fsn', ''),
                'selling_price': det.get('selling_price', ''),
                'mrp':           det.get('mrp', ''),
                'mop':           det.get('mop', ''),
                'stock_count':   det.get('stock_count', 0),
                'locations':     det.get('locations', []),
                'dimensions':    det.get('dimensions', {}),
            })

        # Persist SKU dimensions to cache for auto-dispatch use
        dims_cache = _load_sku_dims()
        for row in listings:
            if row.get('dimensions') and row['sku_id']:
                dims_cache[row['sku_id']] = row['dimensions']
        _save_sku_dims(dims_cache)

        return jsonify({
            'ok':             True,
            'account':        account,
            'listings':       listings,
            'next_page_id':   next_page_id,
            'has_more':       has_more,
            'total_this_page': len(listings),
        })
    except RuntimeError as e:
        return jsonify({'error': str(e)}), 500
    except Exception as e:
        traceback.print_exc()
        return jsonify({'error': str(e)}), 500


@app.route('/api/listings/<account>/update-price', methods=['POST'])
def listings_update_price(account):
    """
    Update selling price for one or more SKUs.
    Body: { skus: [{sku_id, product_id, mrp, selling_price}, ...] }
    Batches into groups of 10 (API limit). Returns per-SKU Flipkart status.
    """
    import requests as _req
    account = account.upper().replace('-', ' ')
    if account not in KNOWN_ACCOUNTS:
        return jsonify({'error': f'Unknown account: {account}'}), 400
    body = request.get_json() or {}
    skus = body.get('skus', [])
    if not skus:
        return jsonify({'error': 'No SKUs provided'}), 400
    try:
        token   = fk_get_token(account)
        headers = {'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'}
        url     = f'{FK_API_BASE}/sellers/listings/v3/update/price'
        results = {}
        for i in range(0, len(skus), 10):
            batch   = skus[i:i+10]
            payload = {}
            for s in batch:
                pid = s.get('product_id') or s.get('fsn', '')
                print(f'[PriceUpdate] sku={s["sku_id"]} product_id={repr(pid)} selling_price={s.get("selling_price")}')
                payload[s['sku_id']] = {
                    'product_id': pid,
                    'price': {
                        'mrp':           int(s['mrp']),
                        'selling_price': int(s['selling_price']),
                        'currency':      'INR',
                    }
                }
            r = _req.post(url, json=payload, headers=headers, timeout=30)
            print(f'[UpdateInventory] FK response [{r.status_code}]: {r.text[:500]}')
            if r.status_code == 200:
                results.update(r.json())
            else:
                for s in batch:
                    results[s['sku_id']] = {
                        'status': 'failure',
                        'errors': [{'severity': 'ERROR', 'description': f'HTTP {r.status_code}: {r.text[:200]}'}]
                    }
        return jsonify({'ok': True, 'results': results})
    except RuntimeError as e:
        return jsonify({'error': str(e)}), 500
    except Exception as e:
        traceback.print_exc()
        return jsonify({'error': str(e)}), 500



@app.route('/api/listings/<account>/fetch-active-skus', methods=['POST'])
def fetch_active_skus(account):
    """
    Fetch all active SKUs for an account from FK API.
    Returns list of {sku_id, product_id, locations} for inventory update.
    Optionally filter by product name using master SKU map.
    Body: { product: "Product Name" | "__all__" }
    """
    import requests as _req
    account = account.upper().replace('-', ' ')
    if account not in KNOWN_ACCOUNTS:
        return jsonify({'error': f'Unknown account: {account}'}), 400

    body    = request.get_json() or {}
    product = body.get('product', '__all__')

    try:
        token   = fk_get_token(account)
        headers = {'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'}
        base    = f'{FK_API_BASE}/sellers'

        # Load master SKU map to filter by product if needed
        target_sku_ids = None
        if product != '__all__':
            if not os.path.exists(MASTER_SKU_PATH):
                return jsonify({'error': 'Master SKU file not found — please upload it in the Master SKU tab'}), 404
            with open(MASTER_SKU_PATH, 'rb') as _mf:
                master = load_sku_master(_mf.read())
            acct_map = {}
            for sheet_name, sheet_data in master.items():
                for sku_name, info in sheet_data.items():
                    if info.get('product', '').strip().lower() == product.strip().lower():
                        acct_map[sku_name.strip().lower()] = True
            if not acct_map:
                return jsonify({'error': f'No SKUs found for product "{product}" in Master SKU file'}), 404
            target_sku_ids = set(acct_map.keys())

        # Paginate through FK listings API using same pattern as listings_get route
        search_url  = f'{base}/listings/v3/search'
        details_url = f'{base}/listings/v3/details'
        all_skus    = []
        page_id     = None
        page_num    = 0
        known_loc   = FK_ACCOUNT_LOCATIONS.get(account, '')  # fallback location ID

        while True:
            page_num += 1
            payload = {'filters': {'listing_status': 'ACTIVE'}, 'page_id': page_id}
            r = _req.post(search_url, json=payload, headers=headers, timeout=30)
            if r.status_code != 200:
                return jsonify({'error': f'FK listings API error [{r.status_code}]: {r.text[:200]}'}), 502
            data = r.json()
            raw = data.get('listings', [])
            sku_entries = []
            if isinstance(raw, list):
                for item in raw:
                    sid = (item.get('sku_id') or item.get('skuId') or '').strip()
                    if not sid:
                        continue
                    if target_sku_ids and sid.lower() not in target_sku_ids:
                        continue
                    pid = item.get('product_id') or item.get('productId') or ''
                    sku_entries.append({'sku_id': sid, 'product_id': pid})
            elif isinstance(raw, dict):
                for sid, item in raw.items():
                    if target_sku_ids and sid.lower() not in target_sku_ids:
                        continue
                    sku_entries.append({'sku_id': sid, 'product_id': item.get('product_id') or ''})

            # Fetch details (locations, product_id) in batches of 10
            for i in range(0, len(sku_entries), 10):
                batch_ids = [e['sku_id'] for e in sku_entries[i:i+10]]
                det_r = _req.post(details_url, json={'sku_ids': batch_ids}, headers=headers, timeout=30)
                if det_r.status_code == 200:
                    det_data = det_r.json()
                    det_listings = det_data.get('listings', [])
                    # Log first item to understand structure
                    if det_listings and page_num == 1 and i == 0:
                        first = det_listings[0] if isinstance(det_listings, list) else next(iter(det_listings.values()), {})
                        print(f'[FetchActiveSKUs] details sample keys: {list(first.keys()) if isinstance(first, dict) else type(first)}')
                        print(f'[FetchActiveSKUs] locations in first item: {first.get("locations") if isinstance(first, dict) else "n/a"}')
                    if isinstance(det_listings, list):
                        det_map = {}
                        for d in det_listings:
                            sid = d.get('sku_id') or d.get('skuId') or ''
                            if sid:
                                det_map[sid] = d
                        for e in sku_entries[i:i+10]:
                            d = det_map.get(e['sku_id'], {})
                            locs = d.get('locations', [])
                            if not locs and known_loc:
                                locs = [{'id': known_loc}]
                            all_skus.append({
                                'sku_id':     e['sku_id'],
                                'product_id': d.get('product_id') or d.get('productId') or d.get('fsn') or e['product_id'],
                                'locations':  locs,
                            })
                    elif isinstance(det_listings, dict):
                        for e in sku_entries[i:i+10]:
                            d = det_listings.get(e['sku_id'], {})
                            locs = d.get('locations', [])
                            if not locs and known_loc:
                                locs = [{'id': known_loc}]
                            all_skus.append({
                                'sku_id':     e['sku_id'],
                                'product_id': d.get('product_id') or d.get('productId') or d.get('fsn') or e['product_id'],
                                'locations':  locs,
                            })
                else:
                    # Details failed — use known location ID as fallback
                    for e in sku_entries[i:i+10]:
                        locs = [{'id': known_loc}] if known_loc else []
                        all_skus.append({'sku_id': e['sku_id'], 'product_id': e['product_id'], 'locations': locs})

            page_id  = data.get('next_page_id') or None
            has_more = bool(data.get('has_more')) and bool(page_id)
            if not has_more or page_num > 50:
                break

        print(f'[FetchActiveSKUs] {account} product={product!r}: found {len(all_skus)} active SKUs')
        return jsonify({'ok': True, 'skus': all_skus, 'count': len(all_skus)})

    except RuntimeError as e:
        return jsonify({'error': str(e)}), 500
    except Exception as e:
        traceback.print_exc()
        return jsonify({'error': str(e)}), 500

@app.route('/api/listings/<account>/update-inventory', methods=['POST'])
def listings_update_inventory(account):
    """
    Update stock count for one or more SKUs.
    Body: { skus: [{sku_id, stock_count}, ...] }
    Batches into groups of 10. Returns per-SKU Flipkart status.
    """
    import requests as _req
    account = account.upper().replace('-', ' ')
    if account not in KNOWN_ACCOUNTS:
        return jsonify({'error': f'Unknown account: {account}'}), 400
    body = request.get_json() or {}
    skus = body.get('skus', [])
    if not skus:
        return jsonify({'error': 'No SKUs provided'}), 400
    try:
        token   = fk_get_token(account)
        headers = {'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'}
        url     = f'{FK_API_BASE}/sellers/listings/v3/update/inventory'
        results = {}
        for i in range(0, len(skus), 10):
            batch   = skus[i:i+10]
            payload = {}
            for s in batch:
                loc_list = s.get('locations') or []
                if loc_list:
                    locations = [{'id': loc['id'], 'inventory': int(s['stock_count'])} for loc in loc_list]
                elif s.get('account_location'):
                    locations = [{'id': s['account_location'], 'inventory': int(s['stock_count'])}]
                else:
                    locations = [{'id': 'default', 'inventory': int(s['stock_count'])}]
                payload[s['sku_id']] = {
                    'product_id': s.get('product_id', ''),
                    'locations':  locations,
                }
            print(f'[UpdateInventory] calling {url} with {len(batch)} SKUs, payload keys: {list(payload.keys())}')
            try:
                r = _req.post(url, json=payload, headers=headers, timeout=60)
                print(f'[UpdateInventory] FK response [{r.status_code}]: {r.text[:500]}')
                if r.status_code == 200:
                    results.update(r.json())
                else:
                    for s in batch:
                        results[s['sku_id']] = {
                            'status': 'failure',
                            'errors': [{'severity': 'ERROR', 'description': f'HTTP {r.status_code}: {r.text[:200]}'}]
                        }
            except Exception as batch_err:
                print(f'[UpdateInventory] batch error: {batch_err}')
                for s in batch:
                    results[s['sku_id']] = {
                        'status': 'failure',
                        'errors': [{'severity': 'ERROR', 'description': str(batch_err)}]
                    }
        return jsonify({'ok': True, 'results': results})
    except RuntimeError as e:
        return jsonify({'error': str(e)}), 500
    except Exception as e:
        traceback.print_exc()
        return jsonify({'error': str(e)}), 500


@app.route('/api/listings/<account>/by-skus', methods=['POST'])
def listings_by_skus(account):
    """
    Fetch listing details for a specific list of SKU IDs.
    Body: { sku_ids: [...] }
    Calls /listings/v3/details in batches of 10.
    Used by the product filter to load only the relevant SKUs.
    """
    import requests as _req
    account = account.upper().replace('-', ' ')
    if account not in KNOWN_ACCOUNTS:
        return jsonify({'error': f'Unknown account: {account}'}), 400
    body              = request.get_json() or {}
    sku_ids           = body.get('sku_ids', [])
    known_product_ids = body.get('known_product_ids', {})
    if not sku_ids:
        return jsonify({'ok': True, 'listings': [], 'total': 0})
    try:
        token   = fk_get_token(account)
        headers = {'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'}
        details_url = f'{FK_API_BASE}/sellers/listings/v3/details'
        detail_map  = {}
        for i in range(0, len(sku_ids), 10):
            batch = sku_ids[i:i+10]
            dr = _req.post(details_url, json={'sku_ids': batch}, headers=headers, timeout=30)
            if dr.status_code == 200:
                raw = dr.json()
                # Log first item to see actual field names
                avail = raw.get('available', {})
                if avail:
                    first_sku, first_det = next(iter(avail.items()))
                    print(f'[Listings] detail keys for {first_sku}: {list(first_det.keys())}')
                    print(f'[Listings] product_id variants: product_id={first_det.get("product_id")}, productId={first_det.get("productId")}, product_Id={first_det.get("product_Id")}')
                for sku_id, det in avail.items():
                    price = det.get('price', {})
                    locs  = det.get('locations', [])
                    stock = sum(loc.get('inventory', 0) for loc in locs if loc.get('status') == 'ENABLED')
                    detail_map[sku_id] = {
                        'selling_price': price.get('selling_price', ''),
                        'mrp':           price.get('mrp', ''),
                        'mop':           price.get('mop', ''),
                        'stock_count':   stock,
                        'fsn':           det.get('fsn', ''),
                        'locations':     [{'id': loc.get('id', '')} for loc in locs],
                        'product_id':    det.get('product_id', '') or det.get('fsn', '') or known_product_ids.get(sku_id, ''),
                    }
        # For SKUs still missing product_id, do a quick search call to get it
        missing = [s for s in sku_ids if not (detail_map.get(s, {}).get('product_id') or detail_map.get(s, {}).get('fsn') or known_product_ids.get(s))]
        search_pid_map = {}
        if missing:
            try:
                sr = _req.post(f'{FK_API_BASE}/sellers/listings/v3/search',
                               json={'listing_status': 'ACTIVE', 'sku_ids': missing},
                               headers=headers, timeout=30)
                if sr.status_code == 200:
                    for item in sr.json().get('listings', []):
                        sid = item.get('sku_id') or item.get('skuId', '')
                        pid = item.get('product_id') or item.get('productId', '')
                        if sid and pid:
                            search_pid_map[sid] = pid
                            print(f'[Listings] search fallback product_id for {sid}: {pid}')
            except Exception as se:
                print(f'[Listings] search fallback error: {se}')

        listings = []
        for sku_id in sku_ids:
            det = detail_map.get(sku_id, {})
            listings.append({
                'sku_id':        sku_id,
                'product_id':    det.get('product_id', '') or det.get('fsn', '') or known_product_ids.get(sku_id, '') or search_pid_map.get(sku_id, ''),
                'fsn':           det.get('fsn', ''),
                'selling_price': det.get('selling_price', ''),
                'mrp':           det.get('mrp', ''),
                'mop':           det.get('mop', ''),
                'stock_count':   det.get('stock_count', 0),
                'locations':     det.get('locations', []),
            })
        return jsonify({'ok': True, 'listings': listings, 'total': len(listings)})
    except RuntimeError as e:
        return jsonify({'error': str(e)}), 500
    except Exception as e:
        traceback.print_exc()
        return jsonify({'error': str(e)}), 500


# ─────────────────────────────────────────────
# AUTO-DISPATCH PIPELINE
# Runs on cron: 8:30am, 11:30am, 2pm, 5pm IST
# For Cutest Club only (the only API-configured account).
#
# Flow:
#   1. Fetch all APPROVED shipments
#   2. Trigger label generation (pack) with default/existing dimensions
#   3. Download combined labels PDF from API
#   4. Run through Label Sorter pipeline → save to OUTPUT_DIR
#   5. Mark all as READY_TO_DISPATCH
#   6. Telegram notification + update OUTPUTS_META
# ─────────────────────────────────────────────

# Per-account warehouse location IDs
FK_ACCOUNT_LOCATIONS = {
    'CUTEST CLUB': 'LOC87f71f39207645b9b9427c976d4a7da1',
    'EONSPARK':    'LOCa88ab8bb82be46448032a763dae65944',
    'REFRESHWAVE': 'LOC72055fcc84a143b897334c99c03e1ef8',
    'HELLOHI':     'LOC11f1ba2fca9c4b15bb24cedd5a1a2955',
}
# Accounts enabled for auto-dispatch (those with API credentials configured)
FK_DISPATCH_ACCOUNTS = [a for a in KNOWN_ACCOUNTS if _fk_credentials(a)[0]]

# ── Per-account concurrency guard for auto-dispatch ──────────────────────────
# A dispatch run for one account must never overlap another run for the SAME
# account. This has happened in production: the cron (±10 min window, fired
# every 30 min) and/or a manual "run now" triggered two parallel runs 8s apart,
# and the second run tried to pack shipments the first had already packed —
# every one came back INVALID_PACK_REQUEST ("Packed 0, Errors: N"). No orders
# were lost that time (the first run's RTD succeeded), but overlapping runs can
# also interfere with label download / RTD, producing the sporadic errors the
# ground team reports. This lock makes a concurrent run for a busy account skip
# cleanly with a clear log line instead of running in parallel.
#
# In-process threading locks are sufficient because Railway runs this as a
# single process; all trigger paths (manual endpoint, cron endpoint, background
# threads) share this module's memory. A wall-clock stamp is kept purely for
# observability / debugging — the lock itself is the real guard.
import threading as _ad_threading
import time as _ad_time
_AD_LOCKS      = {a: _ad_threading.Lock() for a in KNOWN_ACCOUNTS}
_AD_RUNNING_AT = {}   # account -> epoch seconds when current run started (debug only)

# In-memory "last run" record per account, for the UI status panel. This is
# deliberately NOT persisted — it shows only the most recent run per account and
# is wiped on redeploy/restart (acceptable: the panel answers "did the last run
# work / when did labels become available", not long-term history). Shape:
#   { account: {status, started_ist, finished_ist, packed, rtd, total,
#                missing_labels, skipped, error, pack_errors, rtd_errors} }
# status ∈ {'running','ok','skipped','error'}.
_AD_LAST_RUN = {}
_AD_LAST_RUN_LOCK = _ad_threading.Lock()   # guards dict mutation only (fast)

def _ad_record(account, **fields):
    """Merge fields into the last-run record for an account (thread-safe)."""
    with _AD_LAST_RUN_LOCK:
        rec = _AD_LAST_RUN.setdefault(account, {})
        rec.update(fields)

def _fk_auto_dispatch_guarded(account=None):
    """
    Concurrency-safe wrapper around _fk_auto_dispatch(). Acquires a per-account
    lock without blocking; if the account is already mid-dispatch, skips this
    run and returns a clear 'skipped' result rather than running concurrently.
    The healthy path (no overlap) behaves exactly like calling the core function
    directly. Also records a lightweight in-memory "last run" summary per account
    for the UI status panel.
    """
    acct = account or 'CUTEST CLUB'
    lock = _AD_LOCKS.get(acct)
    if lock is None:
        # Unknown/unconfigured account — no lock defined; fall through unguarded
        # (the core function will return its own 'no location configured' error).
        return _fk_auto_dispatch(account=account)

    # Non-blocking acquire: if we can't get it, another run for this account is
    # already in progress — skip rather than queue/overlap.
    if not lock.acquire(blocking=False):
        started = _AD_RUNNING_AT.get(acct)
        running_for = (int(_ad_time.time() - started) if started else None)
        print(f'[AutoDispatch] SKIPPED {acct} — a dispatch run is already in '
              f'progress'
              + (f' (running for ~{running_for}s)' if running_for is not None else ''))
        return {
            'ok':      True,
            'skipped': True,
            'reason':  'dispatch already in progress for this account',
            'account': acct,
        }
    try:
        _AD_RUNNING_AT[acct] = _ad_time.time()
        _ad_record(acct, status='running',
                   started_ist=datetime.datetime.now(tz=IST).strftime('%d %b, %H:%M:%S IST'),
                   finished_ist=None, skipped=False, error=None)
        result = _fk_auto_dispatch(account=account)
        # Record the outcome from the core function's return dict.
        if isinstance(result, dict) and result.get('ok'):
            _ad_record(acct, status='ok',
                       finished_ist=datetime.datetime.now(tz=IST).strftime('%d %b, %H:%M:%S IST'),
                       total=result.get('total'),
                       packed=result.get('packed'),
                       rtd=result.get('rtd'),
                       missing_labels=result.get('missing_labels'),
                       pack_errors=result.get('pack_errors', []),
                       rtd_errors=result.get('rtd_errors', []),
                       error=None)
        else:
            _ad_record(acct, status='error',
                       finished_ist=datetime.datetime.now(tz=IST).strftime('%d %b, %H:%M:%S IST'),
                       error=(result.get('error') if isinstance(result, dict) else str(result)))
        return result
    except Exception as e:
        _ad_record(acct, status='error',
                   finished_ist=datetime.datetime.now(tz=IST).strftime('%d %b, %H:%M:%S IST'),
                   error=f'{type(e).__name__}: {e}')
        raise
    finally:
        _AD_RUNNING_AT.pop(acct, None)
        lock.release()

# Default package dimensions for orders with no pre-existing dimensions
FK_DEFAULT_DIMS   = {'length': 10, 'breadth': 5, 'height': 5, 'weight': 0.2}  # weight in kg, L/B/H in cm
FK_SKU_DIMS_PATH  = os.path.join(_data_dir, 'sku_dimensions.json')

def _load_sku_dims():
    """Load SKU→dimensions map from persistent cache."""
    if os.path.exists(FK_SKU_DIMS_PATH):
        try:
            with open(FK_SKU_DIMS_PATH) as f:
                return json.load(f)
        except Exception:
            pass
    return {}

def _save_sku_dims(dims_map):
    """Persist SKU→dimensions map."""
    with open(FK_SKU_DIMS_PATH, 'w') as f:
        json.dump(dims_map, f)

# ── Cron schedule config — stored in /data so editable at runtime ────────────
CRON_CONFIG_PATH = os.path.join(_data_dir, 'cron_config.json')
CRON_DEFAULT = {
    'enabled': True,
    'times':   ['08:30', '11:30', '14:00', '17:00'],  # IST, HH:MM 24h
}
CRON_WINDOW_MINUTES = 10   # fire if within ±10 min of a scheduled time

def _load_cron_config():
    if not os.path.exists(CRON_CONFIG_PATH):
        return CRON_DEFAULT.copy()
    try:
        with open(CRON_CONFIG_PATH) as f:
            cfg = json.load(f)
        # Ensure required keys exist
        cfg.setdefault('enabled', True)
        cfg.setdefault('times',   CRON_DEFAULT['times'])
        return cfg
    except Exception:
        return CRON_DEFAULT.copy()

def _save_cron_config(cfg):
    tmp = CRON_CONFIG_PATH + '.tmp'
    with open(tmp, 'w') as f:
        json.dump(cfg, f)
    os.replace(tmp, CRON_CONFIG_PATH)

def _cron_should_fire(cfg):
    """Return True if current IST time is within CRON_WINDOW_MINUTES of any configured time."""
    if not cfg.get('enabled'):
        return False
    now  = datetime.datetime.now(tz=IST)
    now_minutes = now.hour * 60 + now.minute
    for t in cfg.get('times', []):
        try:
            h, m = map(int, t.split(':'))
            sched_minutes = h * 60 + m
            if abs(now_minutes - sched_minutes) <= CRON_WINDOW_MINUTES:
                return True
        except Exception:
            continue
    return False


@app.route('/api/auto-dispatch/cron-config', methods=['GET'])
def cron_config_get():
    """Return current cron schedule config."""
    return jsonify(_load_cron_config())

@app.route('/api/auto-dispatch/cron-config', methods=['POST'])
def cron_config_save():
    """Save cron schedule config. PIN protected."""
    body = request.get_json() or {}
    if body.get('pin') != '848424':
        return jsonify({'error': 'Invalid PIN'}), 403
    times   = body.get('times', [])
    enabled = bool(body.get('enabled', True))
    # Validate: 1–6 times, each HH:MM format
    if not (1 <= len(times) <= 6):
        return jsonify({'error': 'Must have between 1 and 6 times.'}), 400
    for t in times:
        try:
            h, m = map(int, t.split(':'))
            if not (0 <= h <= 23 and 0 <= m <= 59):
                raise ValueError()
        except Exception:
            return jsonify({'error': f'Invalid time format: {t}. Use HH:MM (24h).'}), 400
    cfg = {'enabled': enabled, 'times': times}
    _save_cron_config(cfg)
    return jsonify({'ok': True, 'config': cfg})


def _orderids_present_in_label_parts(pdf_parts):
    """
    Read-only: parse the downloaded label PDF byte-blobs and return
        (set_of_order_ids_found, total_pages, pages_with_text)
    Used to verify that every packed shipment's label is actually present in the
    downloaded PDF before attempting RTD. No side effects — only reads bytes.
    """
    present = set()
    total_pages = 0
    pages_with_text = 0
    for pdf_bytes in pdf_parts:
        try:
            rdr = PdfReader(io.BytesIO(pdf_bytes))
            for page in rdr.pages:
                total_pages += 1
                txt = page.extract_text() or ''
                if txt.strip():
                    pages_with_text += 1
                for oid in extract_order_ids(txt):
                    present.add(oid)
            del rdr
        except Exception as e:
            print(f'[AutoDispatch] Coverage parse error: {e}')
    return present, total_pages, pages_with_text


def _fk_auto_dispatch(account=None):
    """
    Core auto-dispatch pipeline for a single account.
    Fetches all APPROVED shipments, packs them, downloads labels, marks RTD.
    """
    import requests as _req

    if account is None:
        account = 'CUTEST CLUB'
    location = FK_ACCOUNT_LOCATIONS.get(account, '')
    if not location:
        return {'ok': False, 'error': f'No location ID configured for {account}'}

    try:
        token   = fk_get_token(account)
    except RuntimeError as e:
        return {'ok': False, 'error': str(e)}

    headers = {'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'}
    base    = FK_API_BASE + '/sellers'

    # ── Step 1: Fetch all APPROVED shipments ──────────────────────────────────
    approved_shipments = []   # list of {shipmentId, subShipments}
    next_url = f'{base}/v3/shipments/filter/'
    payload  = {
        'filter': {
            'type':       'preDispatch',
            'states':     ['APPROVED'],
            'locationId': location,
            # Only orders whose dispatch window has opened (excludes Upcoming Orders)
            'dispatchAfterDate': {
                'from': '2000-01-01T00:00:00+05:30',
                'to':   datetime.datetime.now(tz=IST).strftime('%Y-%m-%dT%H:%M:%S+05:30'),
            },
        },
        'pagination': {'pageSize': 20},
    }
    now_ist = datetime.datetime.now(tz=IST)
    fetched = 0
    while next_url and fetched < 2000:
        try:
            r = (_req.post(next_url, json=payload, headers=headers, timeout=30)
                 if next_url.endswith('/filter/')
                 else _req.get(next_url, headers=headers, timeout=30))
            if r.status_code != 200:
                return {'ok': False, 'error': f'Shipment filter failed [{r.status_code}]: {r.text[:200]}'}
            data = r.json()
            for s in data.get('shipments', []):
                # NOTE: a client-side skip used to drop any order whose dispatchByDate
                # (the dispatch DEADLINE) was tomorrow-or-later. That was removed
                # intentionally — the team wants to dispatch next-day-due orders early
                # (e.g. in the afternoon) to lighten the next morning's load.
                #
                # This is safe because the server-side filter above already restricts
                # results to dispatchAfterDate <= now, i.e. only orders whose dispatch
                # WINDOW has actually opened. The old skip conflated the deadline with
                # the window-open date and blocked orders that were already dispatchable.
                approved_shipments.append(s)
                fetched += 1
            if not data.get('hasMore') or not data.get('nextPageUrl'):
                break
            raw_next = data['nextPageUrl']
            # Flipkart sometimes returns a relative path — prepend base if needed
            if raw_next.startswith('/'):
                next_url = f'{FK_API_BASE}/sellers{raw_next}' if not raw_next.startswith('/sellers') else f'{FK_API_BASE}{raw_next}'
            elif not raw_next.startswith('http'):
                next_url = f'{FK_API_BASE}/sellers/{raw_next}'
            else:
                next_url = raw_next
            payload  = None   # subsequent pages use GET to nextPageUrl
        except Exception as e:
            return {'ok': False, 'error': f'Shipment filter error: {e}'}

    if not approved_shipments:
        return {'ok': True, 'message': 'No APPROVED shipments found — nothing to process.',
                'total': 0, 'packed': 0, 'rtd': 0}


    print(f'[AutoDispatch] Found {len(approved_shipments)} APPROVED shipments for {account}')

    # ── Step 2: Pack (trigger label generation) in batches of 25 ─────────────
    import time as _time   # needed for pack-batch retry backoff
    pack_url   = f'{base}/v3/shipments/labels'
    shipment_ids_packed = []
    pack_errors = []

    # Product → GST rate mapping (IGST %)
    # All products default to 5% except the ones listed below
    FK_PRODUCT_TAX_RATES = {
        'Japanese Massager':          18,
        'Retinal Shot':               18,
        'Perfectx':                   18,
        'Bee Venom Cream':            18,
    }
    FK_DEFAULT_TAX_RATE = 5

    # Build SKU → product name map from Master SKU file for tax rate lookup
    sku_to_product = {}
    if os.path.exists(MASTER_SKU_PATH):
        try:
            with open(MASTER_SKU_PATH, 'rb') as f:
                _master = load_sku_master(f.read())
            _acct_master = get_account_master(_master, account)
            for _sku, _info in _acct_master.items():
                if _info.get('product'):
                    sku_to_product[_sku] = _info['product'].strip().title()
        except Exception as _me:
            print(f'[AutoDispatch] Master SKU load failed: {_me}')

    for i in range(0, len(approved_shipments), 25):
        batch = approved_shipments[i:i+25]
        pack_payload = {'shipments': []}
        now_iso = datetime.datetime.now(datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.000Z')
        for s in batch:
            sid        = s.get('shipmentId') or s.get('shipment_id', '')
            order_items = s.get('orderItems', [])

            # Build invoices — one entry per unique orderId in this shipment
            seen_orders = {}
            for item in order_items:
                oid = item.get('orderId', '')
                if oid and oid not in seen_orders:
                    seen_orders[oid] = True
            # Generate invoice numbers in format LWAABB427XXXXXXX
            import random as _rand
            invoices = []
            for oid in seen_orders:
                inv_num = f'LWAABB427{_rand.randint(1000000, 9999999)}'
                invoices.append({'orderId': oid, 'invoiceDate': now_iso[:10], 'invoiceNumber': inv_num})

            # Build taxItems — one entry per orderItem with correct GST rate per product
            tax_items = []
            for item in order_items:
                oiid     = item.get('orderItemId', '')
                qty      = int(item.get('quantity', 1))
                price    = float((item.get('priceComponents') or {}).get('sellingPrice') or 0)
                sku_raw  = item.get('sku', '')
                sku_clean = re.sub(r'^"""SKU:|"""$', '', sku_raw).strip().strip('"')
                # Resolve product name via master SKU map
                product  = sku_to_product.get(sku_clean, '')
                if not product:
                    stripped = re.sub(r'\s*(Pack\s*\d+\w*|PCK\d*|\d+\s*PCK)\s*$', '', sku_clean, flags=re.IGNORECASE).strip()
                    product  = sku_to_product.get(stripped, stripped)
                # Look up tax rate from mapping
                tax_rate = int(FK_PRODUCT_TAX_RATES.get(product, FK_DEFAULT_TAX_RATE))
                print(f'[AutoDispatch] SKU "{sku_clean}" → product "{product}" → taxRate {tax_rate}%')
                if oiid:
                    tax_items.append({
                        'orderItemId': oiid,
                        'taxRate':     int(tax_rate),
                        'quantity':    qty,
                        # purchasePrice intentionally omitted — only for refurbished products
                    })

            # Build sub-shipment entries using the subShipmentId returned by Flipkart API
            # e.g. "SS-1", "SS-2" — these are the correct IDs for the pack API, NOT the shipmentId UUID
            # Load SKU dimensions cache for lookup
            sku_dims_cache = _load_sku_dims()

            # Get SKU IDs from this shipment's order items
            # FK API returns field as 'sku' (confirmed from orderItem keys log)
            shipment_skus = list({
                item.get('sku') or item.get('skuId') or item.get('sku_id') or item.get('sellerSKUId') or ''
                for item in s.get('orderItems', [])
                if item.get('sku') or item.get('skuId') or item.get('sku_id') or item.get('sellerSKUId')
            })
            # Log order IDs being packed for traceability
            for _item in order_items:
                print(f'[AutoDispatch] Packing orderId={_item.get("orderId")} orderItemId={_item.get("orderItemId")} sku={_item.get("sku")}')
            print(f'[AutoDispatch] shipment_skus resolved: {shipment_skus}')

            def _get_dims_for_shipment(sku_list):
                """Get dimensions: subShipment packages → SKU cache → default."""
                # Try subShipment packages first (FK filter API returns dims here)
                for sub in s.get('subShipments', []):
                    pkgs = sub.get('packages', [])
                    if pkgs and pkgs[0].get('dimensions'):
                        pd = pkgs[0]['dimensions']
                        return {
                            'length':  int(pd.get('length',  FK_DEFAULT_DIMS['length'])),
                            'breadth': int(pd.get('breadth', FK_DEFAULT_DIMS['breadth'])),
                            'height':  int(pd.get('height',  FK_DEFAULT_DIMS['height'])),
                            'weight':  float(pd.get('weight', FK_DEFAULT_DIMS['weight'])),
                        }
                # Legacy: try top-level packages
                pkgs = s.get('packages', [])
                if pkgs and pkgs[0].get('dimensions'):
                    pd = pkgs[0]['dimensions']
                    return {
                        'length':  int(pd.get('length',  FK_DEFAULT_DIMS['length'])),
                        'breadth': int(pd.get('breadth', FK_DEFAULT_DIMS['breadth'])),
                        'height':  int(pd.get('height',  FK_DEFAULT_DIMS['height'])),
                        'weight':  float(pd.get('weight', FK_DEFAULT_DIMS['weight'])),
                    }
                # Try SKU dimensions cache
                for sku in sku_list:
                    if sku in sku_dims_cache and sku_dims_cache[sku]:
                        d = sku_dims_cache[sku]
                        print(f'[AutoDispatch] Using cached dims for {sku}: {d}')
                        return {
                            'length':  int(d.get('length',  FK_DEFAULT_DIMS['length'])),
                            'breadth': int(d.get('breadth', FK_DEFAULT_DIMS['breadth'])),
                            'height':  int(d.get('height',  FK_DEFAULT_DIMS['height'])),
                            'weight':  float(d.get('weight', FK_DEFAULT_DIMS['weight'])),
                        }
                print(f'[AutoDispatch] No cached dims found for SKUs {sku_list}, using defaults')
                return FK_DEFAULT_DIMS.copy()

            sub_shipments = []
            for sub in s.get('subShipments', []):
                sub_id = sub.get('subShipmentId', '')
                # Get packageId from the first package in this subShipment (required by FK pack API)
                pkgs = sub.get('packages', [])
                pkg_id = pkgs[0].get('packageId', '') if pkgs else ''
                # Use dims from FK's own package data if available, else SKU cache, else defaults
                dims = _get_dims_for_shipment(shipment_skus)
                if sub_id:
                    entry = {
                        'subShipmentId': sub_id,
                        'dimensions':    dims,
                    }
                    sub_shipments.append(entry)

            # Fallback: if no subShipments in API response, use SS-1
            if not sub_shipments:
                sub_shipments = [{
                    'subShipmentId': 'SS-1',
                    'dimensions':    _get_dims_for_shipment(shipment_skus),
                }]

            pack_payload['shipments'].append({
                'shipmentId':   sid,
                'locationId':   s.get('locationId', location),
                'subShipments': sub_shipments,
                'invoices':     invoices,
                'taxItems':     tax_items,
            })
        # Log shipment states before packing
        sids_in_batch = [s.get('shipmentId','') for s in batch]
        batch_num = i // 25 + 1
        print(f'[AutoDispatch] Packing shipments: {sids_in_batch}')
        print(f'[AutoDispatch] Their states: {[s.get("orderItems",[{}])[0].get("status","?") if s.get("orderItems") else "?" for s in batch]}')
        print(f'[AutoDispatch] Pack payload batch {batch_num}: {json.dumps(pack_payload)}')

        # Pack with retry on TRANSIENT Flipkart failures (502/503/504/429, or
        # connection/read timeouts). A single 502 here used to silently drop a
        # whole batch (~25 orders) for the run; retrying the same batch recovers
        # them. Non-transient responses (e.g. 4xx other than 429) are NOT retried
        # because they won't succeed on a repeat. Healthy batches succeed on the
        # first attempt, so this adds no delay to the normal path.
        _PACK_RETRY_STATUSES = {429, 500, 502, 503, 504}
        _PACK_MAX_ATTEMPTS   = 3
        batch_done = False
        last_transient = None
        for pk_attempt in range(1, _PACK_MAX_ATTEMPTS + 1):
            if pk_attempt > 1:
                backoff = 5 * (pk_attempt - 1)   # 5s, then 10s
                print(f'[AutoDispatch] Pack batch {batch_num} retry {pk_attempt}/{_PACK_MAX_ATTEMPTS} '
                      f'after {backoff}s (last: {last_transient})...')
                _time.sleep(backoff)
            try:
                r = _req.post(pack_url, json=pack_payload, headers=headers, timeout=60)
                print(f'[AutoDispatch] Pack response {r.status_code}: {r.text[:500]}')
                if r.status_code == 200:
                    resp_json = r.json()
                    print(f'[AutoDispatch] Pack batch {batch_num} response: {json.dumps(resp_json)[:300]}')
                    for result in resp_json.get('shipments', []):
                        status = result.get('status', '').upper()
                        if status in ('SUCCESS', 'PACKED', ''):
                            shipment_ids_packed.append(result['shipmentId'])
                        else:
                            # Per-shipment failure (e.g. already packed/invalid) —
                            # genuine, not transient; do not retry the batch.
                            pack_errors.append(f"{result['shipmentId']}: {result.get('errorMessage','')}")
                    # If API returned empty shipments list, all succeeded — add original IDs
                    if not resp_json.get('shipments'):
                        for s in batch:
                            sid = s.get('shipmentId') or s.get('shipment_id', '')
                            if sid:
                                shipment_ids_packed.append(sid)
                    batch_done = True
                    break
                elif r.status_code in _PACK_RETRY_STATUSES:
                    last_transient = f'HTTP {r.status_code}'
                    continue   # transient — retry the same batch
                else:
                    # Non-transient HTTP error — won't fix on retry
                    pack_errors.append(f'Batch {batch_num} HTTP {r.status_code}: {r.text[:150]}')
                    batch_done = True
                    break
            except Exception as e:
                last_transient = str(e)
                print(f'[AutoDispatch] Pack batch {batch_num} attempt {pk_attempt} exception: {e}')
                continue   # connection/read timeout — retry the same batch
        if not batch_done:
            # Exhausted all retries on a transient failure — these orders are left
            # APPROVED and will be picked up by the next run.
            print(f'[AutoDispatch] Pack batch {batch_num} FAILED after {_PACK_MAX_ATTEMPTS} attempts ({last_transient})')
            pack_errors.append(f'Batch {batch_num} failed after {_PACK_MAX_ATTEMPTS} attempts: {last_transient}')

    print(f'[AutoDispatch] Packed {len(shipment_ids_packed)} shipments. Errors: {len(pack_errors)}')
    if pack_errors:
        for e in pack_errors[:5]:
            print(f'  [PackError] {e}')

    if not shipment_ids_packed:
        error_detail = '; '.join(pack_errors[:3]) if pack_errors else 'No detail available'
        return {'ok': False, 'error': f'All shipments failed to pack. Details: {error_detail}',
                'pack_errors': pack_errors}

    # ── Step 3a: Wait for FK to make packed shipments available for label download ──
    # FK needs time to index newly-packed shipments before the label endpoint accepts them.
    # We retry up to 4 times with 10s gaps (up to 40s total) rather than a fixed long sleep.
    import time as _time

    # Use only the shipment IDs packed in THIS run — not the full PACKED backlog
    download_ids = shipment_ids_packed
    print(f'[AutoDispatch] Downloading labels for {len(download_ids)} shipments packed this run: {download_ids}')

    # Download in batches of 25 IDs, with retry on INVALID_SHIPMENTS
    label_pdf_parts = []
    label_dl_errors = []
    for i in range(0, len(download_ids), 25):
        batch_ids = ','.join(download_ids[i:i+25])
        batch_success = False
        # Retry up to 4 times waiting for FK to index the packed shipments
        for attempt in range(1, 5):
            if attempt > 1:
                print(f'[AutoDispatch] Label batch {i//25+1} retry {attempt}/4 — waiting 10s for FK to index shipments...')
                _time.sleep(10)
            # Try the combined labels+invoice endpoint first, fall back to labelOnly
            for endpoint_path in [
                f'{base}/v3/shipments/{batch_ids}/labels',
                f'{base}/v3/shipments/{batch_ids}/labelOnly/pdf',
            ]:
                try:
                    r = _req.get(
                        endpoint_path,
                        headers={**headers, 'Accept': 'application/pdf'},
                        timeout=60,
                    )
                    if r.status_code == 200 and r.content and r.content[:4] == b'%PDF':
                        label_pdf_parts.append(r.content)
                        print(f'[AutoDispatch] Label batch {i//25+1} downloaded ({len(r.content)} bytes) via {endpoint_path}')
                        batch_success = True
                        break
                    else:
                        print(f'[AutoDispatch] Label batch {i//25+1} attempt {attempt} [{r.status_code}] {endpoint_path}: {r.text[:200]}')
                        # Only retry on INVALID_SHIPMENTS (timing issue) — not on other errors
                        if 'INVALID_SHIPMENTS' not in r.text:
                            label_dl_errors.append(f'Batch {i//25+1} [{r.status_code}] {endpoint_path}: {r.text[:200]}')
                except Exception as e:
                    print(f'[AutoDispatch] Label download error attempt {attempt}: {e}')
                    label_dl_errors.append(f'Batch {i//25+1} error: {e}')
            if batch_success:
                break
        if not batch_success:
            label_dl_errors.append(f'Batch {i//25+1}: all {4} attempts failed (INVALID_SHIPMENTS — FK indexing timeout)')

    if not label_pdf_parts:
        error_detail = '; '.join(label_dl_errors[:3]) if label_dl_errors else 'No response from API'
        return {
            'ok': False,
            'error': f'Failed to download labels PDF. Details: {error_detail}',
            'label_errors': label_dl_errors,
            'pack_errors':  pack_errors,
        }

    # ── Step 3b: Verify every packed shipment's label is actually IN the PDF ──
    # Flipkart sometimes returns a VALID but INCOMPLETE label PDF when labels are
    # requested too soon after packing (documents not yet generated). Those
    # shipments then permanently fail RTD with FF_DOCUMENT_NOT_PRINTED, which the
    # dispatch-retry loop cannot fix. So before sorting/RTD we confirm coverage by
    # matching each packed shipment's orderId(s) against the orderIds found in the
    # downloaded PDF, and re-download labels for any that are missing.
    #
    # FAIL-SAFE: if coverage cannot be verified for any reason (no orderIds
    # extracted, no map buildable, parse failure) we treat ALL packed shipments as
    # ready and fall through to the original behavior. This step can only ADD a
    # re-download / short wait — it can NEVER drop a shipment that the original
    # code would have attempted to RTD.
    rtd_ready_ids   = list(shipment_ids_packed)   # fail-safe default = everything
    unrecovered_ids = []

    # Build packed-shipment -> set(orderIds) from the source APPROVED payloads
    _packed_set = set(shipment_ids_packed)
    shipment_orderids = {}
    for s in approved_shipments:
        sid = s.get('shipmentId') or s.get('shipment_id', '')
        if sid in _packed_set:
            oids = {it.get('orderId', '') for it in s.get('orderItems', []) if it.get('orderId')}
            shipment_orderids[sid] = oids

    if shipment_orderids:
        verify_deadline = _time.time() + 180   # cap the re-download loop at 3 min
        verify_attempt  = 0
        while True:
            present_oids, total_pages, pages_with_text = _orderids_present_in_label_parts(label_pdf_parts)
            print(f'[AutoDispatch] Label coverage check: {total_pages} page(s), '
                  f'{pages_with_text} with text, {len(present_oids)} orderId(s) found '
                  f'vs {len(shipment_ids_packed)} packed shipment(s)')

            # Fail-safe: PDF text extraction yielded nothing usable — do NOT drop
            # anything; proceed exactly as the original pipeline would.
            if not present_oids:
                print('[AutoDispatch] Coverage check inconclusive (no orderIds extracted) '
                      '— fail-safe: proceeding with all packed shipments')
                rtd_ready_ids   = list(shipment_ids_packed)
                unrecovered_ids = []
                break

            covered, missing = [], []
            for sid, oids in shipment_orderids.items():
                if not oids or (oids & present_oids):
                    covered.append(sid)          # present, or unverifiable → keep
                else:
                    missing.append(sid)
            rtd_ready_ids   = covered
            unrecovered_ids = missing

            if not missing:
                print(f'[AutoDispatch] Label coverage OK: all {len(covered)} packed shipment(s) present in PDF')
                break
            if _time.time() >= verify_deadline:
                print(f'[AutoDispatch] Label coverage TIMEOUT: {len(missing)} shipment(s) '
                      f'still missing labels after {verify_attempt} re-download(s): {missing}')
                break

            verify_attempt += 1
            backoff = min(20, 8 + verify_attempt * 4)
            print(f'[AutoDispatch] Label coverage incomplete: {len(missing)} shipment(s) '
                  f'missing from PDF — re-download attempt {verify_attempt} after {backoff}s...')
            _time.sleep(backoff)

            # Re-download ONLY the missing shipments and append to label_pdf_parts.
            # The sorter dedupes by (orderIds, AWB) so any incidental overlap is safe.
            for j in range(0, len(missing), 25):
                chunk_ids = ','.join(missing[j:j+25])
                for endpoint_path in [
                    f'{base}/v3/shipments/{chunk_ids}/labels',
                    f'{base}/v3/shipments/{chunk_ids}/labelOnly/pdf',
                ]:
                    try:
                        rr = _req.get(endpoint_path,
                                      headers={**headers, 'Accept': 'application/pdf'},
                                      timeout=60)
                        if rr.status_code == 200 and rr.content[:4] == b'%PDF':
                            label_pdf_parts.append(rr.content)
                            print(f'[AutoDispatch] Re-downloaded {len(missing[j:j+25])} missing '
                                  f'label(s) ({len(rr.content)} bytes) via {endpoint_path}')
                            break
                        else:
                            print(f'[AutoDispatch] Re-download [{rr.status_code}] {endpoint_path}: {rr.text[:150]}')
                    except Exception as e:
                        print(f'[AutoDispatch] Re-download error: {e}')
    else:
        print('[AutoDispatch] Coverage check skipped (no orderId map) '
              '— fail-safe: all packed shipments ready')

    # Merge all label PDF bytes into one (simple concatenation via PdfWriter)
    combined_writer = PdfWriter()
    for pdf_bytes in label_pdf_parts:
        try:
            reader = PdfReader(io.BytesIO(pdf_bytes))
            for page in reader.pages:
                combined_writer.add_page(page)
            del reader
        except Exception as e:
            print(f'[AutoDispatch] PDF merge error: {e}')

    # ── Step 4: Run Label Sorter pipeline ─────────────────────────────────────
    req_tmp = tempfile.mkdtemp(prefix='fk_auto_')
    try:
        # Save combined PDF to temp file
        tmp_pdf_path = os.path.join(req_tmp, 'auto_labels.pdf')
        with open(tmp_pdf_path, 'wb') as f:
            combined_writer.write(f)
        del combined_writer
        gc.collect()

        if not os.path.exists(MASTER_SKU_PATH):
            return {'ok': False, 'error': 'Master SKU file not found — cannot sort labels.'}

        with open(MASTER_SKU_PATH, 'rb') as f:
            master = load_sku_master(f.read())

        # Extract pages
        account_pages = defaultdict(list)
        seen_keys     = set()
        reader = PdfReader(tmp_pdf_path)
        for i, page in enumerate(reader.pages):
            text       = page.extract_text() or ''
            acct       = detect_account(text)
            skus       = extract_skus_from_page(text)
            order_ids  = extract_order_ids(text)
            page_awb   = extract_awb(text)
            page_key   = (tuple(sorted(order_ids)), page_awb)
            if page_key in seen_keys:
                del text; continue
            seen_keys.add(page_key)
            account_pages[acct].append({
                'orig_path': tmp_pdf_path,
                'orig_idx':  i,
                'skus':      skus,
                'text':      text,
                'order_ids': order_ids,
            })
            del text
        del reader
        gc.collect()

        sort_results = []
        for acct, pages in account_pages.items():
            acct_master = get_account_master(master, acct)
            normal, dual, mixed, unknown = classify_pages(pages, acct_master)
            sorted_normal = sort_normal(normal)
            sorted_dual   = sort_normal(dual)
            ordered       = sorted_normal + sorted_dual + unknown + mixed

            safe_name    = re.sub(r'[^A-Za-z0-9_]', '_', acct)
            labels_path  = os.path.join(req_tmp, f'{safe_name}_labels.pdf')
            summary_path = os.path.join(req_tmp, f'{safe_name}_summary.pdf')

            # Write sorted labels PDF
            pages_by_pdf = defaultdict(list)
            for pos, pd_item in enumerate(ordered):
                pages_by_pdf[pd_item['orig_path']].append((pos, pd_item['orig_idx']))
            page_slots = [None] * len(ordered)
            readers_open = {}
            for pdf_src, idx_pairs in pages_by_pdf.items():
                r2 = PdfReader(pdf_src)
                readers_open[pdf_src] = r2
                for pos, page_idx in idx_pairs:
                    page_slots[pos] = r2.pages[page_idx]
            writer = PdfWriter()
            for page in page_slots:
                writer.add_page(page)
            with open(labels_path, 'wb') as f:
                writer.write(f)
            del writer, page_slots
            for r2 in readers_open.values():
                del r2
            gc.collect()

            # Build summary
            build_summary_pdf(acct, normal, dual, mixed, unknown, acct_master, summary_path)

            # Persist to Railway Volume
            persist_labels  = os.path.join(OUTPUT_DIR, f'{safe_name}_labels.pdf')
            persist_summary = os.path.join(OUTPUT_DIR, f'{safe_name}_summary.pdf')
            _atomic_copy(labels_path,  persist_labels)
            _atomic_copy(summary_path, persist_summary)

            # Update OUTPUTS_META
            meta = {}
            if os.path.exists(OUTPUTS_META):
                with open(OUTPUTS_META, 'r') as mf:
                    try: meta = json.load(mf)
                    except: pass
            meta[acct] = {
                'timestamp':    datetime.datetime.now(tz=IST).strftime('%d %b %Y, %H:%M IST'),
                'total':        len(pages),
                'sku_count':    len(normal),
                'labels_file':  f'{safe_name}_labels.pdf',
                'summary_file': f'{safe_name}_summary.pdf',
            }
            with open(OUTPUTS_META, 'w') as mf:
                json.dump(meta, mf)

            # Telegram
            try:
                tg_notify_sort_done(
                    account=acct, total=len(pages),
                    normal_count=len(normal), mixed_count=len(mixed),
                    unknown_count=len(unknown),
                    labels_path=persist_labels, summary_path=persist_summary,
                )
            except Exception as tg_err:
                print(f'[AutoDispatch Telegram] {tg_err}')

            sort_results.append({
                'account':     acct,
                'total':       len(pages),
                'sku_count':   len(normal),
                'mixed':       len(mixed),
                'unknown':     len(unknown),
            })
            del normal, dual, mixed, unknown, ordered, pages
            gc.collect()

    finally:
        shutil.rmtree(req_tmp, ignore_errors=True)

    # ── Step 4a: Wait for FK to register label download before RTD ──
    # FK needs at least 45s to propagate label download to RTD eligibility check.
    # Add 1s per shipment beyond 10 to handle larger batches.
    wait_secs = max(60, 10 + len(rtd_ready_ids) * 1)
    print(f'[AutoDispatch] Waiting {wait_secs}s for FK to register {len(rtd_ready_ids)} label(s)...')
    _time.sleep(wait_secs)
    rtd_count   = 0
    rtd_errors  = []
    dispatch_url = f'{base}/v3/shipments/dispatch'
    # RTD only the shipments whose labels were confirmed present in the PDF.
    # When coverage is 100% (every healthy account/run), rtd_ready_ids ==
    # shipment_ids_packed, so this is identical to the original behavior.
    pending_rtd  = list(rtd_ready_ids)

    for rtd_attempt in range(1, 11):  # up to 10 attempts
        if not pending_rtd:
            break
        if rtd_attempt > 1:
            print(f'[AutoDispatch] RTD retry {rtd_attempt}/10 for {len(pending_rtd)} shipments — waiting 20s...')
            _time.sleep(20)

        still_failed = []
        for i in range(0, len(pending_rtd), 25):
            batch = pending_rtd[i:i+25]
            try:
                r = _req.post(dispatch_url,
                              json={'shipmentIds': batch, 'locationId': location},
                              headers=headers, timeout=30)
                print(f'[AutoDispatch] RTD attempt {rtd_attempt} batch {i//25+1} [{r.status_code}]: {r.text[:400]}')
                if r.status_code == 200:
                    resp_data = r.json()
                    if not resp_data.get('shipments'):
                        rtd_count += len(batch)
                    for result in resp_data.get('shipments', []):
                        status = result.get('status', '').upper()
                        sid    = result.get('shipmentId')
                        if status in ('SUCCESS', 'READY_TO_DISPATCH', ''):
                            rtd_count += 1
                        elif result.get('errorCode') == 'FF_DOCUMENT_NOT_PRINTED':
                            still_failed.append(sid)  # retry this one
                        else:
                            err = f"{sid}: [{status}] {result.get('errorMessage','')}"
                            rtd_errors.append(err)
                            print(f'[AutoDispatch] RTD error (no retry): {err}')
                else:
                    rtd_errors.append(f'RTD batch {i//25+1} HTTP {r.status_code}: {r.text[:150]}')
            except Exception as e:
                rtd_errors.append(f'RTD batch {i//25+1} error: {e}')

        pending_rtd = still_failed

    # Shipments needing manual attention = RTD-failed-after-retries PLUS any whose
    # labels never appeared in the PDF (excluded from RTD by the coverage check).
    needs_manual = list(dict.fromkeys(
        list(pending_rtd) + [s for s in unrecovered_ids if s not in pending_rtd]
    ))
    if needs_manual:
        print(f'[AutoDispatch] {len(needs_manual)} shipment(s) need manual RTD '
              f'({len(pending_rtd)} FF_DOCUMENT_NOT_PRINTED after retries, '
              f'{len(unrecovered_ids)} label never generated):')
    for sid in needs_manual:
        # Find full shipment data for diagnostics
        shipment_data = next((s for s in approved_shipments if s.get('shipmentId') == sid), {})
        items     = shipment_data.get('orderItems', [])
        # APPROVED payloads carry orderId/sku on orderItems (NOT 'invoices', and the
        # field is 'sku' not 'skuId') — log those so the IDs are actually usable.
        order_id  = items[0].get('orderId', '') if items else ''
        sku       = (items[0].get('sku') or items[0].get('skuId') or '') if items else ''
        title     = items[0].get('title', '')[:50] if items else ''
        pkg_data  = shipment_data.get('subShipments', [{}])[0].get('packages', [{}])[0] if shipment_data.get('subShipments') else {}
        pkg_id    = pkg_data.get('packageId', 'NONE')
        dims      = pkg_data.get('dimensions', {})
        pkg_type  = shipment_data.get('packagingPolicy', '')
        loc_id    = shipment_data.get('locationId', '')
        dbd       = shipment_data.get('dispatchByDate', '')
        reason    = 'label-never-generated' if sid in unrecovered_ids else 'FF_DOCUMENT_NOT_PRINTED'
        print(
            f'[AutoDispatch] FAILED RTD | reason={reason} shipmentId={sid} orderId={order_id} '
            f'sku={sku} title={title!r} packageId={pkg_id} dims={dims} '
            f'packagingPolicy={pkg_type} locationId={loc_id} dispatchByDate={dbd}'
        )
        err = f'{sid} ({order_id}) sku={sku}: {reason} — manual RTD needed'
        rtd_errors.append(err)

    print(f'[AutoDispatch] RTD: {rtd_count} marked, {len(rtd_errors)} errors')

    timestamp = datetime.datetime.now(tz=IST).strftime('%d %b %Y, %H:%M IST')
    return {
        'ok':            True,
        'timestamp':     timestamp,
        'total':         len(approved_shipments),
        'packed':        len(shipment_ids_packed),
        'rtd':           rtd_count,
        'missing_labels': len(unrecovered_ids),
        'sort_results':  sort_results,
        'pack_errors':   pack_errors[:10],
        'rtd_errors':    rtd_errors[:10],
    }



@app.route('/api/auto-dispatch/preview', methods=['POST'])
def auto_dispatch_preview():
    """
    Returns count of APPROVED shipments per requested account without doing anything.
    """
    import requests as _req
    data = request.get_json() or {}
    if data.get('pin') != '848424':
        return jsonify({'error': 'Invalid PIN'}), 403

    requested = data.get('accounts', list(FK_ACCOUNT_LOCATIONS.keys()))
    counts = {}
    for account in requested:
        location = FK_ACCOUNT_LOCATIONS.get(account, '')
        if not location:
            counts[account] = {'count': 0, 'error': 'No location ID configured'}
            continue
        try:
            token = fk_get_token(account)
        except RuntimeError as e:
            counts[account] = {'count': 0, 'error': str(e)}
            continue

        headers  = {'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'}
        base     = FK_API_BASE + '/sellers'
        count    = 0
        next_url = f'{base}/v3/shipments/filter/'
        payload  = {
            'filter': {
                'type':       'preDispatch',
                'states':     ['APPROVED'],
                'locationId': location,
                'dispatchAfterDate': {
                    'from': '2000-01-01T00:00:00+05:30',
                    'to':   datetime.datetime.now(tz=IST).strftime('%Y-%m-%dT%H:%M:%S+05:30'),
                },
            },
            'pagination': {'pageSize': 20},
        }
        try:
            while next_url and count < 2000:
                r = (_req.post(next_url, json=payload, headers=headers, timeout=30)
                     if next_url.endswith('/filter/')
                     else _req.get(next_url, headers=headers, timeout=30))
                if r.status_code != 200:
                    counts[account] = {'count': 0, 'error': f'API error [{r.status_code}]: {r.text[:150]}'}
                    break
                resp_data = r.json()
                batch = resp_data.get('shipments', [])
                count += len(batch)
                if not resp_data.get('hasMore') or not resp_data.get('nextPageUrl'):
                    break
                raw_next = resp_data['nextPageUrl']
                if raw_next.startswith('/'):
                    next_url = f'{FK_API_BASE}/sellers{raw_next}' if not raw_next.startswith('/sellers') else f'{FK_API_BASE}{raw_next}'
                elif not raw_next.startswith('http'):
                    next_url = f'{FK_API_BASE}/sellers/{raw_next}'
                else:
                    next_url = raw_next
                payload = None
            else:
                counts[account] = {'count': count}
                continue
        except Exception as e:
            counts[account] = {'count': 0, 'error': str(e)}
            continue
        counts[account] = {'count': count}

    return jsonify({'ok': True, 'counts': counts, 'total': sum(v['count'] for v in counts.values())})


# In-memory store for mark-rtd job status
_mark_rtd_status = {'running': False, 'result': None}

@app.route('/api/mark-rtd/status', methods=['GET'])
def mark_rtd_status():
    return jsonify(_mark_rtd_status)

@app.route('/api/mark-rtd', methods=['POST'])
def mark_rtd_trigger():
    """
    Fetch all PACKED shipments for selected accounts and mark them RTD.
    Runs in a background thread — returns immediately.
    Poll /api/mark-rtd/status for the result.
    """
    import requests as _req, threading as _threading
    data = request.get_json() or {}
    if data.get('pin') != '848424':
        return jsonify({'error': 'Invalid PIN'}), 403
    if _mark_rtd_status.get('running'):
        return jsonify({'error': 'Mark RTD already in progress'}), 409

    requested = data.get('accounts', list(FK_ACCOUNT_LOCATIONS.keys()))

    def _bg():
        import requests as _r
        _mark_rtd_status['running'] = True
        _mark_rtd_status['result']  = None
        results = {}

        for account in requested:
            location = FK_ACCOUNT_LOCATIONS.get(account, '')
            if not location:
                results[account] = {'ok': False, 'error': 'No location ID configured'}
                continue
            try:
                token = fk_get_token(account)
            except RuntimeError as e:
                results[account] = {'ok': False, 'error': str(e)}
                continue

            headers    = {'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'}
            base       = FK_API_BASE + '/sellers'
            packed_ids = []

            # Fetch all PACKED shipments (= Pending RTD on portal)
            next_url = f'{base}/v3/shipments/filter/'
            payload  = {
                'filter': {
                    'type':       'preDispatch',
                    'states':     ['PACKED'],
                    'locationId': location,
                },
                'pagination': {'pageSize': 20},
            }
            try:
                while next_url and len(packed_ids) < 2000:
                    r = (_r.post(next_url, json=payload, headers=headers, timeout=30)
                         if next_url.endswith('/filter/')
                         else _r.get(next_url, headers=headers, timeout=30))
                    if r.status_code != 200:
                        break
                    resp_data = r.json()
                    for s in resp_data.get('shipments', []):
                        sid = s.get('shipmentId', '')
                        if sid:
                            packed_ids.append(sid)
                    if not resp_data.get('hasMore') or not resp_data.get('nextPageUrl'):
                        break
                    raw_next = resp_data['nextPageUrl']
                    if raw_next.startswith('/'):
                        next_url = f'{FK_API_BASE}/sellers{raw_next}' if not raw_next.startswith('/sellers') else f'{FK_API_BASE}{raw_next}'
                    elif not raw_next.startswith('http'):
                        next_url = f'{FK_API_BASE}/sellers/{raw_next}'
                    else:
                        next_url = raw_next
                    payload = None
            except Exception as e:
                results[account] = {'ok': False, 'error': f'Filter error: {e}'}
                continue

            if not packed_ids:
                results[account] = {'ok': True, 'rtd': 0, 'found': 0, 'message': 'No PACKED shipments found'}
                print(f'[MarkRTD] {account}: no PACKED shipments')
                continue

            print(f'[MarkRTD] {account}: found {len(packed_ids)} PACKED shipments, marking RTD...')

            dispatch_url = f'{base}/v3/shipments/dispatch'
            rtd_count    = 0
            rtd_errors   = []
            pending      = list(packed_ids)

            for attempt in range(1, 4):
                if not pending:
                    break
                if attempt > 1:
                    import time as _t; _t.sleep(10)
                still_failed = []
                for i in range(0, len(pending), 25):
                    batch = pending[i:i+25]
                    try:
                        r = _r.post(dispatch_url,
                                    json={'shipmentIds': batch, 'locationId': location},
                                    headers=headers, timeout=30)
                        print(f'[MarkRTD] {account} attempt {attempt} [{r.status_code}]: {r.text[:300]}')
                        if r.status_code == 200:
                            resp = r.json()
                            if not resp.get('shipments'):
                                rtd_count += len(batch)
                            for s in resp.get('shipments', []):
                                status = s.get('status', '').upper()
                                if status in ('SUCCESS', 'READY_TO_DISPATCH'):
                                    rtd_count += 1
                                elif s.get('errorCode') == 'FF_DOCUMENT_NOT_PRINTED':
                                    still_failed.append(s.get('shipmentId'))
                                else:
                                    rtd_errors.append(f"{s.get('shipmentId')}: {s.get('errorMessage','')}")
                        else:
                            rtd_errors.append(f'HTTP {r.status_code}: {r.text[:100]}')
                    except Exception as e:
                        rtd_errors.append(str(e))
                pending = still_failed

            for sid in pending:
                rtd_errors.append(f'{sid}: FF_DOCUMENT_NOT_PRINTED — manual RTD needed')

            results[account] = {
                'ok':          True,
                'found':       len(packed_ids),
                'rtd':         rtd_count,
                'errors':      rtd_errors[:10],
                'error_count': len(rtd_errors),
            }
            print(f'[MarkRTD] {account}: {rtd_count}/{len(packed_ids)} marked RTD, {len(rtd_errors)} errors')

        total_rtd = sum(r.get('rtd', 0) for r in results.values())
        _mark_rtd_status['running'] = False
        _mark_rtd_status['result']  = {'ok': True, 'accounts': results, 'total_rtd': total_rtd}
        print(f'[MarkRTD] Complete: {total_rtd} total marked RTD')

    _threading.Thread(target=_bg, daemon=True).start()
    return jsonify({'ok': True, 'message': 'Mark RTD started — poll /api/mark-rtd/status for result'})

@app.route('/api/auto-dispatch/last-runs', methods=['GET'])
def auto_dispatch_last_runs():
    """
    Return the in-memory 'last run' summary per account for the UI status panel.
    Not persisted — reflects only runs since the last restart/redeploy. Answers
    the ground team's question: did the last run work, and when did labels
    become available (finished_ist). No PIN required (read-only, non-sensitive).
    """
    with _AD_LAST_RUN_LOCK:
        # shallow copy so we don't hand out the live dict
        snapshot = {acct: dict(rec) for acct, rec in _AD_LAST_RUN.items()}
    return jsonify({
        'ok': True,
        'runs': snapshot,
        'server_time_ist': datetime.datetime.now(tz=IST).strftime('%d %b, %H:%M:%S IST'),
    })


@app.route('/api/auto-dispatch', methods=['POST'])
def auto_dispatch_trigger():
    """
    Manual trigger for the auto-dispatch pipeline.
    Pass accounts: ['CUTEST CLUB', 'REFRESHWAVE', ...] to select which to process.
    If accounts is empty or missing, processes all configured accounts.
    """
    data = request.get_json() or {}
    if data.get('pin') != '848424':
        return jsonify({'error': 'Invalid PIN'}), 403

    requested = data.get('accounts', [])
    # Filter to only accounts that have a location ID configured
    accounts_to_run = [
        a for a in (requested if requested else FK_DISPATCH_ACCOUNTS)
        if FK_ACCOUNT_LOCATIONS.get(a)
    ]
    if not accounts_to_run:
        return jsonify({'error': 'No accounts selected or configured for dispatch'}), 400

    results = {}
    for account in accounts_to_run:
        print(f'[AutoDispatch] Starting dispatch for {account}')
        results[account] = _fk_auto_dispatch_guarded(account=account)

    # Combined summary
    total_packed = sum(r.get('packed', 0) for r in results.values())
    total_rtd    = sum(r.get('rtd', 0) for r in results.values())
    any_ok       = any(r.get('ok') for r in results.values())

    return jsonify({
        'ok':       any_ok,
        'accounts': results,
        'summary':  {'packed': total_packed, 'rtd': total_rtd, 'accounts_run': len(accounts_to_run)},
    })


@app.route('/api/sales-sync-cron', methods=['GET', 'POST'])
def sales_sync_cron():
    """
    Called by Railway cron to sync sales for ALL configured accounts.
    Runs each account sync in parallel background threads.
    """
    import threading
    results = {}
    for account in SALES_ACCOUNTS:
        app_id, _ = _fk_credentials(account)
        if not app_id:
            results[account] = 'skipped (no credentials)'
            continue
        sync_key = f'__syncing_{account}__'
        store_now = _load_sales_store(account)
        if store_now.get(sync_key):
            # Clear stale flag if stuck for >30 mins
            flag_time = store_now.get(f'__syncing_{account}_at__', 0)
            import time as _t
            if _t.time() - flag_time < 1800:
                results[account] = 'skipped (already running)'
                continue
            else:
                store_now.pop(sync_key, None)
                store_now.pop(f'__syncing_{account}_at__', None)
                _save_sales_store(account, store_now)
                print(f'[SalesCron] Cleared stale sync flag for {account}')

        def _bg(acct=account):
            try:
                s = _load_sales_store(acct)
                import time as _t2
                s[f'__syncing_{acct}__'] = True
                s[f'__syncing_{acct}_at__'] = _t2.time()
                _save_sales_store(acct, s)
                _fk_sync_sales(acct)
                print(f'[SalesCron] {acct} completed')
            except Exception as e:
                print(f'[SalesCron] {acct} error: {e}')
            finally:
                try:
                    s = _load_sales_store(acct)
                    s.pop(f'__syncing_{acct}__', None)
                    _save_sales_store(acct, s)
                except Exception:
                    pass

        threading.Thread(target=_bg, daemon=True).start()
        results[account] = 'started'
        print(f'[SalesCron] Started sync for {account}')

    return jsonify({'ok': True, 'results': results,
                    'timestamp': datetime.datetime.now(tz=IST).strftime('%d %b %Y, %H:%M IST')})


@app.route('/api/auto-dispatch/cron', methods=['GET', 'POST'])
def auto_dispatch_cron():
    """
    Called by Railway cron every 30 minutes — no PIN required.
    Checks the stored schedule config before firing.
    """
    now_str = datetime.datetime.now(tz=IST).strftime('%d %b %Y, %H:%M IST')
    cfg = _load_cron_config()
    if not cfg.get('enabled'):
        print(f'[AutoDispatch Cron] {now_str} — skipped (cron disabled)')
        return jsonify({'ok': True, 'skipped': True, 'reason': 'cron disabled'})
    if not _cron_should_fire(cfg):
        print(f'[AutoDispatch Cron] {now_str} — skipped (not a scheduled time; schedule: {cfg["times"]})')
        return jsonify({'ok': True, 'skipped': True, 'reason': 'not a scheduled time'})
    print(f'[AutoDispatch Cron] {now_str} — FIRING (matched schedule: {cfg["times"]})')
    result = _fk_auto_dispatch_guarded()
    print(f'[AutoDispatch Cron] Result: {json.dumps(result)}')
    return jsonify(result)


@app.route('/api/reports/probe', methods=['POST'])
def reports_probe():
    """
    Diagnostic: tries a list of candidate reportTypeIdentifiers against
    the Flipkart Reports API and returns what each one responds with.
    PIN-protected.
    """
    import requests as _req, uuid as _uuid

    data = request.get_json() or {}
    if data.get('pin') != '848424':
        return jsonify({'error': 'Invalid PIN'}), 403

    try:
        token = fk_get_token('CUTEST CLUB')
    except RuntimeError as e:
        return jsonify({'error': str(e)}), 500

    headers = {'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'}
    base    = FK_API_BASE + '/sellers'

    # Candidate report type identifiers to probe — common names used in
    # Flipkart seller portal and seen in various SDK references
    candidates = [
        'consolidated_daily_report',
        'consolidated_daily',
        'ads_consolidated_daily',
        'ads_consolidated',
        'ads_fsn_report',
        'fsn_report',
        'campaign_order_report',
        'campaign_order',
        'ads_campaign_order',
        'search_term_report',
        'ads_search_term',
        'keyword_report',
        'ads_keyword',
        'product_listing_ads',
        'pla_report',
        'pca_report',
        'order_report',
        'sale_report',
        'sales_report',
        'settlement_report',
        'return_report',
        'returns_report',
        'inventory_report',
        'tax_report',
    ]

    results = {}
    today = datetime.datetime.now(tz=IST)
    from_date = (today - datetime.timedelta(days=7)).strftime('%Y-%m-%d')

    for rtype in candidates:
        try:
            payload = {
                'correlation_id': str(_uuid.uuid4()),
                'parameters': {
                    'from_date': from_date,
                },
            }
            r = _req.post(
                f'{base}/reports/{rtype}',
                json=payload,
                headers=headers,
                timeout=15,
            )
            results[rtype] = {
                'status_code': r.status_code,
                'response':    r.text[:300],
            }
        except Exception as e:
            results[rtype] = {'status_code': None, 'response': str(e)}

    return jsonify({'ok': True, 'results': results})

@app.route('/api/debug')
def debug():
    import datetime
    info = {
        'data_dir': _data_dir,
        'data_dir_exists': os.path.isdir(_data_dir),
        'output_dir': OUTPUT_DIR,
        'output_dir_exists': os.path.isdir(OUTPUT_DIR),
        'outputs_meta_exists': os.path.exists(OUTPUTS_META),
        'master_exists': os.path.exists(MASTER_SKU_PATH),
        'output_dir_files': os.listdir(OUTPUT_DIR) if os.path.isdir(OUTPUT_DIR) else [],
        'data_dir_files': os.listdir(_data_dir) if os.path.isdir(_data_dir) else [],
    }
    if os.path.exists(OUTPUTS_META):
        with open(OUTPUTS_META, 'r') as f:
            info['meta_contents'] = json.load(f)
    return jsonify(info)


def fk_token_status():
    """
    Check Flipkart API token status for all configured accounts.
    Safe to expose — returns no secrets, just connectivity status.
    """
    results = {}
    for account in KNOWN_ACCOUNTS:
        app_id, app_secret = _fk_credentials(account)
        if not app_id:
            results[account] = {'configured': False}
            continue
        cache = _fk_load_token_cache()
        entry = cache.get(account, {})
        now   = datetime.datetime.now(tz=datetime.timezone.utc).timestamp()
        expires_at = entry.get('expires_at', 0)
        hours_left = max(0, int((expires_at - now) / 3600)) if expires_at else 0
        results[account] = {
            'configured':  True,
            'has_token':   bool(entry.get('access_token')),
            'fetched_at':  entry.get('fetched_at', 'never'),
            'hours_left':  hours_left,
        }
    return jsonify(results)


@app.route('/api/fk-token-refresh', methods=['POST'])
def fk_token_refresh():
    """Force-refresh the Flipkart token for a given account. PIN protected."""
    data    = request.get_json() or {}
    if data.get('pin') != '848424':
        return jsonify({'error': 'Invalid PIN'}), 403
    account = data.get('account', '').upper()
    if account not in KNOWN_ACCOUNTS:
        return jsonify({'error': f'Unknown account: {account}'}), 400
    # Clear cached token to force refresh
    cache = _fk_load_token_cache()
    cache.pop(account, None)
    _fk_save_token_cache(cache)
    try:
        token = fk_get_token(account)
        return jsonify({'ok': True, 'account': account, 'token_preview': token[:8] + '…'})
    except RuntimeError as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/latest-outputs')
def latest_outputs():
    meta = {}
    if os.path.exists(OUTPUTS_META):
        with open(OUTPUTS_META, 'r') as f:
            meta = json.load(f)
    result = []
    for account in KNOWN_ACCOUNTS:
        if account in meta:
            entry = meta[account].copy()
            entry['account'] = account
            entry['has_output'] = True
        else:
            entry = {'account': account, 'has_output': False}
        result.append(entry)
    # Consolidated entry
    con = meta.get('__consolidated__')
    consolidated = {
        'has_output': bool(con),
        'timestamp':  con['timestamp']  if con else None,
        'accounts':   con['accounts']   if con else [],
        'labels_file':  con['labels_file']  if con else None,
        'summary_file': con['summary_file'] if con else None,
    }
    return jsonify({'outputs': result, 'consolidated': consolidated})


@app.route('/api/download-master')
def download_master():
    if not os.path.exists(MASTER_SKU_PATH):
        return "Master SKU file not found", 404
    return send_file(MASTER_SKU_PATH, as_attachment=True, download_name='master_sku.xlsx')


@app.route('/api/sku-data')
def sku_data():
    """Return all SKU data from master xlsx as JSON, keyed by sheet/account."""
    if not os.path.exists(MASTER_SKU_PATH):
        return jsonify({'error': 'No master SKU file found'}), 404
    wb = openpyxl.load_workbook(MASTER_SKU_PATH)
    result = {}
    for sheet in wb.sheetnames:
        ws = wb[sheet]
        rows = []
        for i, row in enumerate(ws.iter_rows(values_only=True)):
            if i == 0:
                continue  # skip header
            sku, p1, s1, p2, s2 = (row[0], row[1], row[2], row[3], row[4]) if len(row) >= 5 else (row[0], row[1], row[2], None, None)
            if not sku and not p1:
                continue
            rows.append({
                'sku': str(sku).strip() if sku else '',
                'p1': str(p1).strip() if p1 else '',
                's1': int(s1) if s1 else 1,
                'p2': str(p2).strip() if p2 else '',
                's2': int(s2) if s2 else '',
            })
        result[sheet] = rows
    # Collect all unique product names across all sheets
    all_products = set()
    for rows in result.values():
        for r in rows:
            if r['p1']: all_products.add(r['p1'])
            if r['p2']: all_products.add(r['p2'])
    return jsonify({'sheets': result, 'products': sorted(all_products)})


@app.route('/api/sku-save', methods=['POST'])
def sku_save():
    """Save edited SKU data back to master xlsx. Requires PIN."""
    data = request.get_json()
    if not data or data.get('pin') != '848424':
        return jsonify({'error': 'Invalid PIN'}), 403
    sheets_data = data.get('sheets', {})
    if not os.path.exists(MASTER_SKU_PATH):
        return jsonify({'error': 'No master SKU file found'}), 404
    wb = openpyxl.load_workbook(MASTER_SKU_PATH)
    for sheet_name, rows in sheets_data.items():
        if sheet_name not in wb.sheetnames:
            continue
        ws = wb[sheet_name]
        # Clear existing data rows (keep header row 1)
        for row in ws.iter_rows(min_row=2, max_row=ws.max_row):
            for cell in row:
                cell.value = None
        # Write new rows
        for i, row in enumerate(rows, start=2):
            ws.cell(row=i, column=1, value=row.get('sku', ''))
            ws.cell(row=i, column=2, value=row.get('p1', ''))
            ws.cell(row=i, column=3, value=int(row['s1']) if row.get('s1') else 1)
            ws.cell(row=i, column=4, value=row.get('p2', '') or None)
            ws.cell(row=i, column=5, value=int(row['s2']) if row.get('s2') else None)
    wb.save(MASTER_SKU_PATH)
    return jsonify({'ok': True})


@app.route('/api/download/<filename>')
def download(filename):
    # Only serve from the persistent output dir (temp files are cleaned up after each request)
    persist_path = os.path.join(OUTPUT_DIR, filename)
    if os.path.exists(persist_path):
        return send_file(persist_path, as_attachment=True)
    return "File not found", 404


# Telegram allows ONE webhook per bot and this app owns it (it re-registers on
# every start), so photos posted in the dispatch group are forwarded from here
# to the Zenaura Ops Space (missed-label lookup) instead of giving the Space
# its own webhook. /return in the Zenaura Dispatch group is forwarded the same
# way so the Space can request a Flipkart return handover code.
# Needs ZENAURA_WEBHOOK_SECRET (= the Space's TG_WEBHOOK_SECRET);
# the target defaults to ZENAURA_KEEPALIVE_URL + /api/telegram/webhook.
ZENAURA_WEBHOOK_URL = (os.environ.get('ZENAURA_WEBHOOK_URL', '').strip() or
                       (os.environ.get('ZENAURA_KEEPALIVE_URL', '').strip().rstrip('/') +
                        '/api/telegram/webhook' if os.environ.get('ZENAURA_KEEPALIVE_URL', '').strip() else ''))
ZENAURA_WEBHOOK_SECRET = os.environ.get('ZENAURA_WEBHOOK_SECRET', '').strip()
ZENAURA_DISPATCH_CHAT_ID = -1005826629552
ZENAURA_BOT_USERNAME = 'zmagic2_bot'
ZENAURA_RETURN_FAIL_TEXT = (
    "The return code couldn't be requested. Please try again."
)


def _forward_photo_to_zenaura(update):
    """Fire-and-forget: pass photo / image-file messages on to the Space.

    Never raises and never delays the reply to Telegram. The Space does its own
    chat-ID filtering, so non-dispatch chats are ignored there.
    """
    try:
        if not ZENAURA_WEBHOOK_URL or not ZENAURA_WEBHOOK_SECRET:
            return
        msg = update.get('message') or {}
        doc = msg.get('document') or {}
        if not (msg.get('photo') or str(doc.get('mime_type', '')).startswith('image/')):
            return
        body = {'update_id': update.get('update_id'), 'message': msg}

        def _send():
            import requests as _req
            for attempt in (1, 2):      # the Space may be cold on the first try
                try:
                    r = _req.post(ZENAURA_WEBHOOK_URL, json=body, timeout=60, headers={
                        'X-Telegram-Bot-Api-Secret-Token': ZENAURA_WEBHOOK_SECRET})
                    print(f'[Telegram] photo forwarded to Zenaura -> {r.status_code}')
                    if r.status_code < 500:
                        return
                except Exception as e:
                    print(f'[Telegram] forward attempt {attempt} failed: {type(e).__name__}')
        threading.Thread(target=_send, daemon=True).start()
    except Exception as e:
        print(f'[Telegram] forward error: {e}')


def _chat_id_matches(value, expected):
    try:
        return int(value) == int(expected)
    except (TypeError, ValueError):
        return False


def _is_zenaura_return_command(update):
    """True only for a new human /return in the Zenaura Dispatch group."""
    msg = update.get('message')
    if not isinstance(msg, dict):
        return False
    chat = msg.get('chat') or {}
    if not _chat_id_matches(chat.get('id'), ZENAURA_DISPATCH_CHAT_ID):
        return False
    sender = msg.get('from')
    if not isinstance(sender, dict) or sender.get('is_bot'):
        return False
    text = (msg.get('text') or '').strip().lower()
    return text in ('/return', f'/return@{ZENAURA_BOT_USERNAME}')


def _forward_return_to_zenaura(update):
    """Fire-and-forget: pass a dispatch-group /return on to the Space.

    Never raises and never delays the reply to Telegram. On a failed forward,
    try to tell the same group that the return code could not be requested.
    """
    try:
        if not _is_zenaura_return_command(update):
            return
        chat_id = ((update.get('message') or {}).get('chat') or {}).get('id')

        def _send():
            import requests as _req
            ok = False
            if ZENAURA_WEBHOOK_URL and ZENAURA_WEBHOOK_SECRET:
                for attempt in (1, 2):      # the Space may be cold on the first try
                    try:
                        r = _req.post(ZENAURA_WEBHOOK_URL, json=update, timeout=60, headers={
                            'X-Telegram-Bot-Api-Secret-Token': ZENAURA_WEBHOOK_SECRET})
                        print(f'[Telegram] /return forwarded to Zenaura -> {r.status_code}')
                        if 200 <= r.status_code < 300:
                            ok = True
                            break
                        if r.status_code < 500:
                            break
                    except Exception as e:
                        print(f'[Telegram] /return forward attempt {attempt} failed: {type(e).__name__}')
            if not ok:
                try:
                    _tg_send_message(chat_id, ZENAURA_RETURN_FAIL_TEXT)
                except Exception as e:
                    print(f'[Telegram] /return failure reply failed: {e}')

        threading.Thread(target=_send, daemon=True).start()
    except Exception as e:
        print(f'[Telegram] /return forward error: {e}')


@app.route('/telegram-webhook', methods=['POST'])
def telegram_webhook():
    """Receive updates from Telegram and handle commands."""
    try:
        update = request.get_json(silent=True) or {}
        msg = update.get('message') or update.get('edited_message') or {}
        chat_id = msg.get('chat', {}).get('id')
        text = msg.get('text', '')
        if chat_id and text:
            tg_handle_command(chat_id, text)
        _forward_photo_to_zenaura(update)
        _forward_return_to_zenaura(update)
    except Exception as e:
        print(f'[Telegram webhook] error: {e}')
    return jsonify({'ok': True})

def _register_telegram_webhook():
    """Register Railway URL as Telegram webhook on startup."""
    if not TELEGRAM_TOKEN:
        print('[Telegram] TELEGRAM_TOKEN is not set — webhook registration skipped')
        return
    railway_url = os.environ.get('RAILWAY_PUBLIC_DOMAIN') or os.environ.get('RAILWAY_STATIC_URL')
    if not railway_url:
        print('[Telegram] No RAILWAY_PUBLIC_DOMAIN set — webhook not registered (local dev mode)')
        return
    webhook_url = f'https://{railway_url}/telegram-webhook'
    try:
        payload = json.dumps({'url': webhook_url}).encode()
        import urllib.request as _ur
        r = _ur.urlopen(
            _ur.Request(f'{TELEGRAM_API}/setWebhook', data=payload,
                        headers={'Content-Type': 'application/json'}),
            timeout=10
        )
        result = json.loads(r.read())
        print(f'[Telegram] Webhook set to {webhook_url}: {result}')
    except Exception as e:
        print(f'[Telegram] Failed to set webhook: {e}')

# ─────────────────────────────────────────────
# LISTING GENERATOR
# ─────────────────────────────────────────────

LISTING_TEMPLATE_PATH  = os.path.join(_data_dir, 'listing_template.xlsx')
LISTING_PROFILES_PATH  = os.path.join(_data_dir, 'listing_profiles.json')

@app.route('/api/listing-gen/upload-template', methods=['POST'])
def listing_gen_upload_template():
    """Store the blank XLS/XLSX template and return dynamic fields parsed from it."""
    import io as _io
    f = request.files.get('template')
    if not f:
        return jsonify({'error': 'No file uploaded'}), 400
    data   = f.read()
    fname  = (f.filename or '').lower()
    is_xls = fname.endswith('.xls') and not fname.endswith('.xlsx')
    try:
        if is_xls:
            try:
                import xlrd
                wb = xlrd.open_workbook(file_contents=data, formatting_info=True)
            except ImportError:
                return jsonify({'error': 'xlrd not installed — add xlrd to requirements.txt and redeploy'}), 500
        else:
            import openpyxl
            wb = openpyxl.load_workbook(_io.BytesIO(data))
    except Exception as e:
        import traceback; traceback.print_exc()
        return jsonify({'error': f'Invalid file: {e}'}), 400
    tmp = LISTING_TEMPLATE_PATH + '.tmp'
    with open(tmp, 'wb') as out:
        out.write(data)
    # Also store whether it's xls so template-meta knows how to re-read it
    with open(LISTING_TEMPLATE_PATH + '.fmt', 'w') as out:
        out.write('xls' if is_xls else 'xlsx')
    os.replace(tmp, LISTING_TEMPLATE_PATH)
    meta   = _parse_template_meta(wb, is_xls=is_xls)
    sheets = wb.sheet_names() if is_xls else wb.sheetnames
    return jsonify({'ok': True, 'sheets': sheets, 'filename': f.filename, **meta})

@app.route('/api/listing-gen/template-status', methods=['GET'])
def listing_gen_template_status():
    """Check if a template is stored."""
    if not os.path.exists(LISTING_TEMPLATE_PATH):
        return jsonify({'exists': False})
    wb = openpyxl.load_workbook(LISTING_TEMPLATE_PATH)
    return jsonify({'exists': True, 'sheets': wb.sheetnames})

@app.route('/api/listing-gen/upload-images', methods=['POST'])
def listing_gen_upload_images():
    """Upload images to ImgBB and return public URLs.

    ImgBB is an external service and occasionally slow. A single attempt with
    a 30s timeout meant one slow response failed an entire listing run (the
    frontend rightly refuses to build listings with missing images). So each
    image is retried on timeouts, connection errors and 5xx/429, with backoff,
    inside an overall deadline so retries can never outlast the proxy.
    Client errors (4xx) are not retried — a bad image or key won't succeed on
    a second try.
    """
    import requests as _req, base64 as _b64, time as _time
    IMGBB_API = 'https://api.imgbb.com/1/upload'
    IMGBB_KEY = os.environ.get('IMGBB_API_KEY', '')

    MAX_ATTEMPTS    = 3
    CONNECT_TIMEOUT = 10     # seconds to establish the connection
    READ_TIMEOUT    = 45     # per attempt; was a single 30s try
    BACKOFF         = (2, 5) # wait before attempt 2, then attempt 3
    DEADLINE_S      = 180    # hard ceiling for the whole request — no attempt
                             # starts unless it can finish inside this

    files = request.files.getlist('images')
    if not files:
        return jsonify({'error': 'No images uploaded'}), 400

    params   = {'key': IMGBB_KEY} if IMGBB_KEY else {}
    deadline = _time.monotonic() + DEADLINE_S
    RETRYABLE_EXC = (_req.exceptions.Timeout, _req.exceptions.ConnectionError)
    state = {'host_down': False}

    def _upload_one(name, b64):
        # Circuit breaker: once one image has exhausted its retries against an
        # unresponsive host, the rest of this batch would just time out one by
        # one — so fail them immediately with the same actionable message.
        if state['host_down']:
            return None, ('skipped — ImgBB stopped responding earlier in this batch. '
                          'Try again in a minute.')
        last_err = None
        for attempt in range(1, MAX_ATTEMPTS + 1):
            wait = BACKOFF[attempt - 2] if attempt > 1 else 0
            # Never start an attempt that could run past the deadline; a late
            # response would be cut off by the proxy as a bare 502 anyway.
            if _time.monotonic() + wait + READ_TIMEOUT > deadline:
                if last_err is None:
                    return None, ('skipped — upload time budget used up. '
                                  'Try again with fewer images at once.')
                break
            if wait:
                _time.sleep(wait)
            try:
                resp = _req.post(IMGBB_API, data={'image': b64}, params=params,
                                 timeout=(CONNECT_TIMEOUT, READ_TIMEOUT))
            except RETRYABLE_EXC as e:
                last_err = f'{type(e).__name__}'
                print(f'[ImgBB] {name}: attempt {attempt}/{MAX_ATTEMPTS} failed ({last_err})')
                continue
            except Exception as e:             # unexpected — don't loop on it
                return None, f'{type(e).__name__}: {e}'

            if resp.status_code == 200:
                try:
                    j = resp.json()['data']
                    if attempt > 1:
                        print(f'[ImgBB] {name}: succeeded on attempt {attempt}')
                    return {'name': name, 'url': j['url'],
                            'display_url': j.get('display_url', j['url'])}, None
                except Exception:
                    return None, 'ImgBB returned an unreadable response'
            if resp.status_code == 429 or resp.status_code >= 500:
                last_err = f'ImgBB {resp.status_code}'
                print(f'[ImgBB] {name}: attempt {attempt}/{MAX_ATTEMPTS} got {resp.status_code}')
                continue
            # 4xx: bad image, bad key, too large — retrying won't help
            return None, f'ImgBB {resp.status_code}: {resp.text[:120]}'

        state['host_down'] = True
        return None, (f'image host did not respond after retrying ({last_err}). '
                      f'ImgBB is slow right now — try again in a minute.')

    urls, errors = [], []
    for f in files:
        try:
            b64 = _b64.b64encode(f.read()).decode()
        except Exception as e:
            errors.append({'name': f.filename, 'error': f'could not read file: {e}'})
            continue
        ok, err = _upload_one(f.filename, b64)
        if ok:
            urls.append(ok)
        else:
            errors.append({'name': f.filename, 'error': err})

    return jsonify({'urls': urls, 'errors': errors})


def _parse_template_meta(wb, is_xls=False):
    """Parse dynamic fields and Index dropdowns from a workbook (openpyxl or xlrd)."""
    SKIP_SHEETS = {'Summary Sheet', 'DropDownValuesForColumn27', 'DropDownValuesForColumn33',
                   'DropDownValuesForColumn31', 'Listing FAQ Sheet', 'Image GuideLines',
                   'MatchingAttributes', 'VariantAttributes', 'Parent Variant Products',
                   'template_version'}
    # Columns Flipkart populates itself — never ask the seller for these.
    FLIPKART_MANAGED = {
        'Flipkart Serial Number', 'Catalog QC Status', 'QC Failed Reason (if any)',
        'Flipkart Product Link', 'Product Data Status', 'Disapproval Reason (if any)',
        'Group ID', 'Parent Variant FSN', 'Listing Status',
    }
    # Columns the generator writes itself. Anything blue that is NOT in this
    # set (and not Flipkart-managed) is surfaced in the Step 2 form — that way
    # a new category with a new mandatory field asks for it instead of
    # silently producing a file with an empty required column.
    AUTO_FIELDS = FLIPKART_MANAGED | {
        'Seller SKU ID',
        'MRP (INR)', 'Your selling price (INR)', 'Fullfilment by',
        'Procurement type', 'Procurement SLA (DAY)', 'Stock', 'Shipping provider',
        'Local handling fee (INR)', 'Zonal handling fee (INR)', 'National handling fee (INR)',
        'Length (CM)', 'Breadth (CM)', 'Height (CM)', 'Weight (KG)', 'HSN',
        'Country Of Origin', 'Manufacturer Details', 'Packer Details',
        'Importer Details', 'Tax Code', 'Brand',
        'Model Name', 'Quantity', 'Quantity - Measuring Unit', 'Pack of',
        'Main Image URL', 'Other Image URL 1', 'Other Image URL 2',
        'Other Image URL 3', 'Other Image URL 4', 'Description', 'Key Features',
        'Search Keywords', 'Items Included',
        'Model Number',          # filled with the SKU identifier (see below)
    }

    if is_xls:
        # ── xlrd path ────────────────────────────────────────────────────────
        all_sheets = wb.sheet_names()
        category_sheet = next((n for n in all_sheets
                                if n not in SKIP_SHEETS and n != 'Index'), None)
        if not category_sheet:
            return {'error': 'Could not identify category sheet'}
        ws = wb.sheet_by_name(category_sheet)

        # Colour indices in .xls palette
        BLUE_IDX   = 12   # (141, 180, 226) — mandatory
        PURPLE_IDX = 46   # (204, 153, 255) — optional

        # Parse Index sheet
        index_values = {}
        if 'Index' in all_sheets:
            ws_idx = wb.sheet_by_name('Index')
            for col in range(ws_idx.ncols):
                field = ws_idx.cell_value(1, col)   # row 1 = field names
                if not field: continue
                vals = []
                for row in range(2, ws_idx.nrows):
                    v = ws_idx.cell_value(row, col)
                    if v and str(v).strip() and str(v).strip() not in vals:
                        vals.append(str(v).strip())
                if vals:
                    index_values[str(field)] = vals

        # Collect dynamic fields
        dynamic_fields = []
        for c in range(ws.ncols):
            hdr = ws.cell_value(0, c)
            if not hdr or hdr in AUTO_FIELDS: continue
            xf_idx = ws.cell_xf_index(0, c)
            xf     = wb.xf_list[xf_idx]
            ci     = xf.background.pattern_colour_index
            if ci not in (BLUE_IDX, PURPLE_IDX): continue
            dynamic_fields.append({
                'name':     str(hdr),
                'required': ci == BLUE_IDX,
                'options':  index_values.get(str(hdr), []),
            })

        # qty_unit_options from data validations not easily available in xlrd
        # Fall back to looking in Index sheet for 'Quantity - Measuring Unit'
        qty_unit_options = index_values.get('Quantity - Measuring Unit', [])

    else:
        # ── openpyxl path ────────────────────────────────────────────────────
        all_sheets = wb.sheetnames
        category_sheet = next((n for n in all_sheets
                                if n not in SKIP_SHEETS and n != 'Index'), None)
        if not category_sheet:
            return {'error': 'Could not identify category sheet'}
        ws     = wb[category_sheet]
        BLUE   = 'FF8DB4E2'
        PURPLE = 'FFCC99FF'

        index_values = {}
        if 'Index' in all_sheets:
            ws_idx = wb['Index']
            for col in range(4, ws_idx.max_column + 1):
                field = ws_idx.cell(row=2, column=col).value
                if not field: continue
                if field not in index_values:
                    index_values[field] = []
                for row in range(3, ws_idx.max_row + 1):
                    v = ws_idx.cell(row=row, column=col).value
                    if v and str(v).strip() and str(v).strip() not in index_values[field]:
                        index_values[field].append(str(v).strip())

        dynamic_fields = []
        for col in range(1, ws.max_column + 1):
            cell  = ws.cell(row=1, column=col)
            hdr   = cell.value
            if not hdr or hdr in AUTO_FIELDS: continue
            fill  = cell.fill
            color = fill.fgColor.rgb if fill and fill.fgColor and fill.fgColor.type == 'rgb' else None
            if color not in (BLUE, PURPLE): continue
            dynamic_fields.append({
                'name':     hdr,
                'required': color == BLUE,
                'options':  index_values.get(hdr, []),
            })

        qty_unit_options = []
        for dv in ws.data_validations.dataValidation:
            if dv.type == 'list' and dv.formula1:
                formula = dv.formula1.strip('"')
                if 'AN' in str(dv.sqref) or 'Quantity' in str(dv.formula1):
                    if ',' in formula and 'DropDown' not in formula and 'REF' not in formula:
                        qty_unit_options = [v.strip() for v in formula.split(',')]
                        break
                if ',' in formula and any(u in formula for u in ['Patches','Units','ml','Bottles']):
                    qty_unit_options = [v.strip() for v in formula.split(',')]

    return {
        'ok':               True,
        'category_sheet':   category_sheet,
        'dynamic_fields':   dynamic_fields,
        'index_values':     index_values,
        'qty_unit_options': qty_unit_options,
    }


@app.route('/api/listing-gen/template-meta', methods=['GET'])
def listing_gen_template_meta():
    """Return parsed template metadata from the stored template."""
    if not os.path.exists(LISTING_TEMPLATE_PATH):
        return jsonify({'error': 'No template stored'}), 404
    fmt_file = LISTING_TEMPLATE_PATH + '.fmt'
    is_xls   = os.path.exists(fmt_file) and open(fmt_file).read().strip() == 'xls'
    if is_xls:
        import xlrd
        wb = xlrd.open_workbook(LISTING_TEMPLATE_PATH, formatting_info=True)
    else:
        import openpyxl
        wb = openpyxl.load_workbook(LISTING_TEMPLATE_PATH)
    meta = _parse_template_meta(wb, is_xls=is_xls)
    if 'error' in meta:
        return jsonify(meta), 400
    return jsonify(meta)


@app.route('/api/listing-gen/profiles', methods=['GET'])
def listing_gen_get_profiles():
    """Get all saved listing profiles."""
    if not os.path.exists(LISTING_PROFILES_PATH):
        return jsonify({'profiles': {}})
    try:
        import json as _json
        with open(LISTING_PROFILES_PATH, 'r') as f:
            return jsonify({'profiles': _json.load(f)})
    except Exception as e:
        return jsonify({'profiles': {}, 'error': str(e)})


@app.route('/api/listing-gen/profiles', methods=['POST'])
def listing_gen_save_profile():
    """Save/update a listing profile for a product."""
    import json as _json
    data = request.get_json()
    if not data or not data.get('product_name'):
        return jsonify({'error': 'product_name required'}), 400
    profiles = {}
    if os.path.exists(LISTING_PROFILES_PATH):
        try:
            with open(LISTING_PROFILES_PATH, 'r') as f:
                profiles = _json.load(f)
        except Exception:
            profiles = {}
    profiles[data['product_name']] = data['profile']
    tmp = LISTING_PROFILES_PATH + '.tmp'
    with open(tmp, 'w') as f:
        _json.dump(profiles, f, indent=2)
    os.replace(tmp, LISTING_PROFILES_PATH)
    return jsonify({'ok': True})

@app.route('/api/listing-gen/generate', methods=['POST'])
def listing_gen_generate():
    """
    Generate a filled XLSX listing file.
    Expects multipart/form-data with:
      - form_data: JSON string with all listing parameters
      - template: optional XLSX file (else uses stored template)
    """
    try:
        return _listing_gen_generate_inner()
    except Exception as _e:
        import traceback as _tb
        _tb.print_exc()
        return jsonify({'error': f'Server error: {_e}'}), 500

def _gen_pronounceable_names(n, api_key, timeout=45):
    """Return `n` unique pronounceable pseudowords, 4-6 letters each.

    Names are coined fresh by the model on every run — there is deliberately
    no stored word list, so the pool is effectively unbounded and names stay
    unpredictable. Any language / invented word is fine as long as it can be
    said out loud, which is the point: the team refers to SKUs verbally.

    A naming failure must never block listing generation, so if the API call
    fails or returns unusable output we top up with syllable-built words.
    That fallback is generated, not drawn from a list.
    """
    import requests as _req, json as _json, random as _rand

    wanted = max(int(n or 0), 0)
    if wanted <= 0:
        return []

    names, seen = [], set()

    def _accept(word):
        w = str(word or '').strip()
        if not w.isalpha() or not (4 <= len(w) <= 6):
            return False
        if w.lower() in seen:
            return False
        seen.add(w.lower())
        names.append(w.capitalize())
        return True

    if api_key:
        # Over-request: some come back the wrong length or duplicated.
        ask = min(wanted + 8, 60)
        prompt = (
            f"Invent {ask} short pronounceable names for product SKUs.\n\n"
            "Rules:\n"
            "- 4 to 6 letters each, English alphabet only (a-z), no spaces, "
            "no digits, no punctuation, no accents.\n"
            "- Must be easy to say out loud and easy to remember. Words from "
            "any language are fine, and so are invented words, as long as "
            "they are pronounceable.\n"
            "- Make them distinctive from each other — not near-identical "
            "variations of one root.\n"
            "- Avoid well-known brand names and real trademarks.\n"
            "- Be inventive: do not return the same predictable set every "
            "time you are asked.\n\n"
            'Reply with ONLY a JSON array of strings, e.g. ["Kavro","Tilen"]. '
            "No commentary, no markdown fences."
        )
        try:
            resp = _req.post(
                'https://api.anthropic.com/v1/messages',
                headers={
                    'x-api-key': api_key,
                    'anthropic-version': '2023-06-01',
                    'content-type': 'application/json',
                },
                json={
                    'model': 'claude-sonnet-4-5',
                    'max_tokens': 1024,
                    # High temperature: we want a different set each run.
                    'temperature': 1.0,
                    'messages': [{'role': 'user', 'content': prompt}],
                },
                timeout=timeout,
            )
            if resp.status_code == 200:
                text = resp.json()['content'][0]['text'].strip()
                if text.startswith('```'):
                    text = text.split('\n', 1)[1].rsplit('```', 1)[0].strip()
                for word in (_json.loads(text) or []):
                    if len(names) >= wanted:
                        break
                    _accept(word)
        except Exception as _e:
            print(f'[listing-gen] name generation fell back: {_e}')

    # Top-up / fallback — consonant-vowel syllables, always pronounceable.
    _CONS = 'bcdfghjklmnprstvwz'
    _VOWS = 'aeiou'

    def _syllabic(length):
        out, use_vowel = [], False
        while len(out) < length:
            out.append(_rand.choice(_VOWS if use_vowel else _CONS))
            use_vowel = not use_vowel
        return ''.join(out)

    attempts = 0
    while len(names) < wanted and attempts < wanted * 200 + 200:
        attempts += 1
        _accept(_syllabic(_rand.choice([4, 5, 6])))

    # Deterministic last resort so this can never return short — the caller
    # indexes the result positionally. 729k combinations, so it always fills.
    if len(names) < wanted:
        from itertools import product as _product
        for combo in _product(_CONS, _VOWS, _CONS, _VOWS, _CONS, _VOWS):
            if len(names) >= wanted:
                break
            _accept(''.join(combo))

    return names[:wanted]


def _listing_gen_generate_inner():
    import requests as _req, random, string, io as _io, json as _json
    import openpyxl
    from openpyxl import load_workbook

    # ── Parse inputs ──────────────────────────────────────────
    form_data_raw = request.form.get('form_data')
    if not form_data_raw:
        return jsonify({'error': 'Missing form_data'}), 400
    try:
        fd = _json.loads(form_data_raw)
    except Exception:
        return jsonify({'error': 'Invalid form_data JSON'}), 400

    # Load template
    template_file = request.files.get('template')
    if template_file:
        template_bytes = template_file.read()
        original_filename = template_file.filename
    elif os.path.exists(LISTING_TEMPLATE_PATH):
        with open(LISTING_TEMPLATE_PATH, 'rb') as f:
            template_bytes = f.read()
        original_filename = 'listing_output.xlsx'
    else:
        return jsonify({'error': 'No template file found. Please upload a template first.'}), 400

    # ── Extract form fields ──────────────────────────────────
    num_skus        = int(fd['num_skus'])
    quantities      = fd['quantities']          # {1:n, 2:n, 3:n, 4:n, 5:n}
    sku_identifier  = fd['sku_identifier'].strip()
    top_keywords    = [k.strip() for k in fd['top_keywords'].split(',') if k.strip()]
    description_raw = fd['description_content'].strip()
    mrp_min         = float(fd['mrp_min']);    mrp_max    = float(fd['mrp_max'])
    price_min       = float(fd['price_min']);  price_max  = float(fd['price_max'])
    len_min         = float(fd['len_min']);    len_max    = float(fd['len_max'])
    bre_min         = float(fd['bre_min']);    bre_max    = float(fd['bre_max'])
    hei_min         = float(fd['hei_min']);    hei_max    = float(fd['hei_max'])
    wgt_min         = float(fd['wgt_min']);    wgt_max    = min(float(fd['wgt_max']), 0.49)
    hsn             = fd['hsn']
    country         = fd['country_of_origin']
    manufacturer    = fd['manufacturer_details']
    packer          = fd['packer_details']
    importer        = fd['importer_details']
    tax_code        = fd['tax_code']
    brand           = fd['brand']
    main_img_urls_by_pack = fd.get('main_image_urls_by_pack', {})  # {pack_size_str: [urls]}
    gallery_img_urls      = fd.get('gallery_image_urls', [])
    mfg_date        = fd.get('mfg_date', '')
    shelf_life      = fd.get('shelf_life', '24')
    ideal_for       = fd.get('ideal_for', 'Men & Women')
    ingredient_type = fd.get('ingredient_type', '')
    product_type    = fd.get('product_type', '')
    min_age         = fd.get('min_age', '')
    max_age         = fd.get('max_age', '')
    qty_per_unit    = int(fd.get('qty_per_unit', 0) or 0)   # quantity for pack of 1
    qty_unit        = fd.get('qty_unit', 'g').strip()        # measuring unit

    # ── Build SKU list with pack sizes ──────────────────────
    sku_rows = []
    for pack_size_str, count_str in quantities.items():
        pack_size = int(pack_size_str)
        count     = int(count_str) if count_str else 0
        for _ in range(count):
            sku_rows.append(pack_size)

    random.shuffle(sku_rows)  # randomise order

    # ── Generate unique SKU IDs ──────────────────────────────
    sku_ids = []
    product_name  = fd.get('product_name', sku_identifier)  # change 1/6
    # Pronounceable 4-6 letter names, coined fresh each run, so the team can
    # say them out loud when discussing which SKU is performing.
    _name_pool = _gen_pronounceable_names(
        len(sku_rows), os.environ.get('ANTHROPIC_API_KEY', ''))
    for _i, pack in enumerate(sku_rows):
        prefix = _name_pool[_i]
        sku_ids.append(f'{prefix} {sku_identifier} {pack} Pack')

    # ── Distribute images evenly ─────────────────────────────
    def distribute(pool, n):
        """Distribute pool items across n slots — each item used ~equally."""
        if not pool: return [''] * n
        result = []
        for i in range(n):
            result.append(pool[i % len(pool)])
        return result

    def shuffled_rounds(pool, n):
        """n picks from `pool`, exhausting every image before any repeats.

        Each round is a full pass over the pool in a fresh random order, so
        with 8 images and 24 rows you get 3 rounds of all 8, each shuffled
        differently. Flipkart QC rejects files that repeat the same image
        across many rows, so maximum spread matters more than randomness.
        """
        if not pool:
            return [''] * n
        out = []
        while len(out) < n:
            this_round = list(pool)
            random.shuffle(this_round)
            out.extend(this_round)
        return out[:n]

    # Build per-pack main URL distribution
    main_urls_by_pack = {}
    for pack_str, urls in main_img_urls_by_pack.items():
        main_urls_by_pack[int(pack_str)] = urls

    # Hero images are assigned per pack size, counted per pack — sku_rows is
    # shuffled, so indexing a pack's pool by the global row index skips and
    # repeats images unevenly.
    _pack_counts = {}
    for _p in sku_rows:
        _pack_counts[_p] = _pack_counts.get(_p, 0) + 1
    main_urls_seq = {
        _p: shuffled_rounds(main_urls_by_pack.get(_p, []), _c)
        for _p, _c in _pack_counts.items()
    }
    main_urls_pos = {_p: 0 for _p in _pack_counts}

    gallery_slots     = num_skus * 4
    gallery_urls_dist = distribute(gallery_img_urls, gallery_slots)

    # ── Call Anthropic API to generate content ───────────────
    anthropic_key = os.environ.get('ANTHROPIC_API_KEY', '')
    if not anthropic_key:
        return jsonify({'error': 'ANTHROPIC_API_KEY not set in environment'}), 500

    keywords_str = ', '.join(top_keywords)
    sku_details  = '\n'.join([f'SKU {i+1}: {sku_ids[i]} (Pack of {sku_rows[i]})' for i in range(num_skus)])

    sku_details_list = []
    for i in range(num_skus):
        pack = sku_rows[i]
        if pack == 1:
            pack_label = 'PACK_OF_1'
        else:
            pack_label = f'PACK_OF_{pack}'
        sku_details_list.append(f'SKU {i+1}: {sku_ids[i]} | {pack_label}')
    sku_details = '\n'.join(sku_details_list)

    # Change 3: Load historical titles for this product to ensure uniqueness
    historical_titles = []
    if os.path.exists(LISTING_PROFILES_PATH):
        try:
            import json as _json_titles
            with open(LISTING_PROFILES_PATH, 'r') as _pf:
                _all_profiles = _json_titles.load(_pf)
            product_name_for_titles = fd.get('product_name', '')
            if product_name_for_titles and product_name_for_titles in _all_profiles:
                historical_titles = _all_profiles[product_name_for_titles].get('generated_titles', [])
        except Exception:
            pass
    hist_titles_str = ''
    if historical_titles:
        hist_titles_str = f"\n\nALREADY USED TITLES (your output must not duplicate ANY of these — even single character difference required):\n" + '\n'.join(f'- {t}' for t in historical_titles[-50:])  # last 50 max

    # ── Generate content in batches ──────────────────────────
    # One request for 50 SKUs would exceed the output token budget and be
    # truncated mid-JSON. Batching keeps each response well inside limits
    # and means a failure loses one batch, not the whole run.
    AI_BATCH_SIZE = 10

    def _build_prompt(idx_list, avoid_titles):
        details = []
        for n_, i_ in enumerate(idx_list):
            pack_ = sku_rows[i_]
            label = 'PACK_OF_1' if pack_ == 1 else f'PACK_OF_{pack_}'
            details.append(f'SKU {n_+1}: {sku_ids[i_]} | {label}')
        details_str = chr(10).join(details)
        avoid_str = ''
        if avoid_titles:
            avoid_str = (
                "\n\nALREADY USED TITLES (your output must not duplicate ANY "
                "of these — even single character difference required):\n"
                + chr(10).join(f'- {t}' for t in avoid_titles[-120:]))
        return f"""You are a Flipkart product listing expert. Generate listing content for {len(idx_list)} SKUs.

Product info: {description_raw}
Top keywords to use: {keywords_str}
SKUs:
{details_str}

STRICT RULES for model_name:
1. Length: MUST be between 70-80 characters including spaces. Count carefully. Pad with benefits/features/adjectives if needed to reach 70. Never exceed 80.
2. Do NOT include the brand name — Flipkart adds it automatically.
3. For PACK_OF_1 SKUs: do NOT mention pack size at all (no "1 Pack", "Pack of 1", "Single", "1 Pc"). Use keywords + benefits only.
4. For PACK_OF_2+: include pack size using EITHER "2 Pc" OR "2 Pack" format (pick randomly). Example: "2 Pc", "3 Pack", "4 Pc".
5. Use 2-3 top keywords naturally. Each SKU MUST have a meaningfully different angle — different benefit, use case, or audience focus.
6. Every model_name in your response MUST be unique — not even one character overlap with others in this batch.

For EACH SKU also generate:
- description: 50-100 words, benefit-focused, slightly different per SKU, use keywords naturally.
- key_features: Exactly 4 features separated by ::

{avoid_str}

Respond ONLY with a JSON array of {len(idx_list)} objects, no markdown, no preamble:
[
  {{
    "sku_index": 0,
    "model_name": "...",
    "description": "...",
    "key_features": "Feature 1::Feature 2::Feature 3::Feature 4"
  }}
]"""

    ai_content = []
    # Titles already spoken for: historical + everything earlier batches made.
    _avoid = list(historical_titles)

    for _b0 in range(0, num_skus, AI_BATCH_SIZE):
        _idx = list(range(_b0, min(_b0 + AI_BATCH_SIZE, num_skus)))
        _prompt = _build_prompt(_idx, _avoid)
        try:
            ai_resp = _req.post(
                'https://api.anthropic.com/v1/messages',
                headers={
                    'x-api-key': anthropic_key,
                    'anthropic-version': '2023-06-01',
                    'content-type': 'application/json',
                },
                json={
                    'model': 'claude-sonnet-4-5',
                    'max_tokens': 8000,
                    'messages': [{'role': 'user', 'content': _prompt}]
                },
                timeout=180
            )
            if ai_resp.status_code != 200:
                return jsonify({'error': f'Anthropic API error {ai_resp.status_code} on SKUs {_idx[0]+1}-{_idx[-1]+1}: {ai_resp.text[:200]}'}), 500

            ai_text = ai_resp.json()['content'][0]['text'].strip()
            if ai_text.startswith('```'):
                ai_text = ai_text.split(chr(10), 1)[1].rsplit('```', 1)[0].strip()
            _batch = _json.loads(ai_text)
            if not isinstance(_batch, list):
                raise ValueError('expected a JSON array')
            if len(_batch) < len(_idx):
                raise ValueError(
                    f'got {len(_batch)} items, expected {len(_idx)} '
                    '(response may have been truncated)')

            for _n, _item in enumerate(_batch[:len(_idx)]):
                _item['sku_index'] = _idx[_n]
                ai_content.append(_item)
                _t = (_item.get('model_name') or '').strip()
                if _t:
                    _avoid.append(_t)

        except Exception as e:
            return jsonify({'error': f'Content generation failed on SKUs {_idx[0]+1}-{_idx[-1]+1}: {e}'}), 500

    # ── Change 3: Post-generation uniqueness enforcement ─────
    # Deduplicate titles within this batch + against historical
    seen_titles = set(t.lower() for t in historical_titles)
    for item in ai_content:
        title = item.get('model_name', '').strip()
        title_lower = title.lower()
        if title_lower in seen_titles:
            # Append a short differentiator to make it unique
            suffixes = [' - Fast Relief', ' for Daily Use', ' Advanced Formula',
                        ' Natural Care', ' - Herbal Blend', ' for Best Results',
                        ' - Deep Action', ' Effective Formula']
            for suffix in suffixes:
                candidate = (title + suffix)[:80]
                if candidate.lower() not in seen_titles and len(candidate) >= 70:
                    item['model_name'] = candidate
                    seen_titles.add(candidate.lower())
                    break
            else:
                # Last resort: truncate and append index
                item['model_name'] = (title[:74] + f' V{ai_content.index(item)+1}')[:80]
                seen_titles.add(item['model_name'].lower())
        else:
            seen_titles.add(title_lower)

    # ── Change 3: Persist newly generated titles to profile ──
    new_titles = [item.get('model_name', '').strip() for item in ai_content if item.get('model_name')]
    if new_titles and os.path.exists(LISTING_PROFILES_PATH):
        try:
            import json as _json_save
            with open(LISTING_PROFILES_PATH, 'r') as _pf:
                _all_profiles = _json_save.load(_pf)
            product_name_save = fd.get('product_name', '')
            if product_name_save:
                if product_name_save not in _all_profiles:
                    _all_profiles[product_name_save] = {}
                existing = _all_profiles[product_name_save].get('generated_titles', [])
                _all_profiles[product_name_save]['generated_titles'] = existing + new_titles
                _tmp = LISTING_PROFILES_PATH + '.tmp'
                with open(_tmp, 'w') as _pf:
                    _json_save.dump(_all_profiles, _pf, indent=2)
                os.replace(_tmp, LISTING_PROFILES_PATH)
        except Exception as _te:
            print(f'[ListingGen] Title save failed: {_te}')

    # ── Load and fill the template ───────────────────────────
    # ── Load and fill the template (xls/xlsx) ───────────────────────
    # Detect format — .xls needs xlrd→openpyxl conversion
    fmt_file = LISTING_TEMPLATE_PATH + '.fmt'
    stored_is_xls = os.path.exists(fmt_file) and open(fmt_file).read().strip() == 'xls'
    # Also check if uploaded template file is xls
    tpl_file = request.files.get('template')
    upload_is_xls = tpl_file and tpl_file.filename.lower().endswith('.xls') and not tpl_file.filename.lower().endswith('.xlsx')
    is_xls = upload_is_xls or (not tpl_file and stored_is_xls)

    if is_xls:
        # Use xlutils to fill xls directly — preserves all formatting, returns .xls
        import xlrd as _xlrd
        from xlutils.copy import copy as _xl_copy
        _xls_rb = _xlrd.open_workbook(file_contents=template_bytes, formatting_info=True)
        _xls_wb = _xl_copy(_xls_rb)
        # Find category sheet index
        _sheet_names = _xls_rb.sheet_names()
        _SKIP = {'Summary Sheet','Index','DropDownValuesForColumn27','DropDownValuesForColumn33',
                 'DropDownValuesForColumn31','Listing FAQ Sheet','Image GuideLines',
                 'MatchingAttributes','VariantAttributes','Parent Variant Products','template_version'}
        _cat_sheet = next((n for n in _sheet_names if n not in _SKIP), None)
        if not _cat_sheet:
            raise RuntimeError('Could not identify category sheet in xls template')
        _xls_ws_r = _xls_rb.sheet_by_name(_cat_sheet)  # read-only for column lookup
        _xls_ws_w = _xls_wb.get_sheet(_cat_sheet)       # writable sheet

        # Build column name → index map from header row
        _col_map = {}
        for _c in range(_xls_ws_r.ncols):
            _h = _xls_ws_r.cell_value(0, _c)
            if _h: _col_map[str(_h)] = _c

        # Find first empty data row (skip header)
        _data_start_row = 1
        # Helper to write a value to a named column in a given row
        def _write_col(row, col_name, value):
            if col_name in _col_map and value is not None and str(value).strip():
                _xls_ws_w.write(row, _col_map[col_name], value)

        # We'll fill data row by row below (same logic as xlsx path but using _write_col)
        # Store reference for later use
        _xls_mode   = True
        _xls_out_wb = _xls_wb
        wb           = None  # signal to use xls path below
        original_filename = (original_filename or 'listing_output').rsplit('.', 1)[0] + '.xls'
    else:
        _xls_mode = False
        wb = load_workbook(_io.BytesIO(template_bytes))

    # Identify the category sheet (3rd-ish sheet, not a known utility sheet)
    SKIP_SHEETS = {'Summary Sheet', 'Index', 'DropDownValuesForColumn27', 'DropDownValuesForColumn33',
                   'DropDownValuesForColumn31', 'Listing FAQ Sheet', 'Image GuideLines', 'MatchingAttributes',
                   'VariantAttributes', 'Parent Variant Products', 'template_version'}
    unfilled_blue = []

    if _xls_mode:
        # XLS path — use xlrd col_map and xlutils writable sheet already set up above
        category_sheet = _cat_sheet
        ws = None
        col_map = _col_map

        # Track unfilled blue fields using xlrd colour info
        BLUE_IDX   = 12
        AUTO_HANDLED = {
            'Flipkart Product Link', 'Flipkart Serial Number', 'Catalog QC Status',
            'QC Failed Reason (if any)', 'Product Data Status', 'Disapproval Reason (if any)',
            'Seller SKU ID', 'Listing Status', 'MRP (INR)', 'Your selling price (INR)',
            'Fullfilment by', 'Procurement type', 'Procurement SLA (DAY)', 'Stock',
            'Shipping provider', 'Local handling fee (INR)', 'Zonal handling fee (INR)',
            'National handling fee (INR)', 'Length (CM)', 'Breadth (CM)', 'Height (CM)',
            'Weight (KG)', 'HSN', 'Country Of Origin', 'Manufacturer Details',
            'Packer Details', 'Importer Details', 'Tax Code', 'Brand', 'Ideal For',
            'Ingredient Type', 'Type', 'Minimum Age (Month)', 'Maximum Age (Month)',
            'Model Name', 'Quantity', 'Quantity - Measuring Unit', 'Pack of',
            'Main Image URL', 'Other Image URL 1', 'Other Image URL 2',
            'Other Image URL 3', 'Other Image URL 4', 'Description', 'Key Features',
            'Search Keywords', 'Items Included', 'Model Number',
        }
        dynamic_provided = set(fd.get('dynamic_fields', {}).keys())
        for _c in range(_xls_ws_r.ncols):
            _h = _xls_ws_r.cell_value(0, _c)
            if not _h: continue
            _xf = _xls_rb.xf_list[_xls_ws_r.cell_xf_index(0, _c)]
            if _xf.background.pattern_colour_index == BLUE_IDX and str(_h) not in AUTO_HANDLED and str(_h) not in dynamic_provided:
                unfilled_blue.append(str(_h))

        def set_cell(row, col_name, value):
            if col_name in col_map and value is not None and str(value).strip() != '':
                _xls_ws_w.write(row - 1, col_map[col_name], value)  # xlwt is 0-indexed
    else:
        # XLSX path
        category_sheet = None
        for name in wb.sheetnames:
            if name not in SKIP_SHEETS:
                category_sheet = name
                break
        if not category_sheet:
            return jsonify({'error': 'Could not identify category sheet in template'}), 400
        ws = wb[category_sheet]
        col_map = {}
        BLUE   = 'FF8DB4E2'
        PURPLE = 'FFCC99FF'
        GREEN  = 'FF94D050'
        GREEN_FILL = {'Other Image URL 1', 'Other Image URL 2', 'Other Image URL 3', 'Other Image URL 4', 'Description', 'Key Features'}
        for col in range(1, ws.max_column + 1):
            cell  = ws.cell(row=1, column=col)
            hdr   = cell.value
            if not hdr: continue
            fill  = cell.fill
            color = fill.fgColor.rgb if fill and fill.fgColor and fill.fgColor.type == 'rgb' else None
            col_map[hdr] = col
            AUTO_HANDLED = {
                'Flipkart Product Link', 'Flipkart Serial Number', 'Catalog QC Status',
                'QC Failed Reason (if any)', 'Product Data Status', 'Disapproval Reason (if any)',
                'Seller SKU ID', 'Listing Status', 'MRP (INR)', 'Your selling price (INR)',
                'Fullfilment by', 'Procurement type', 'Procurement SLA (DAY)', 'Stock',
                'Shipping provider', 'Local handling fee (INR)', 'Zonal handling fee (INR)',
                'National handling fee (INR)', 'Length (CM)', 'Breadth (CM)', 'Height (CM)',
                'Weight (KG)', 'HSN', 'Country Of Origin', 'Manufacturer Details',
                'Packer Details', 'Importer Details', 'Tax Code', 'Brand', 'Ideal For',
                'Ingredient Type', 'Type', 'Minimum Age (Month)', 'Maximum Age (Month)',
                'Model Name', 'Quantity', 'Quantity - Measuring Unit', 'Pack of',
                'Main Image URL', 'Other Image URL 1', 'Other Image URL 2',
                'Other Image URL 3', 'Other Image URL 4', 'Description', 'Key Features',
                'Search Keywords', 'Items Included', 'Model Number',
            }
            dynamic_provided = set(fd.get('dynamic_fields', {}).keys())
            if color == BLUE and hdr not in AUTO_HANDLED and hdr not in dynamic_provided:
                unfilled_blue.append(hdr)

        def set_cell(row, col_name, value):
            if col_name in col_map:
                ws.cell(row=row, column=col_map[col_name]).value = value

    # ── Write rows starting at row 5 ────────────────────────
    # Search Keywords: FK allows max 5 — pick random 5 from top_keywords
    import random as _random
    search_kw_sample = _random.sample(top_keywords, min(5, len(top_keywords)))
    search_kw_str = '::'.join(search_kw_sample)

    for i, pack_size in enumerate(sku_rows):
        row      = 5 + i
        ai       = ai_content[i]
        # Quantity: multiply base unit qty by pack size; fall back to pack_size if not provided
        qty_val  = (qty_per_unit * pack_size) if qty_per_unit > 0 else pack_size

        # Fixed fields
        set_cell(row, 'Seller SKU ID',           sku_ids[i])
        set_cell(row, 'Listing Status',           'Active')
        set_cell(row, 'MRP (INR)',                random.randint(int(mrp_min), int(mrp_max)))
        set_cell(row, 'Your selling price (INR)', random.randint(int(price_min), int(price_max)))
        set_cell(row, 'Fullfilment by',           'Seller')
        set_cell(row, 'Procurement type',         'express')
        set_cell(row, 'Procurement SLA (DAY)',    1)
        set_cell(row, 'Stock',                    500)
        set_cell(row, 'Shipping provider',        'Flipkart')
        set_cell(row, 'Local handling fee (INR)', 0)
        set_cell(row, 'Zonal handling fee (INR)', 0)
        set_cell(row, 'National handling fee (INR)', 0)
        set_cell(row, 'Length (CM)',  round(random.uniform(len_min, len_max), 2))
        set_cell(row, 'Breadth (CM)', round(random.uniform(bre_min, bre_max), 2))
        set_cell(row, 'Height (CM)',  round(random.uniform(hei_min, hei_max), 2))
        set_cell(row, 'Weight (KG)',  round(random.uniform(wgt_min, min(wgt_max, 0.49)), 3))
        set_cell(row, 'HSN',                      hsn)
        set_cell(row, 'Country Of Origin',        country)
        set_cell(row, 'Manufacturer Details',     manufacturer)
        set_cell(row, 'Packer Details',           packer)
        set_cell(row, 'Importer Details',         importer)
        set_cell(row, 'Tax Code',                 tax_code)
        set_cell(row, 'Brand',                    brand)
        set_cell(row, 'Ideal For',                ideal_for)
        set_cell(row, 'Ingredient Type',          ingredient_type)
        set_cell(row, 'Type',                     product_type)
        set_cell(row, 'Minimum Age (Month)',      int(min_age) if min_age else None)
        set_cell(row, 'Maximum Age (Month)',      int(max_age) if max_age else None)
        set_cell(row, 'Pack of',                  pack_size)
        set_cell(row, 'Quantity',                 qty_val)
        set_cell(row, 'Quantity - Measuring Unit', qty_unit)
        set_cell(row, 'Items Included',           f'{pack_size} x {product_name}')
        if mfg_date:
            set_cell(row, 'Manufacturing date',   mfg_date)
        if shelf_life:
            set_cell(row, 'Shelf Life (MONTHS)',  int(shelf_life))
            set_cell(row, 'Max Shelf Life',       int(shelf_life))
            set_cell(row, 'Max Shelf Life - Measuring Unit', 'Months')

        # Images — pack-specific hero pool, advanced per pack size
        _seq      = main_urls_seq.get(pack_size, [])
        _k        = main_urls_pos.get(pack_size, 0)
        main_url  = _seq[_k] if _k < len(_seq) else ''
        main_urls_pos[pack_size] = _k + 1
        set_cell(row, 'Main Image URL',      main_url)
        set_cell(row, 'Other Image URL 1',   gallery_urls_dist[i * 4])
        set_cell(row, 'Other Image URL 2',   gallery_urls_dist[i * 4 + 1])
        set_cell(row, 'Other Image URL 3',   gallery_urls_dist[i * 4 + 2])
        set_cell(row, 'Other Image URL 4',   gallery_urls_dist[i * 4 + 3])

        # Claude-generated content
        set_cell(row, 'Model Name',          ai['model_name'])
        set_cell(row, 'Description',         ai['description'])
        set_cell(row, 'Key Features',        ai['key_features'])
        set_cell(row, 'Search Keywords',     search_kw_str)

        # Model Number — the SKU identifier (mandatory in some categories)
        set_cell(row, 'Model Number',        sku_identifier)

    # ── Change 7: Write dynamic (category-specific) fields ──────
    dynamic_fields_data = fd.get('dynamic_fields', {})
    for field_name, field_value in dynamic_fields_data.items():
        if field_value and field_name in col_map:
            for i in range(num_skus):
                set_cell(5 + i, field_name, field_value)

    # ── Save and return ──────────────────────────────────────
    out_buf = _io.BytesIO()
    if _xls_mode:
        _xls_out_wb.save(out_buf)
        out_buf.seek(0)
        safe_name = original_filename if original_filename.endswith('.xls') else original_filename + '.xls'
        return send_file(
            out_buf,
            as_attachment=True,
            download_name=safe_name,
            mimetype='application/vnd.ms-excel'
        ), 200, {'X-Unfilled-Fields': _json.dumps(unfilled_blue)}
    else:
        wb.save(out_buf)
        out_buf.seek(0)
        safe_name = original_filename if original_filename.endswith('.xlsx') else original_filename + '.xlsx'
        return send_file(
            out_buf,
            as_attachment=True,
            download_name=safe_name,
            mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'
        ), 200, {'X-Unfilled-Fields': _json.dumps(unfilled_blue)}






# ─────────────────────────────────────────────
# LISTING GENERATOR
# ─────────────────────────────────────────────

_LG_OUTPUT_DIR = os.path.join(_data_dir, 'lg_outputs')
os.makedirs(_LG_OUTPUT_DIR, exist_ok=True)

def _upload_to_imgbb(image_bytes, filename):
    """Upload image bytes to ImgBB anonymous upload. Returns public URL or raises."""
    import urllib.request as _ur, urllib.parse as _up
    import base64 as _b64
    # ImgBB free anonymous upload (no API key needed for basic use)
    # Uses the public upload endpoint
    IMGBB_API = 'https://api.imgbb.com/1/upload'
    api_key   = os.environ.get('IMGBB_API_KEY', '')
    b64_data  = _b64.b64encode(image_bytes).decode()
    if api_key:
        payload = _up.urlencode({'key': api_key, 'image': b64_data, 'name': filename}).encode()
    else:
        # Anonymous upload via freeimagehost fallback — use catbox.moe
        # catbox.moe supports anonymous uploads via multipart
        import io as _io
        boundary = 'boundary1234567890'
        body = (
            f'--{boundary}\r\n'
            f'Content-Disposition: form-data; name="reqtype"\r\n\r\n'
            f'fileupload\r\n'
            f'--{boundary}\r\n'
            f'Content-Disposition: form-data; name="fileToUpload"; filename="{filename}"\r\n'
            f'Content-Type: image/jpeg\r\n\r\n'
        ).encode() + image_bytes + f'\r\n--{boundary}--\r\n'.encode()
        req = _ur.Request('https://catbox.moe/user/api.php', data=body,
                          headers={'Content-Type': f'multipart/form-data; boundary={boundary}'})
        try:
            resp = _ur.urlopen(req, timeout=20)
            url  = resp.read().decode().strip()
            if url.startswith('http'): return url
        except Exception as e:
            raise RuntimeError(f'Image upload failed: {e}')
        raise RuntimeError('Image upload returned unexpected response')
    if api_key:
        req  = _ur.Request(IMGBB_API, data=payload,
                           headers={'Content-Type': 'application/x-www-form-urlencoded'})
        try:
            resp = _ur.urlopen(req, timeout=20)
            data = json.loads(resp.read())
            return data['data']['url']
        except Exception as e:
            raise RuntimeError(f'ImgBB upload failed: {e}')


def _rand_int(mn, mx):
    import random
    mn, mx = int(mn), int(mx)
    if mn > mx: mn, mx = mx, mn
    return random.randint(mn, mx)

def _rand_float(mn, mx, dp=2):
    import random
    mn, mx = float(mn), float(mx)
    if mn > mx: mn, mx = mx, mn
    return round(random.uniform(mn, mx), dp)

_RANDOM_PREFIXES = [
    'Aero','Bolt','Calm','Dusk','Echo','Flux','Glen','Halo','Iris','Jade',
    'Kite','Lume','Mira','Nova','Onyx','Plex','Quro','Reef','Sola','Tide',
    'Urve','Vibe','Wren','Xeno','Yore','Zest','Arch','Brim','Cove','Dawn',
    'Edge','Fern','Glow','Haze','Isle','Just','Keen','Lark','Mist','Norm',
    'Opal','Pine','Quay','Rune','Sage','Tuft','Unix','Vale','Ward','Xtra',
]

def _gen_sku_prefix():
    import random
    return random.choice(_RANDOM_PREFIXES)

def _distribute_evenly(items, n):
    """Distribute `items` list across n slots as evenly as possible."""
    import random
    result = []
    for i in range(n):
        result.append(items[i % len(items)])
    random.shuffle(result)
    return result

def _detect_category_sheet(wb):
    """Find the category/vertical sheet (not Summary, Index, DropDown*, etc.)"""
    skip = {'summary sheet', 'index', 'listing faq sheet', 'image guidelines',
            'matchingattributes', 'variantattributes', 'parent variant products',
            'template_version'}
    for name in wb.sheetnames:
        if name.lower().startswith('dropdown'): continue
        if name.lower() in skip: continue
        return name
    return wb.sheetnames[2] if len(wb.sheetnames) > 2 else wb.sheetnames[0]

def _get_col_colors(ws):
    """
    Return dict: col_index (1-based) -> {'header': str, 'color': str}
    Colors: blue=8DB4E2, purple=CC99FF, green=94D050, grey=C0C0C0
    """
    cols = {}
    for col in range(1, ws.max_column + 1):
        cell = ws.cell(row=1, column=col)
        if not cell.value:
            continue
        fill  = cell.fill
        color = ''
        if fill and fill.fgColor and fill.fgColor.type == 'rgb':
            color = fill.fgColor.rgb[-6:].upper()  # strip alpha
        cols[col] = {'header': str(cell.value).strip(), 'color': color}
    return cols

def _col_by_header(col_map, header_name):
    """Find column index by header string (case-insensitive partial match)."""
    hn = header_name.lower()
    for idx, info in col_map.items():
        if info['header'].lower() == hn:
            return idx
    return None

BLUE   = '8DB4E2'
PURPLE = 'CC99FF'
GREEN  = '94D050'
GREY   = 'C0C0C0'

# Columns we explicitly fill (blue+purple, and 6 green ones)
_FILL_GREEN_HEADERS = {
    'other image url 1', 'other image url 2', 'other image url 3', 'other image url 4',
    'description', 'key features',
}
# Blue columns we skip (Flipkart fills them)
_SKIP_BLUE_HEADERS = {
    'flipkart serial number', 'catalog qc status', 'qc failed reason (if any)',
}

def _generate_ai_content(n_skus, sku_identifier, keywords_list, desc_content,
                          pack_assignments, brand):
    """Call Claude API to generate titles, descriptions, and key features for all SKUs."""
    import requests as _req

    api_key = os.environ.get('ANTHROPIC_API_KEY', '')
    if not api_key:
        raise RuntimeError('ANTHROPIC_API_KEY not set in Railway env vars')

    kw_str = ', '.join(keywords_list)
    pack_info = ', '.join([f'SKU {i+1}: Pack-{p}' for i, p in enumerate(pack_assignments)])

    prompt = f"""You are an expert Flipkart product listing copywriter. Generate listing content for {n_skus} SKUs of "{sku_identifier}" by brand "{brand}".

Top keywords to optimise for (use naturally): {kw_str}
Pack assignments: {pack_info}
Product info: {desc_content}

Generate a JSON object with this exact structure:
{{
  "skus": [
    {{
      "model_name": "...",
      "description": "...",
      "key_features": "Feature 1::Feature 2::Feature 3::Feature 4",
      "search_keywords": "kw1::kw2::kw3::kw4::kw5"
    }}
  ]
}}

Rules:
- model_name: 70-80 characters including spaces. Must contain the brand name and 2-3 top keywords. Each SKU title should have slight variation in word order or angle. Include pack size naturally (e.g. "Pack of 2", "Combo 2Pc").
- description: 50-100 words. Unique angle per SKU. Use keywords naturally. Professional tone.
- key_features: Exactly 4 features separated by "::". Each feature is a short punchy phrase (5-10 words). Vary across SKUs.
- search_keywords: 5 keywords from the top keywords list separated by "::"
- Return ONLY the JSON object. No markdown, no explanation."""

    resp = _req.post(
        'https://api.anthropic.com/v1/messages',
        headers={
            'x-api-key': api_key,
            'anthropic-version': '2023-06-01',
            'content-type': 'application/json',
        },
        json={
            'model': 'claude-sonnet-4-5',
            'max_tokens': 4000,
            'messages': [{'role': 'user', 'content': prompt}]
        },
        timeout=120
    )
    if resp.status_code != 200:
        raise RuntimeError(f'Claude API error {resp.status_code}: {resp.text[:200]}')

    raw = resp.json()['content'][0]['text'].strip()
    # Strip markdown fences if any
    if raw.startswith('```'):
        raw = raw.split('```')[1]
        if raw.startswith('json'): raw = raw[4:]
    data = json.loads(raw.strip())
    return data['skus']


@app.route('/api/listing-generate', methods=['POST'])
def listing_generate():
    """
    Receive form data + files, generate filled XLSX listing template.
    Steps:
    1. Upload all images to catbox.moe
    2. Generate AI content via Claude
    3. Fill XLSX and save to lg_outputs dir
    4. Return filename for download
    """
    try:
        import random
        from openpyxl import load_workbook
        from io import BytesIO

        # ── Parse inputs ──
        def gi(k, default=''): return request.form.get(k, default).strip()
        n_skus      = int(gi('n_skus', '0'))
        sku_ident   = gi('sku_identifier')
        keywords    = [k.strip() for k in gi('keywords').split(',') if k.strip()]
        desc        = gi('desc_content')
        mrp_min, mrp_max = int(gi('mrp_min','100')), int(gi('mrp_max','200'))
        sp_min,  sp_max  = int(gi('sp_min','80')),   int(gi('sp_max','180'))
        len_min, len_max = int(gi('len_min','5')),    int(gi('len_max','15'))
        br_min,  br_max  = int(gi('br_min','5')),     int(gi('br_max','15'))
        ht_min,  ht_max  = int(gi('ht_min','5')),     int(gi('ht_max','20'))
        wt_min,  wt_max  = float(gi('wt_min','0.1')), min(float(gi('wt_max','0.4')), 0.49)
        hsn         = gi('hsn')
        country     = gi('country','India')
        manufacturer= gi('manufacturer')
        packer      = gi('packer')
        importer    = gi('importer','')
        tax_code    = gi('tax_code','GST_5')
        brand       = gi('brand')
        pack_counts = {i: int(gi(f'pack{i}','0')) for i in range(1,6)}

        # Build pack assignment list: [1,1,1,2,2] etc.
        pack_assignments = []
        for pack_size, count in pack_counts.items():
            pack_assignments.extend([pack_size] * count)
        random.shuffle(pack_assignments)

        # ── Template file ──
        tmpl_file = request.files.get('template')
        if not tmpl_file:
            return jsonify({'error': 'No template file uploaded'}), 400
        orig_filename = tmpl_file.filename
        tmpl_bytes = tmpl_file.read()

        # ── Upload images ──
        main_files    = request.files.getlist('main_images')
        gallery_files = request.files.getlist('gallery_images')

        def upload_files(file_list):
            urls = []
            for f in file_list:
                data = f.read()
                url  = _upload_to_imgbb(data, f.filename)
                urls.append(url)
            return urls

        main_urls    = upload_files(main_files)
        gallery_urls = upload_files(gallery_files)

        # Distribute main images evenly across SKUs
        main_assigned    = _distribute_evenly(main_urls, n_skus)
        # For gallery: assign 4 per SKU by picking randomly
        gallery_assigned = []
        for i in range(n_skus):
            picks = []
            pool  = gallery_urls[:]
            random.shuffle(pool)
            for j in range(4):
                picks.append(pool[j % len(pool)])
            gallery_assigned.append(picks)

        # ── Generate AI content ──
        ai_skus = _generate_ai_content(n_skus, sku_ident, keywords, desc,
                                        pack_assignments, brand)

        # ── Load and fill XLSX ──
        wb  = load_workbook(BytesIO(tmpl_bytes))
        cat_sheet = _detect_category_sheet(wb)
        ws  = wb[cat_sheet]
        col_map = _get_col_colors(ws)

        # Find which blue cols are NOT handled (for warnings)
        handled_headers = {
            'seller sku id', 'listing status', 'mrp (inr)', 'your selling price (inr)',
            'fullfilment by', 'procurement type', 'procurement sla (day)', 'stock',
            'shipping provider', 'local handling fee (inr)', 'zonal handling fee (inr)',
            'national handling fee (inr)', 'length (cm)', 'breadth (cm)', 'height (cm)',
            'weight (kg)', 'hsn', 'country of origin', 'manufacturer details',
            'packer details', 'importer details', 'tax code', 'brand',
            'quantity', 'quantity - measuring unit', 'pack of', 'items included',
            'main image url', 'other image url 1', 'other image url 2',
            'other image url 3', 'other image url 4', 'model name', 'model number',
            'description', 'key features', 'search keywords',
            'ideal for', 'ingredient type', 'type', 'minimum age (month)',
            'maximum age (month)', 'shelf life (months)', 'max shelf life',
            'max shelf life - measuring unit', 'flavor', 'fluorodine',
            'applied for', 'vegetarian', 'certification',
        }
        warnings = []
        for idx, info in col_map.items():
            if info['color'] in (BLUE, PURPLE):
                hdr = info['header'].lower()
                if hdr in _SKIP_BLUE_HEADERS: continue
                if info['header'].lower() == 'flipkart product link': continue
                if hdr not in handled_headers:
                    warnings.append(info['header'])

        # Helper: find col index by header
        def col(name):
            return _col_by_header(col_map, name)

        data_row_start = 5  # rows 1-4 are header/instructions
        for i in range(n_skus):
            row   = data_row_start + i
            pack  = pack_assignments[i]
            ai    = ai_skus[i] if i < len(ai_skus) else ai_skus[-1]
            prefix = _gen_sku_prefix()
            sku_id = f'{prefix} {sku_ident} {pack} Pack'

            def s(header, value):
                c_idx = col(header)
                if c_idx: ws.cell(row=row, column=c_idx, value=value)

            s('Seller SKU ID',             sku_id)
            s('Listing Status',            'Active')
            s('MRP (INR)',                 _rand_int(mrp_min, mrp_max))
            s('Your selling price (INR)',  _rand_int(sp_min, sp_max))
            s('Fullfilment by',            'Seller')
            s('Procurement type',          'express')
            s('Procurement SLA (DAY)',     1)
            s('Stock',                     500)
            s('Shipping provider',         'Flipkart')
            s('Local handling fee (INR)',  0)
            s('Zonal handling fee (INR)',  0)
            s('National handling fee (INR)', 0)
            s('Length (CM)',               _rand_int(len_min, len_max))
            s('Breadth (CM)',              _rand_int(br_min, br_max))
            s('Height (CM)',               _rand_int(ht_min, ht_max))
            # Weight: random float between min and max, capped at 0.49
            wt = round(random.uniform(wt_min, wt_max), 2)
            s('Weight (KG)',               wt)
            s('HSN',                       hsn)
            s('Country Of Origin',         country)
            s('Manufacturer Details',      manufacturer)
            s('Packer Details',            packer)
            if importer: s('Importer Details', importer)
            s('Tax Code',                  tax_code)
            s('Brand',                     brand)
            s('Pack of',                   pack)
            s('Quantity',                  pack)   # same as pack size (units)
            s('Quantity - Measuring Unit', 'g')
            s('Items Included',            f'{pack} x {sku_ident}')
            s('Model Name',               ai.get('model_name', ''))
            # Model Number — use first keyword if col exists
            if col('Model Number'):
                s('Model Number', keywords[i % len(keywords)])
            s('Main Image URL',            main_assigned[i])
            gal = gallery_assigned[i]
            for gi_idx, gal_col in enumerate(['Other Image URL 1','Other Image URL 2',
                                               'Other Image URL 3','Other Image URL 4'], 0):
                if gi_idx < len(gal): s(gal_col, gal[gi_idx])
            s('Description',              ai.get('description', ''))
            s('Key Features',             ai.get('key_features', ''))
            s('Search Keywords',          ai.get('search_keywords', ''))

            # Category-specific constants (toothpaste & common health products)
            s('Ideal For',                'Men & Women')
            s('Ingredient Type',          'Herbal')
            s('Minimum Age (Month)',       3)
            s('Maximum Age (Month)',       70)

        # Save output
        safe_name = re.sub(r'[^A-Za-z0-9_.\-]', '_', orig_filename)
        out_path  = os.path.join(_LG_OUTPUT_DIR, safe_name)
        wb.save(out_path)

        return jsonify({
            'ok':        True,
            'filename':  safe_name,
            'n_skus':    n_skus,
            'warnings':  warnings,
        })

    except Exception as e:
        traceback.print_exc()
        return jsonify({'error': str(e)}), 500


@app.route('/api/listing-download/<filename>')
def listing_download(filename):
    """Serve the generated XLSX file."""
    # Sanitise
    safe = re.sub(r'[^A-Za-z0-9_.\-]', '_', filename)
    path = os.path.join(_LG_OUTPUT_DIR, safe)
    if not os.path.exists(path):
        return 'File not found', 404
    return send_file(path, as_attachment=True, download_name=filename)


if __name__ == '__main__':
    import os
    _register_telegram_webhook()
    _start_keepalive()
    port = int(os.environ.get('PORT', 5050))
    print(f"\U0001f3f7\ufe0f  Flipkart Ops Hub running at http://localhost:{port}")
    app.run(host='0.0.0.0', port=port, debug=False)
