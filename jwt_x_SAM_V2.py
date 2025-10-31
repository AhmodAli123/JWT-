#!/usr/bin/env python3
"""
Ultra-fast async Telegram bot with auto GitHub upload.
Designed for VPS (2 CPU / 4 GB). Owner-only.
"""

import os
import io
import json
import time
import base64
import asyncio
import stat
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor

import telebot
import httpx
from dotenv import load_dotenv, set_key, dotenv_values

# -------- CONFIG --------
# Replace with your Telegram bot token (or load from env)
TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN", "8350818003:AAHG9UUrBUt2vnq7nYEzy1G2B2ca9TEmFjY")
bot = telebot.TeleBot(TELEGRAM_TOKEN)

# Owner and channel (owner id numeric)
OWNER_ID = 7631823853
CHANNEL_USERNAME = "@my_fast_channel"

# Tunables (change per VPS capacity)
MAX_CONCURRENCY = int(os.getenv("MAX_CONCURRENCY", "650"))   # concurrent HTTP requests
REQUEST_TIMEOUT = float(os.getenv("REQUEST_TIMEOUT", "3.0"))  # per request timeout
RETRIES = int(os.getenv("RETRY_LIMIT", "2"))                 # per-uid retries
PROGRESS_BATCH = int(os.getenv("PROGRESS_BATCH", "200"))     # Telegram progress updates frequency
GITHUB_BATCH_UPLOAD_EVERY = int(os.getenv("GITHUB_BATCH_UPLOAD_EVERY", "0")) 
# if >0, push to GitHub every N tokens generated; 0 => only push after full run

# API URL for token generation
API_URL = os.getenv("API_URL", "https://jwt-x-sam.vercel.app/token?uid={uid}&password={password}")

# Local env file to store GitHub config (created/updated via /setgithub by owner)
ENV_FILE = ".bot_config.env"
load_dotenv(ENV_FILE)

# Create env file if not exists
if not os.path.exists(ENV_FILE):
    open(ENV_FILE, "a").close()
    os.chmod(ENV_FILE, stat.S_IRUSR | stat.S_IWUSR)  # 0o600

# -------- Helpers --------
def is_owner(user_id):
    return str(user_id) == str(OWNER_ID)

def is_subscribed(user_id):
    try:
        m = bot.get_chat_member(CHANNEL_USERNAME, user_id)
        return m.status in ["member", "administrator", "creator"]
    except Exception:
        return False

def save_github_config(token: str, repo_full: str, branch: str, path: str):
    """
    Store GitHub config securely into .bot_config.env (owner-only command calls this).
    """
    set_key(ENV_FILE, "GITHUB_TOKEN", token)
    set_key(ENV_FILE, "GITHUB_REPO", repo_full)
    set_key(ENV_FILE, "GITHUB_BRANCH", branch)
    set_key(ENV_FILE, "GITHUB_PATH", path)
    # ensure file permission 600
    os.chmod(ENV_FILE, stat.S_IRUSR | stat.S_IWUSR)

def load_github_config():
    cfg = dotenv_values(ENV_FILE)
    return {
        "token": cfg.get("GITHUB_TOKEN"),
        "repo": cfg.get("GITHUB_REPO"),
        "branch": cfg.get("GITHUB_BRANCH", "main"),
        "path": cfg.get("GITHUB_PATH", "token_ind.json")
    }

def make_contents_api_url(repo_full: str, path: str):
    # returns full API url for contents endpoint
    owner_repo = repo_full.strip("/")
    return f"https://api.github.com/repos/{owner_repo}/contents/{path}"

# -------- Async GitHub helpers --------
async def github_get_sha_and_info(client: httpx.AsyncClient, api_url: str, headers: dict, branch: str = None):
    params = {}
    if branch:
        params["ref"] = branch
    try:
        resp = await client.get(api_url, headers=headers, params=params, timeout=10.0)
        if resp.status_code == 200:
            data = resp.json()
            return data.get("sha"), data
        return None, None
    except Exception:
        return None, None

async def github_put_file(client: httpx.AsyncClient, api_url: str, headers: dict, content_b64: str, message: str, sha: str=None, branch: str=None):
    payload = {"message": message, "content": content_b64}
    if sha:
        payload["sha"] = sha
    if branch:
        payload["branch"] = branch
    resp = await client.put(api_url, headers=headers, json=payload, timeout=30.0)
    return resp

async def push_to_github_async(results_list):
    cfg = load_github_config()
    token = cfg.get("token")
    repo = cfg.get("repo")
    branch = cfg.get("branch") or "main"
    path = cfg.get("path") or "token_ind.json"

    if not token or not repo:
        return False, "GitHub not configured. Use /setgithub to set token and repo."

    api_url = make_contents_api_url(repo, path)
    headers = {"Authorization": f"token {token}", "Accept": "application/vnd.github.v3+json"}

    content_str = json.dumps(results_list, indent=4)
    b64 = base64.b64encode(content_str.encode("utf-8")).decode("utf-8")

    limits = httpx.Limits(max_keepalive_connections=MAX_CONCURRENCY, max_connections=MAX_CONCURRENCY)
    async with httpx.AsyncClient(limits=limits) as client:
        sha, _ = await github_get_sha_and_info(client, api_url, headers, branch)
        message = f"Auto update from bot at {datetime.utcnow().isoformat()}Z"
        resp = await github_put_file(client, api_url, headers, b64, message, sha=sha, branch=branch)
        if resp.status_code in (200, 201):
            return True, "Uploaded"
        else:
            err_text = None
            try:
                err_text = resp.json()
            except Exception:
                err_text = resp.text
            return False, f"HTTP {resp.status_code}: {err_text}"

# -------- Async token fetch --------
async def fetch_one(client: httpx.AsyncClient, uid: str, password: str, sem: asyncio.Semaphore):
    attempt = 0
    while attempt <= RETRIES:
        try:
            async with sem:
                url = API_URL.format(uid=uid, password=password)
                resp = await client.get(url, timeout=REQUEST_TIMEOUT)
                if resp.status_code == 200:
                    # try parse json
                    try:
                        data = resp.json()
                    except Exception:
                        data = None
                    if isinstance(data, dict) and "token" in data:
                        return {"uid": uid, "token": data["token"]}
                # else continue to retry
        except (httpx.RequestError, httpx.TimeoutException):
            pass
        attempt += 1
        await asyncio.sleep(0.1 * attempt)
    return None

# -------- Main async processing --------
async def process_json_async(data_list, chat_id):
    total = len(data_list)
    start_ts = time.time()

    # send a single progress message (we will edit)
    try:
        sent = bot.send_message(chat_id, f"🚀 Starting: 0/{total} processed...")
        progress_msg = sent
    except Exception:
        progress_msg = None

    results = []
    sem = asyncio.Semaphore(MAX_CONCURRENCY)

    limits = httpx.Limits(max_keepalive_connections=MAX_CONCURRENCY, max_connections=MAX_CONCURRENCY)
    async with httpx.AsyncClient(limits=limits) as client:
        tasks = []
        for d in data_list:
            uid = str(d.get("uid", "")).strip()
            pwd = str(d.get("password", "")).strip()
            if not uid or not pwd:
                continue
            tasks.append(fetch_one(client, uid, pwd, sem))

        completed = 0
        # iterate over tasks as they finish
        for coro in asyncio.as_completed(tasks):
            res = await coro
            completed += 1
            if res:
                results.append(res)

            # batched progress edits
            if completed % PROGRESS_BATCH == 0 or completed == total:
                try:
                    if progress_msg:
                        bot.edit_message_text(
                            chat_id=chat_id,
                            message_id=progress_msg.message_id,
                            text=f"⏳ Progress: {completed}/{total} — tokens: {len(results)}"
                        )
                except Exception:
                    pass

            # optional batch upload to GitHub every N tokens generated
            if GITHUB_BATCH_UPLOAD_EVERY and len(results) and len(results) % GITHUB_BATCH_UPLOAD_EVERY == 0:
                # push this batch (fire-and-forget)
                asyncio.create_task(_push_partial_and_notify(chat_id, results.copy()))

    elapsed = round(time.time() - start_ts, 2)
    try:
        if progress_msg:
            bot.edit_message_text(chat_id=chat_id,
                                  message_id=progress_msg.message_id,
                                  text=f"✅ Done: {completed}/{total} processed in {elapsed}s — tokens: {len(results)}")
    except Exception:
        pass

    # prepare in-memory file and send
    file_bytes = io.BytesIO()
    file_bytes.write(json.dumps(results, indent=4).encode("utf-8"))
    file_bytes.seek(0)
    try:
        bot.send_document(chat_id, file_bytes, caption=f"Tokens ({len(results)}) generated — {datetime.utcnow().isoformat()}Z")
    except Exception:
        # fallback: send as message if document fails
        bot.send_message(chat_id, f"Tokens ({len(results)}): {json.dumps(results)[:4000]}")

    # final auto GitHub upload
    bot.send_message(chat_id, "📤 Uploading results to GitHub...")
    ok, info = await push_to_github_async(results)
    if ok:
        bot.send_message(chat_id, "✅ Successfully uploaded to GitHub.")
    else:
        bot.send_message(chat_id, f"⚠️ GitHub upload failed: {info}")

async def _push_partial_and_notify(chat_id, partial_results):
    # helper to upload partial batch and send short notification
    try:
        ok, info = await push_to_github_async(partial_results)
        if ok:
            bot.send_message(chat_id, f"📤 Partial upload success ({len(partial_results)} tokens).")
        else:
            bot.send_message(chat_id, f"⚠️ Partial upload failed: {info}")
    except Exception as e:
        bot.send_message(chat_id, f"⚠️ Partial upload error: {e}")

# -------- Run asyncio from sync handlers --------
_loop = None
_executor = ThreadPoolExecutor(max_workers=1)

def ensure_loop():
    global _loop
    if _loop is None:
        _loop = asyncio.new_event_loop()
        def _start(loop):
            asyncio.set_event_loop(loop)
            loop.run_forever()
        _executor.submit(_start, _loop)
    return _loop

def run_coroutine_threadsafe(coro):
    loop = ensure_loop()
    return asyncio.run_coroutine_threadsafe(coro, loop)

# -------- Telegram Handlers --------
@bot.message_handler(commands=["start"])
def start_cmd(message):
    user_id = message.chat.id
    if not is_owner(user_id):
        if not is_subscribed(user_id):
            bot.send_message(user_id, "❌ Join our channel to use this bot: @SAM_GMR_OFFICIAL")
            return
        bot.send_message(user_id, "🚫 Access Denied — only owner can use this bot.")
        return
    bot.send_message(user_id, "👑 Welcome Owner! Send a .json file (list of {uid,password}) to start.\nUse /setgithub to configure GitHub.")

@bot.message_handler(commands=["setgithub"])
def setgithub_handler(message):
    """
    Usage:
    /setgithub <GITHUB_TOKEN> <owner/repo> <branch> <path>
    Example:
    /setgithub ghp_xxx khatoonnaima175-ui/DPX_X_SAM main token_ind.json
    """
    user_id = message.chat.id
    if not is_owner(user_id):
        bot.send_message(user_id, "🚫 Only owner can run this command.")
        return

    args = message.text.split()
    if len(args) < 3:
        bot.send_message(user_id, "Usage:\n/setgithub <GITHUB_TOKEN> <owner/repo> <branch> <path>\nExample:\n/setgithub ghp_xxx sam15-ui/like_SAM main token_ind.json")
        return

    token = args[1].strip()
    repo = args[2].strip()
    branch = args[3].strip() if len(args) >= 4 else "main"
    path = args[4].strip() if len(args) >= 5 else "token_ind.json"

    try:
        save_github_config(token, repo, branch, path)
        bot.send_message(user_id, f"✅ GitHub config saved. Repo: {repo}, branch: {branch}, path: {path}")
    except Exception as e:
        bot.send_message(user_id, f"⚠️ Failed to save config: {e}")

@bot.message_handler(commands=["showgithub"])
def show_github_config(message):
    user_id = message.chat.id
    if not is_owner(user_id):
        bot.send_message(user_id, "🚫 Only owner can run this command.")
        return
    cfg = load_github_config()
    masked = cfg.copy()
    if masked.get("token"):
        masked["token"] = "[SET]"  # don't reveal token
    bot.send_message(user_id, "GitHub config:\n" + json.dumps(masked, indent=2))

@bot.message_handler(content_types=["document"])
def handle_docs(message):
    user_id = message.chat.id
    if not is_owner(user_id):
        bot.send_message(user_id, "🚫 Only owner can upload files.")
        return

    # Download file synchronously (pyTelegramBotAPI)
    try:
        file_info = bot.get_file(message.document.file_id)
        file_data = bot.download_file(file_info.file_path)
        text = file_data.decode("utf-8", errors="ignore")
        data_list = json.loads(text)
        if not isinstance(data_list, list):
            bot.send_message(user_id, "⚠️ JSON must be a list of objects like {\"uid\":\"...\",\"password\":\"...\"}")
            return
    except Exception as e:
        bot.send_message(user_id, f"⚠️ File read/parse error: {e}")
        return

    bot.send_message(user_id, f"✅ File received ({len(data_list)} entries). Starting ultra-fast processing with concurrency={MAX_CONCURRENCY} ...")
    run_coroutine_threadsafe(process_json_async(data_list, user_id))

@bot.message_handler(commands=["setparams"])
def set_params(message):
    """
    Owner-only helper to set runtime tunables via command line:
    /setparams MAX_CONCURRENCY PROGRESS_BATCH REQUEST_TIMEOUT RETRY_LIMIT
    Example:
    /setparams 650 200 3 2
    """
    user_id = message.chat.id
    if not is_owner(user_id):
        bot.send_message(user_id, "🚫 Only owner can use this.")
        return
    parts = message.text.split()
    if len(parts) < 5:
        bot.send_message(user_id, "Usage: /setparams MAX_CONCURRENCY PROGRESS_BATCH REQUEST_TIMEOUT RETRY_LIMIT")
        return
    try:
        global MAX_CONCURRENCY, PROGRESS_BATCH, REQUEST_TIMEOUT, RETRIES
        MAX_CONCURRENCY = int(parts[1])
        PROGRESS_BATCH = int(parts[2])
        REQUEST_TIMEOUT = float(parts[3])
        RETRIES = int(parts[4])
        bot.send_message(user_id, f"✅ Params updated: MAX_CONCURRENCY={MAX_CONCURRENCY}, PROGRESS_BATCH={PROGRESS_BATCH}, REQUEST_TIMEOUT={REQUEST_TIMEOUT}, RETRIES={RETRIES}")
    except Exception as e:
        bot.send_message(user_id, f"⚠️ Error setting params: {e}")

# -------- Start background loop and polling --------
if __name__ == "__main__":
    ensure_loop()
    print("Bot started. Polling...")
    bot.polling(none_stop=True)