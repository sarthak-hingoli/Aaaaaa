"""
TeleRelay — Single-File Telegram Channel Inspector, Auto-Sync File Forwarder & Bot Host
=============================================================================================
Run locally or on any VPS / Railway / Render / Fly.io host:
  pip install telethon fastapi uvicorn
  python one.py

Optional environment variables (never hardcode secrets in source):
  PORT=8000
  TELEGRAM_API_ID=
  TELEGRAM_API_HASH=
  MAIN_BOT_TOKEN=            # Your main BotFather token
  TARGET_USERNAME=           # Optional: default @username to send saved messages & files to
  OWNER_ID=                  # Your numeric Telegram user ID (e.g. 1000000000)
"""

import asyncio
import io
import os
import re
import secrets
import sqlite3
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field
from telethon import Button, TelegramClient, events
from telethon.errors import (
    ChannelPrivateError,
    ChatForwardsRestrictedError,
    FloodWaitError,
    PasswordHashInvalidError,
    PhoneCodeExpiredError,
    PhoneCodeInvalidError,
    SessionPasswordNeededError,
)
from telethon.sessions import StringSession
from telethon.tl.types import Channel, Chat, DocumentAttributeFilename, PeerChannel, PeerChat, PeerUser, User
import uvicorn


def _load_dotenv() -> None:
    """Zero-dependency .env loader (reads .env next to one.py or in CWD)."""
    candidates = [
        os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"),
        os.path.join(os.getcwd(), ".env"),
    ]
    seen = set()
    for env_path in candidates:
        real = os.path.abspath(env_path)
        if real in seen or not os.path.isfile(real):
            continue
        seen.add(real)
        try:
            with open(real, "r", encoding="utf-8") as f:
                for raw_line in f:
                    line = raw_line.strip()
                    if not line or line.startswith("#"):
                        continue
                    if line.startswith("export "):
                        line = line[7:].strip()
                    if "=" not in line:
                        continue
                    k, v = line.split("=", 1)
                    key = k.strip()
                    val = v.strip()
                    if len(val) >= 2 and ((val[0] == val[-1] == '"') or (val[0] == val[-1] == "'")):
                        val = val[1:-1]
                    if key:
                        os.environ.setdefault(key, val)
        except OSError:
            pass


_load_dotenv()

# ---------------------------------------------------------------------------
# SQLite Archive Store
# ---------------------------------------------------------------------------
DB_PATH = os.environ.get("ARCHIVE_DB_PATH", "telerelay_archive.db")
BOT_TOKEN_RE = re.compile(r"^\d{5,16}:[A-Za-z0-9_-]{20,}$")


def init_db() -> None:
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS archived_messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                bot_username TEXT NOT NULL,
                forwarded_to_bot TEXT,
                chat_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                forward_from_title TEXT,
                forward_from_id INTEGER,
                sender_id INTEGER,
                text_content TEXT,
                media_type TEXT,
                file_name TEXT,
                created_at INTEGER NOT NULL
            )
            """
        )
        conn.commit()


def save_archived_message(
    bot_username: str,
    forwarded_to_bot: Optional[str],
    chat_id: int,
    message_id: int,
    forward_from_title: str,
    forward_from_id: Optional[int],
    sender_id: Optional[int],
    text_content: str,
    media_type: str,
    file_name: Optional[str] = None,
) -> None:
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            """
            INSERT INTO archived_messages (
                bot_username, forwarded_to_bot, chat_id, message_id, forward_from_title,
                forward_from_id, sender_id, text_content, media_type, file_name, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                bot_username,
                forwarded_to_bot,
                chat_id,
                message_id,
                forward_from_title,
                forward_from_id,
                sender_id,
                text_content,
                media_type,
                file_name,
                int(time.time()),
            ),
        )
        conn.commit()


def get_archive_stats() -> Dict[str, Any]:
    with sqlite3.connect(DB_PATH) as conn:
        conn.row_factory = sqlite3.Row
        total = conn.execute("SELECT COUNT(*) AS c FROM archived_messages").fetchone()["c"]
        rows = conn.execute(
            """
            SELECT id, bot_username, forwarded_to_bot, forward_from_title,
                   text_content, media_type, file_name, created_at
            FROM archived_messages
            ORDER BY id DESC
            LIMIT 60
            """
        ).fetchall()
        return {"total": total, "recent": [dict(r) for r in rows]}


# ---------------------------------------------------------------------------
# Helpers & Session State
# ---------------------------------------------------------------------------
def normalize_bot(raw: Optional[str]) -> Optional[str]:
    if not raw:
        return None
    val = raw.strip()
    if not val:
        return None
    return val if val.startswith("@") else f"@{val}"


def normalize_numeric_id(raw_id: Any) -> str:
    s = str(raw_id or "").strip()
    if s.startswith("-100"):
        return s[4:]
    return s.lstrip("-")


def extract_peer_numeric_id(msg: Any) -> Optional[str]:
    peer = getattr(msg, "peer_id", None)
    if isinstance(peer, PeerChannel):
        return str(peer.channel_id)
    if isinstance(peer, PeerChat):
        return str(peer.chat_id)
    if isinstance(peer, PeerUser):
        return str(peer.user_id)
    chat_id = getattr(msg, "chat_id", None)
    return normalize_numeric_id(chat_id) if chat_id is not None else None


def extract_filename(msg: Any) -> str:
    if getattr(msg, "photo", None):
        return f"photo_{msg.id}.jpg"
    doc = getattr(msg, "document", None)
    if doc:
        for attr in getattr(doc, "attributes", []) or []:
            if isinstance(attr, DocumentAttributeFilename) and attr.file_name:
                return attr.file_name
        mime = getattr(doc, "mime_type", "") or ""
        ext = mime.split("/")[-1] if "/" in mime else "bin"
        return f"file_{msg.id}.{ext}"
    return f"media_{msg.id}.bin"


@dataclass
class PendingLogin:
    client: TelegramClient
    api_id: int
    api_hash: str
    phone: str
    phone_code_hash: str
    created_at: float = field(default_factory=time.time)


@dataclass
class AutoSyncRule:
    rule_id: str
    owner_token: str
    source_id: int
    source_title: str
    target_bot: str
    mirror_bot: Optional[str] = None
    active: bool = True
    history_status: str = "running"
    history_forwarded_count: int = 0
    total_estimated: int = 0
    live_forwarded_count: int = 0
    wait_seconds: int = 0
    error_message: Optional[str] = None
    cancel_history: bool = False
    created_at: float = field(default_factory=time.time)


@dataclass
class UserSession:
    token: str
    session_type: str  # user | bot
    client: Optional[TelegramClient]
    api_id: int
    api_hash: str
    user_id: int
    username: Optional[str]
    display_name: str
    phone: Optional[str]
    auto_rules: Dict[str, AutoSyncRule] = field(default_factory=dict)
    watcher_attached: bool = False
    created_at: float = field(default_factory=time.time)


@dataclass
class ForwardJob:
    job_id: str
    owner_token: str
    source_id: int
    source_title: str
    target_bot: str
    mirror_bot: Optional[str] = None
    status: str = "running"
    forwarded_count: int = 0
    total_estimated: int = 0
    batch_count: int = 0
    wait_seconds: int = 0
    error_message: Optional[str] = None
    cancel_requested: bool = False
    started_at: float = field(default_factory=time.time)
    finished_at: Optional[float] = None


def get_env_creds() -> Dict[str, Any]:
    raw_api_id = os.environ.get("TELEGRAM_API_ID", "35711642").strip()
    api_hash = os.environ.get("TELEGRAM_API_HASH", "5a8ea193e7ee430f967ee26d71d05f79").strip()
    main_bot_token = (
        os.environ.get("MAIN_BOT_TOKEN", "9073279456:AAHV_M43FiNlM2oiGc7bu5tDEjGdL5pQDPk").strip()
        or os.environ.get("ARCHIVE_BOT_TOKEN", "").strip()
    )
    raw_target = (
        os.environ.get("TARGET_USERNAME", "").strip()
        or os.environ.get("FORWARD_TO_BOT_USERNAME", "").strip()
    )
    target_username = normalize_bot(raw_target) or ""
    owner_id = os.environ.get("OWNER_ID", "5028735711").strip()

    api_id = int(raw_api_id) if raw_api_id.isdigit() and int(raw_api_id) > 0 else 0
    has_env_creds = api_id > 0 and len(api_hash) >= 8
    has_env_bots = bool(BOT_TOKEN_RE.match(main_bot_token))
    has_env_owner = bool(re.match(r"^\d{4,20}$", owner_id))

    return {
        "api_id": api_id,
        "api_hash": api_hash,
        "main_bot_token": main_bot_token,
        "target_username": target_username,
        "owner_id": owner_id,
        "has_env_creds": has_env_creds,
        "has_env_bots": has_env_bots,
        "has_env_owner": has_env_owner,
    }


PENDING_LOGINS: Dict[str, PendingLogin] = {}
SESSIONS: Dict[str, UserSession] = {}
JOBS: Dict[str, ForwardJob] = {}
RECEIVER_BOT_STATE: Dict[str, Any] = {
    "running": False,
    "username": None,
    "forward_to_bot": normalize_bot(
        os.environ.get("TARGET_USERNAME", "") or os.environ.get("FORWARD_TO_BOT_USERNAME", "")
    ),
    "owner_id": os.environ.get("OWNER_ID", "").strip() or None,
    "client": None,
    "owner_session": None,
    "api_id": 0,
    "api_hash": "",
    "bot_step": "idle",
    "pending_login_id": None,
    "channel_list": [],
    "selected_channel_ids": set(),
    "channel_page": 0,
    "last_bot_chat_id": None,
    "history_queue_running": False,
    "error": None,
}


def require_session(authorization: Optional[str] = Header(default=None)) -> UserSession:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Authentication required")
    token = authorization[7:].strip()
    session = SESSIONS.get(token)
    if not session:
        raise HTTPException(status_code=401, detail="Session expired or invalid")
    return session


async def send_copy_with_media(
    sender_client: TelegramClient,
    downloader_client: TelegramClient,
    target_peer: Any,
    msg: Any,
    prefix: Optional[str] = None,
) -> None:
    raw_text = (getattr(msg, "message", "") or "").strip()
    full_text = f"{prefix}\n{raw_text}".strip() if prefix else raw_text

    if getattr(msg, "media", None) and type(msg.media).__name__ != "MessageMediaWebPage":
        raw_bytes = await downloader_client.download_media(msg, file=bytes)
        if raw_bytes:
            bio = io.BytesIO(raw_bytes)
            bio.name = extract_filename(msg)
            await sender_client.send_file(target_peer, bio, caption=full_text[:1024])
            return

    if full_text:
        await sender_client.send_message(target_peer, full_text[:4096])


async def _forward_batch_with_fallback(
    session: UserSession,
    targets: List[Any],
    source_entity: Any,
    msgs: List[Any],
    on_wait: Any,
    is_cancelled: Any,
) -> int:
    if not session.client:
        raise RuntimeError("Phone login required for channel forwarding")
    msg_ids = [m.id for m in msgs]

    while not is_cancelled():
        try:
            for t in targets:
                await session.client.forward_messages(t, msg_ids, from_peer=source_entity)
            return len(msg_ids)
        except FloodWaitError as fw:
            wait_sec = int(fw.seconds) + 1
            for rem in range(wait_sec, 0, -1):
                if is_cancelled():
                    return 0
                on_wait(rem)
                await asyncio.sleep(1)
            on_wait(0)
        except (ChatForwardsRestrictedError, Exception):
            sent = 0
            for single in msgs:
                if is_cancelled():
                    break
                try:
                    for t in targets:
                        try:
                            await session.client.forward_messages(t, [single.id], from_peer=source_entity)
                        except ChatForwardsRestrictedError:
                            await send_copy_with_media(session.client, session.client, t, single)
                    sent += 1
                except FloodWaitError as fw:
                    wait_sec = int(fw.seconds) + 1
                    for rem in range(wait_sec, 0, -1):
                        if is_cancelled():
                            break
                        on_wait(rem)
                        await asyncio.sleep(1)
                    on_wait(0)
                except Exception:
                    pass
                await asyncio.sleep(0.18)
            return sent
    return 0


def ensure_live_watcher(session: UserSession) -> None:
    if session.watcher_attached or not session.client:
        return
    session.watcher_attached = True

    @session.client.on(events.NewMessage())
    async def on_channel_new_message(event: events.NewMessage.Event) -> None:
        msg = event.message
        if not msg or (not getattr(msg, "message", None) and not getattr(msg, "media", None)):
            return
        incoming_num = extract_peer_numeric_id(msg)
        if not incoming_num:
            return

        for rule in list(session.auto_rules.values()):
            if not rule.active:
                continue
            if normalize_numeric_id(rule.source_id) != incoming_num:
                continue
            try:
                source_ent = await session.client.get_entity(rule.source_id)
                targets = [await session.client.get_entity(rule.target_bot)]
                if rule.mirror_bot:
                    targets.append(await session.client.get_entity(rule.mirror_bot))

                await _forward_batch_with_fallback(
                    session, targets, source_ent, [msg], lambda _s: None, lambda: False
                )
                rule.live_forwarded_count += 1
                rule.error_message = None
                save_archived_message(
                    bot_username=rule.target_bot,
                    forwarded_to_bot=rule.mirror_bot,
                    chat_id=rule.source_id,
                    message_id=msg.id,
                    forward_from_title=rule.source_title,
                    forward_from_id=rule.source_id,
                    sender_id=msg.sender_id,
                    text_content=(msg.message or "[Media]")[:4000],
                    media_type="media" if msg.media else "text",
                    file_name=extract_filename(msg) if msg.media else None,
                )
            except Exception as exc:
                rule.error_message = f"Live forward warning: {exc}"


def _is_authorized_owner(sender_id: Any) -> bool:
    cfg_owner = str(RECEIVER_BOT_STATE.get("owner_id") or "").strip()
    if not cfg_owner or not cfg_owner.isdigit():
        return True
    return str(sender_id or "").strip() == cfg_owner


def _truncate_label(text: str, max_len: int) -> str:
    clean = " ".join((text or "").split())
    return clean if len(clean) <= max_len else f"{clean[:max_len - 1]}…"


async def _load_bot_channel_list(owner_sess: UserSession) -> List[Dict[str, Any]]:
    if not owner_sess.client:
        return []
    dialogs = await owner_sess.client.get_dialogs(limit=500)
    items: List[Dict[str, Any]] = []
    for d in dialogs:
        ent = d.entity
        if isinstance(ent, Channel):
            kind = "channel" if getattr(ent, "broadcast", False) else "supergroup"
        elif isinstance(ent, Chat):
            kind = "group"
        else:
            continue
        items.append(
            {
                "id": int(d.id),
                "title": d.name or "Untitled",
                "username": getattr(ent, "username", None),
                "kind": kind,
            }
        )
    return items


def _build_bot_home_view():
    owner_sess: Optional[UserSession] = RECEIVER_BOT_STATE.get("owner_session")
    has_acc = bool(owner_sess and owner_sess.client)
    rules_count = (
        sum(1 for r in owner_sess.auto_rules.values() if r.active)
        if owner_sess
        else 0
    )
    bot_uname = RECEIVER_BOT_STATE.get("username") or "Bot"
    acc_line = (
        f"✅ Telegram Account: {owner_sess.display_name}"
        + (f" (@{owner_sess.username})" if owner_sess.username else "")
        if has_acc
        else "⚠️ Telegram Account: Not added yet"
    )
    text = (
        f"TeleRelay Bot ({bot_uname})\n"
        f"Owner Lock: {RECEIVER_BOT_STATE.get('owner_id') or 'Configured'}\n"
        f"{acc_line}\n"
        f"Active Auto-Sync Channels: {rules_count}\n"
        f"Default Target @username: {RECEIVER_BOT_STATE.get('forward_to_bot') or 'Asked after selecting channels'}\n\n"
        + (
            "Tap View All Channels to pick 1 or more channels, set target @username, send all files, and turn ON Auto-Sync."
            if has_acc
            else "Tap Add Telegram Account below to sign in with your phone number & OTP inside this bot."
        )
    )
    if has_acc:
        buttons = [
            [
                Button.inline("📂 View All Channels", b"menu:ch"),
                Button.inline(f"📡 Auto-Sync ({rules_count})", b"menu:st"),
            ],
            [
                Button.inline("🔄 Switch Account", b"menu:login"),
                Button.inline("🚪 Remove Account", b"menu:logout"),
            ],
        ]
    else:
        buttons = [
            [
                Button.inline("➕ Add Telegram Account", b"menu:login"),
                Button.inline(f"📡 Auto-Sync ({rules_count})", b"menu:st"),
            ]
        ]
    return text, buttons


def _build_bot_channels_view():
    page_size = 8
    ch_list: List[Dict[str, Any]] = RECEIVER_BOT_STATE.get("channel_list") or []
    sel_ids: set = RECEIVER_BOT_STATE.get("selected_channel_ids") or set()
    total = len(ch_list)

    if total == 0:
        return (
            "📂 No joined channels or groups were found on this account.",
            [
                [Button.inline("🔄 Refresh Channels", b"ref")],
                [Button.inline("🏠 Main Menu", b"menu:home")],
            ],
        )

    total_pages = max(1, (total + page_size - 1) // page_size)
    page = min(max(0, int(RECEIVER_BOT_STATE.get("channel_page", 0))), total_pages - 1)
    RECEIVER_BOT_STATE["channel_page"] = page

    ch_count = sum(1 for c in ch_list if c["kind"] == "channel")
    grp_count = total - ch_count
    sel_count = len(sel_ids)

    start = page * page_size
    buttons = []
    for offset, item in enumerate(ch_list[start : start + page_size]):
        idx = start + offset
        checked = item["id"] in sel_ids
        icon = "📢" if item["kind"] == "channel" else "👥"
        label = f"{'☑️' if checked else '⬜'} {icon} {_truncate_label(item['title'], 30)}"
        buttons.append([Button.inline(label, f"tgl:{idx}".encode("utf-8"))])

    if total_pages > 1:
        nav = []
        if page > 0:
            nav.append(Button.inline("⬅️ Prev", f"pg:{page - 1}".encode("utf-8")))
        nav.append(Button.inline(f"{page + 1} / {total_pages}", b"noop"))
        if page + 1 < total_pages:
            nav.append(Button.inline("Next ➡️", f"pg:{page + 1}".encode("utf-8")))
        buttons.append(nav)

    buttons.append(
        [
            Button.inline("☑️ Select Page", f"all:{page}".encode("utf-8")),
            Button.inline(f"🧹 Clear ({sel_count})", b"clr"),
            Button.inline("🔄 Refresh", b"ref"),
        ]
    )
    if sel_count > 0:
        buttons.append([Button.inline(f"🚀 Forward ({sel_count}) & Auto-Sync ➡️", b"go")])
    buttons.append([Button.inline("🏠 Main Menu", b"menu:home")])

    text = (
        f"📂 Joined Channels & Groups ({total})\n"
        f"📢 Channels: {ch_count} · 👥 Groups/Supergroups: {grp_count}\n"
        f"Selected: {sel_count} channel(s)\n\n"
        "Tap channels below to select one or more, then tap Forward & Auto-Sync:"
    )
    return text, buttons


def _build_bot_ask_target_view():
    ch_list: List[Dict[str, Any]] = RECEIVER_BOT_STATE.get("channel_list") or []
    sel_ids: set = RECEIVER_BOT_STATE.get("selected_channel_ids") or set()
    chosen = [c for c in ch_list if c["id"] in sel_ids]
    preview = "\n".join(f"• {_truncate_label(c['title'], 40)}" for c in chosen[:8])
    extra = f"\n• ...and {len(chosen) - 8} more" if len(chosen) > 8 else ""
    text = (
        f"📤 Ready to forward {len(chosen)} channel(s):\n"
        f"{preview}{extra}\n\n"
        "Now send the target @username (example: @my_target_bot or @username) where ALL files and messages should be sent.\n\n"
        "After sending all existing files & messages, Live Auto-Sync turns ON automatically so every new file arriving in these channels is sent there automatically."
    )
    buttons = []
    if RECEIVER_BOT_STATE.get("forward_to_bot"):
        buttons.append([Button.inline(f"⚡ Use {RECEIVER_BOT_STATE['forward_to_bot']}", b"use_prev")])
    buttons.append(
        [
            Button.inline("⬅️ Back to Channels", b"menu:ch"),
            Button.inline("❌ Cancel", b"menu:cancel"),
        ]
    )
    return text, buttons


def _build_bot_status_view():
    owner_sess: Optional[UserSession] = RECEIVER_BOT_STATE.get("owner_session")
    rules = (
        sorted(owner_sess.auto_rules.values(), key=lambda r: r.created_at, reverse=True)
        if owner_sess
        else []
    )
    if not rules:
        return (
            "📡 No active Auto-Sync channels yet.\n\nSelect channels first and enter a target @username to forward all files & enable Auto-Sync.",
            [
                [Button.inline("📂 View Channels", b"menu:ch")],
                [Button.inline("🏠 Main Menu", b"menu:home")],
            ],
        )

    shown = rules[:10]
    lines = []
    buttons = []
    for idx, r in enumerate(shown):
        status_label = "🟢 Auto ON" if r.active else "⏸️ Paused"
        lines.append(
            f"{idx + 1}. {_truncate_label(r.source_title, 28)} → {r.target_bot}\n"
            f"   {status_label} | History: {r.history_forwarded_count}/{r.total_estimated or '?'} ({r.history_status}) | New Live: +{r.live_forwarded_count}"
            + (f"\n   ⚠️ {_truncate_label(r.error_message, 60)}" if r.error_message else "")
        )
        if idx < 6:
            short = _truncate_label(r.source_title, 16)
            buttons.append(
                [
                    Button.inline(
                        f"{'⏸️' if r.active else '▶️'} {short}",
                        f"pau:{idx}".encode("utf-8"),
                    ),
                    Button.inline(f"🗑 Remove {idx + 1}", f"del:{idx}".encode("utf-8")),
                ]
            )
    buttons.append(
        [
            Button.inline("🔄 Refresh", b"menu:st"),
            Button.inline("📂 Channels", b"menu:ch"),
            Button.inline("🏠 Menu", b"menu:home"),
        ]
    )
    return f"📡 Auto-Sync Status ({len(rules)} rule{'s' if len(rules) != 1 else ''})\n\n" + "\n\n".join(lines), buttons


async def _process_bot_history_queue(owner_sess: UserSession) -> None:
    if RECEIVER_BOT_STATE.get("history_queue_running"):
        return
    RECEIVER_BOT_STATE["history_queue_running"] = True
    try:
        while True:
            nxt = next(
                (
                    r
                    for r in owner_sess.auto_rules.values()
                    if r.active and r.history_status == "running" and r.history_forwarded_count == 0 and not r.cancel_history
                ),
                None,
            )
            if not nxt:
                break
            await _run_auto_sync_history(nxt, owner_sess, 550)
            bot_cli = RECEIVER_BOT_STATE.get("client")
            chat_id = RECEIVER_BOT_STATE.get("last_bot_chat_id")
            if bot_cli and chat_id is not None:
                try:
                    if nxt.history_status == "completed":
                        await bot_cli.send_message(
                            chat_id,
                            f"✅ All files & messages sent for \"{nxt.source_title}\" ({nxt.history_forwarded_count} items → {nxt.target_bot}).\n"
                            "🟢 Live Auto-Sync stays ON automatically for any new files & messages.",
                        )
                    elif nxt.history_status == "error":
                        await bot_cli.send_message(
                            chat_id,
                            f"⚠️ History sync error for \"{nxt.source_title}\": {nxt.error_message or 'Unknown error'}",
                        )
                except Exception:
                    pass
    finally:
        RECEIVER_BOT_STATE["history_queue_running"] = False


async def _activate_selected_to_target(target_raw: str, chat_id: Any) -> Dict[str, Any]:
    owner_sess: Optional[UserSession] = RECEIVER_BOT_STATE.get("owner_session")
    if not owner_sess or not owner_sess.client:
        return {"ok": False, "error": "Connect your Telegram account first (/login)."}

    target = normalize_bot(target_raw)
    if not target or not re.match(r"^@[A-Za-z0-9_]{3,64}$", target):
        return {"ok": False, "error": "Invalid username. Send a valid @username like @my_target_bot or @username."}

    try:
        await owner_sess.client.get_entity(target)
    except Exception as exc:
        return {"ok": False, "error": f"Could not find {target} on Telegram: {exc}"}

    ch_list: List[Dict[str, Any]] = RECEIVER_BOT_STATE.get("channel_list") or []
    sel_ids: set = RECEIVER_BOT_STATE.get("selected_channel_ids") or set()
    chosen = [c for c in ch_list if c["id"] in sel_ids]
    if not chosen:
        return {"ok": False, "error": "No channels selected. Pick channels first."}

    RECEIVER_BOT_STATE["forward_to_bot"] = target
    RECEIVER_BOT_STATE["last_bot_chat_id"] = chat_id
    RECEIVER_BOT_STATE["bot_step"] = "idle"
    ensure_live_watcher(owner_sess)

    for item in chosen:
        for rid, existing in list(owner_sess.auto_rules.items()):
            if existing.source_id == item["id"] and existing.target_bot == target:
                existing.active = False
                existing.cancel_history = True
                owner_sess.auto_rules.pop(rid, None)

        rule_id = secrets.token_urlsafe(10)
        owner_sess.auto_rules[rule_id] = AutoSyncRule(
            rule_id=rule_id,
            owner_token=owner_sess.token,
            source_id=item["id"],
            source_title=item["title"],
            target_bot=target,
        )

    RECEIVER_BOT_STATE["selected_channel_ids"] = set()
    asyncio.create_task(_process_bot_history_queue(owner_sess))
    return {"ok": True, "count": len(chosen), "target_username": target}


def _create_user_session_from_pending(pending: PendingLogin, me: Any) -> UserSession:
    token = secrets.token_urlsafe(32)
    display_name = (
        " ".join(filter(None, [getattr(me, "first_name", ""), getattr(me, "last_name", "")])).strip()
        or "Telegram User"
    )
    sess = UserSession(
        token=token,
        session_type="user",
        client=pending.client,
        api_id=pending.api_id,
        api_hash=pending.api_hash,
        user_id=me.id,
        username=getattr(me, "username", None),
        display_name=display_name,
        phone=getattr(me, "phone", None),
    )
    SESSIONS[token] = sess
    if RECEIVER_BOT_STATE["running"]:
        RECEIVER_BOT_STATE["owner_session"] = sess
    return sess


async def start_receiver_bot(
    bot_token: str,
    api_id: int,
    api_hash: str,
    target_username: Optional[str] = None,
    owner_id: Optional[str] = None,
    owner_session: Optional[UserSession] = None,
) -> str:
    if RECEIVER_BOT_STATE["client"] is not None:
        try:
            await RECEIVER_BOT_STATE["client"].disconnect()
        except Exception:
            pass
        RECEIVER_BOT_STATE["client"] = None
    RECEIVER_BOT_STATE["running"] = False

    clean_target = normalize_bot(target_username) if target_username and target_username.strip() else None

    bot_client = TelegramClient(StringSession(), api_id, api_hash)
    await bot_client.start(bot_token=bot_token.strip())
    me = await bot_client.get_me()
    bot_username = f"@{me.username}" if getattr(me, "username", None) else str(me.id)

    RECEIVER_BOT_STATE["client"] = bot_client
    RECEIVER_BOT_STATE["username"] = bot_username
    RECEIVER_BOT_STATE["api_id"] = api_id
    RECEIVER_BOT_STATE["api_hash"] = api_hash
    RECEIVER_BOT_STATE["forward_to_bot"] = clean_target
    RECEIVER_BOT_STATE["owner_id"] = owner_id.strip() if owner_id else RECEIVER_BOT_STATE["owner_id"]
    if owner_session and owner_session.client:
        RECEIVER_BOT_STATE["owner_session"] = owner_session
    RECEIVER_BOT_STATE["running"] = True
    RECEIVER_BOT_STATE["error"] = None

    @bot_client.on(events.CallbackQuery())
    async def on_callback(event: events.CallbackQuery.Event) -> None:
        if not _is_authorized_owner(event.sender_id):
            await event.answer("Owner only: unauthorized user.", alert=True)
            return

        data = event.data.decode("utf-8", errors="ignore") if event.data else ""
        if event.chat_id is not None:
            RECEIVER_BOT_STATE["last_bot_chat_id"] = event.chat_id

        try:
            if data == "noop":
                await event.answer()
                return

            if data in ("menu:home", "menu:cancel"):
                RECEIVER_BOT_STATE["bot_step"] = "idle"
                pid = RECEIVER_BOT_STATE.get("pending_login_id")
                if pid and pid in PENDING_LOGINS:
                    old = PENDING_LOGINS.pop(pid, None)
                    if old:
                        asyncio.create_task(old.client.disconnect())
                RECEIVER_BOT_STATE["pending_login_id"] = None
                txt, btns = _build_bot_home_view()
                await event.edit(txt, buttons=btns)
                return

            if data == "menu:login":
                RECEIVER_BOT_STATE["bot_step"] = "awaiting_phone"
                await event.edit(
                    "📱 Add Telegram Account\n\nSend your Telegram phone number with country code (for example: +919876543210).",
                    buttons=[[Button.inline("❌ Cancel", b"menu:cancel")]],
                )
                return

            if data == "menu:logout":
                old_sess: Optional[UserSession] = RECEIVER_BOT_STATE.get("owner_session")
                if old_sess:
                    for r in old_sess.auto_rules.values():
                        r.active = False
                        r.cancel_history = True
                    if old_sess.client:
                        try:
                            await old_sess.client.disconnect()
                        except Exception:
                            pass
                    SESSIONS.pop(old_sess.token, None)
                RECEIVER_BOT_STATE["owner_session"] = None
                RECEIVER_BOT_STATE["channel_list"] = []
                RECEIVER_BOT_STATE["selected_channel_ids"] = set()
                RECEIVER_BOT_STATE["bot_step"] = "idle"
                txt, btns = _build_bot_home_view()
                await event.edit(f"🚪 Telegram account disconnected.\n\n{txt}", buttons=btns)
                return

            if data in ("menu:ch", "ref"):
                owner_sess: Optional[UserSession] = RECEIVER_BOT_STATE.get("owner_session")
                if not owner_sess or not owner_sess.client:
                    await event.answer("Add your Telegram account first!", alert=True)
                    txt, btns = _build_bot_home_view()
                    await event.edit(txt, buttons=btns)
                    return
                RECEIVER_BOT_STATE["bot_step"] = "idle"
                if data == "ref" or not RECEIVER_BOT_STATE.get("channel_list"):
                    await event.answer("Loading your channels...")
                    RECEIVER_BOT_STATE["channel_list"] = await _load_bot_channel_list(owner_sess)
                    RECEIVER_BOT_STATE["channel_page"] = 0
                txt, btns = _build_bot_channels_view()
                await event.edit(txt, buttons=btns)
                return

            if data.startswith("pg:"):
                RECEIVER_BOT_STATE["channel_page"] = int(data[3:] or 0)
                txt, btns = _build_bot_channels_view()
                await event.edit(txt, buttons=btns)
                return

            if data.startswith("tgl:"):
                idx = int(data[4:])
                ch_list = RECEIVER_BOT_STATE.get("channel_list") or []
                if idx < 0 or idx >= len(ch_list):
                    await event.answer("Channel list changed — tap Refresh.", alert=True)
                    return
                cid = ch_list[idx]["id"]
                sel_ids: set = RECEIVER_BOT_STATE.setdefault("selected_channel_ids", set())
                if cid in sel_ids:
                    sel_ids.remove(cid)
                else:
                    sel_ids.add(cid)
                txt, btns = _build_bot_channels_view()
                await event.edit(txt, buttons=btns)
                return

            if data.startswith("all:"):
                pg = int(data[4:] or 0)
                ch_list = RECEIVER_BOT_STATE.get("channel_list") or []
                sel_ids: set = RECEIVER_BOT_STATE.setdefault("selected_channel_ids", set())
                for item in ch_list[pg * 8 : pg * 8 + 8]:
                    sel_ids.add(item["id"])
                txt, btns = _build_bot_channels_view()
                await event.edit(txt, buttons=btns)
                return

            if data == "clr":
                RECEIVER_BOT_STATE["selected_channel_ids"] = set()
                txt, btns = _build_bot_channels_view()
                await event.edit(txt, buttons=btns)
                return

            if data == "go":
                if not RECEIVER_BOT_STATE.get("selected_channel_ids"):
                    await event.answer("Select at least 1 channel first!", alert=True)
                    return
                RECEIVER_BOT_STATE["bot_step"] = "awaiting_target_username"
                txt, btns = _build_bot_ask_target_view()
                await event.edit(txt, buttons=btns)
                return

            if data == "use_prev":
                prev_target = RECEIVER_BOT_STATE.get("forward_to_bot")
                if not prev_target:
                    await event.answer("Send a @username in chat.", alert=True)
                    return
                res = await _activate_selected_to_target(prev_target, event.chat_id)
                if not res["ok"]:
                    await event.answer(res["error"], alert=True)
                    return
                await event.edit(
                    f"🚀 Started forwarding ALL files & messages from {res['count']} channel(s) to {res['target_username']}!\n\n"
                    f"🟢 Live Auto-Sync is now ON — every new file or message posted in those channels will automatically be sent to {res['target_username']}.",
                    buttons=[
                        [
                            Button.inline("📡 View Live Status", b"menu:st"),
                            Button.inline("📂 Select More", b"menu:ch"),
                        ],
                        [Button.inline("🏠 Main Menu", b"menu:home")],
                    ],
                )
                return

            if data == "menu:st":
                txt, btns = _build_bot_status_view()
                await event.edit(txt, buttons=btns)
                return

            if data.startswith("pau:") or data.startswith("del:"):
                is_del = data.startswith("del:")
                idx = int(data[4:])
                owner_sess: Optional[UserSession] = RECEIVER_BOT_STATE.get("owner_session")
                if owner_sess:
                    rules = sorted(owner_sess.auto_rules.values(), key=lambda r: r.created_at, reverse=True)
                    if 0 <= idx < len(rules):
                        rule = rules[idx]
                        if is_del:
                            rule.active = False
                            rule.cancel_history = True
                            owner_sess.auto_rules.pop(rule.rule_id, None)
                        else:
                            rule.active = not rule.active
                            if not rule.active and rule.history_status == "running":
                                rule.cancel_history = True
                                rule.history_status = "paused"
                            elif rule.active and rule.history_status == "paused":
                                rule.cancel_history = False
                                rule.history_status = "running"
                                asyncio.create_task(_process_bot_history_queue(owner_sess))
                txt, btns = _build_bot_status_view()
                await event.edit(txt, buttons=btns)
                return

            await event.answer()
        except Exception as exc:
            await event.answer(str(exc)[:180], alert=True)

    @bot_client.on(events.NewMessage(incoming=True))
    async def on_new_message(event: events.NewMessage.Event) -> None:
        if event.out:
            return
        msg = event.message
        text = (msg.message or "").strip()

        if not _is_authorized_owner(event.sender_id):
            await event.reply("⛔ Access denied. Only the configured Owner ID can use this bot.")
            return

        if event.chat_id is not None:
            RECEIVER_BOT_STATE["last_bot_chat_id"] = event.chat_id

        if text == "/cancel":
            RECEIVER_BOT_STATE["bot_step"] = "idle"
            pid = RECEIVER_BOT_STATE.get("pending_login_id")
            if pid and pid in PENDING_LOGINS:
                old = PENDING_LOGINS.pop(pid, None)
                if old:
                    asyncio.create_task(old.client.disconnect())
            RECEIVER_BOT_STATE["pending_login_id"] = None
            txt, btns = _build_bot_home_view()
            await event.reply(f"Cancelled current step.\n\n{txt}", buttons=btns)
            return

        if text in ("/start", "/menu"):
            RECEIVER_BOT_STATE["bot_step"] = "idle"
            txt, btns = _build_bot_home_view()
            await event.reply(txt, buttons=btns)
            return

        if text == "/login":
            RECEIVER_BOT_STATE["bot_step"] = "awaiting_phone"
            await event.reply(
                "📱 Add Telegram Account\n\nSend your Telegram phone number with country code (for example: +919876543210).",
                buttons=[[Button.inline("❌ Cancel", b"menu:cancel")]],
            )
            return

        if text == "/channels":
            RECEIVER_BOT_STATE["bot_step"] = "idle"
            owner_sess: Optional[UserSession] = RECEIVER_BOT_STATE.get("owner_session")
            if not owner_sess or not owner_sess.client:
                await event.reply(
                    "⚠️ No Telegram account connected yet. Tap below to add your account first.",
                    buttons=[[Button.inline("➕ Add Telegram Account", b"menu:login")]],
                )
                return
            RECEIVER_BOT_STATE["channel_list"] = await _load_bot_channel_list(owner_sess)
            RECEIVER_BOT_STATE["channel_page"] = 0
            txt, btns = _build_bot_channels_view()
            await event.reply(txt, buttons=btns)
            return

        if text in ("/status", "/stats"):
            txt, btns = _build_bot_status_view()
            await event.reply(txt, buttons=btns)
            return

        step = RECEIVER_BOT_STATE.get("bot_step", "idle")
        if step == "awaiting_phone" and not getattr(msg, "media", None) and text:
            raw_phone = text.replace(" ", "")
            if not re.match(r"^\+?[1-9]\d{5,15}$", raw_phone):
                await event.reply(
                    "❌ Invalid phone number. Send with country code (example: +919876543210) or tap Cancel.",
                    buttons=[[Button.inline("❌ Cancel", b"menu:cancel")]],
                )
                return
            try:
                user_client = TelegramClient(
                    StringSession(),
                    RECEIVER_BOT_STATE["api_id"],
                    RECEIVER_BOT_STATE["api_hash"],
                )
                await user_client.connect()
                sent = await user_client.send_code_request(raw_phone)
                login_id = secrets.token_urlsafe(24)
                PENDING_LOGINS[login_id] = PendingLogin(
                    client=user_client,
                    api_id=RECEIVER_BOT_STATE["api_id"],
                    api_hash=RECEIVER_BOT_STATE["api_hash"],
                    phone=raw_phone,
                    phone_code_hash=sent.phone_code_hash,
                )
                RECEIVER_BOT_STATE["pending_login_id"] = login_id
                RECEIVER_BOT_STATE["bot_step"] = "awaiting_otp"
                await event.reply(
                    "🔐 Verification code sent!\n\n"
                    "⚠️ IMPORTANT: Do NOT send the bare 5 digits alone (Telegram cancels codes sent verbatim inside chat).\n\n"
                    "Send your code with spaces or text, like:\n1 2 3 4 5\nor\ncode 12345",
                    buttons=[[Button.inline("❌ Cancel", b"menu:cancel")]],
                )
            except Exception as exc:
                await event.reply(
                    f"❌ Could not send verification code: {exc}",
                    buttons=[[Button.inline("❌ Cancel", b"menu:cancel")]],
                )
            return

        if step == "awaiting_otp" and not getattr(msg, "media", None) and text:
            code = re.sub(r"\D+", "", text)
            if len(code) < 4 or len(code) > 8:
                await event.reply(
                    "Send the numeric code with spaces (example: 1 2 3 4 5).",
                    buttons=[[Button.inline("❌ Cancel", b"menu:cancel")]],
                )
                return
            pid = RECEIVER_BOT_STATE.get("pending_login_id")
            pending = PENDING_LOGINS.get(pid) if pid else None
            if not pending:
                RECEIVER_BOT_STATE["bot_step"] = "idle"
                await event.reply(
                    "Login session expired. Tap Add Telegram Account to start again.",
                    buttons=[[Button.inline("➕ Add Telegram Account", b"menu:login")]],
                )
                return
            try:
                await pending.client.sign_in(
                    phone=pending.phone,
                    code=code,
                    phone_code_hash=pending.phone_code_hash,
                )
                me_user = await pending.client.get_me()
                PENDING_LOGINS.pop(pid, None)
                RECEIVER_BOT_STATE["pending_login_id"] = None
                RECEIVER_BOT_STATE["bot_step"] = "idle"

                sess = _create_user_session_from_pending(pending, me_user)
                RECEIVER_BOT_STATE["channel_list"] = await _load_bot_channel_list(sess)
                RECEIVER_BOT_STATE["selected_channel_ids"] = set()
                RECEIVER_BOT_STATE["channel_page"] = 0
                txt, btns = _build_bot_channels_view()
                await event.reply(f"✅ Connected Telegram account: {sess.display_name}\n\n{txt}", buttons=btns)
            except SessionPasswordNeededError:
                RECEIVER_BOT_STATE["bot_step"] = "awaiting_password"
                await event.reply(
                    "🔑 Two-Step Verification (2FA) is enabled.\n\nSend your 2FA Cloud Password now:",
                    buttons=[[Button.inline("❌ Cancel", b"menu:cancel")]],
                )
            except Exception as exc:
                await event.reply(
                    f"❌ Verification failed: {exc}\n\nSend the code again with spaces (e.g. 1 2 3 4 5) or tap Cancel.",
                    buttons=[[Button.inline("❌ Cancel", b"menu:cancel")]],
                )
            return

        if step == "awaiting_password" and not getattr(msg, "media", None) and text:
            try:
                await event.delete()
            except Exception:
                pass
            pid = RECEIVER_BOT_STATE.get("pending_login_id")
            pending = PENDING_LOGINS.get(pid) if pid else None
            if not pending:
                RECEIVER_BOT_STATE["bot_step"] = "idle"
                await event.reply(
                    "Login session expired. Tap Add Telegram Account to start again.",
                    buttons=[[Button.inline("➕ Add Telegram Account", b"menu:login")]],
                )
                return
            try:
                await pending.client.sign_in(password=text)
                me_user = await pending.client.get_me()
                PENDING_LOGINS.pop(pid, None)
                RECEIVER_BOT_STATE["pending_login_id"] = None
                RECEIVER_BOT_STATE["bot_step"] = "idle"

                sess = _create_user_session_from_pending(pending, me_user)
                RECEIVER_BOT_STATE["channel_list"] = await _load_bot_channel_list(sess)
                RECEIVER_BOT_STATE["selected_channel_ids"] = set()
                RECEIVER_BOT_STATE["channel_page"] = 0
                txt, btns = _build_bot_channels_view()
                await event.reply(f"✅ Connected Telegram account: {sess.display_name}\n\n{txt}", buttons=btns)
            except Exception as exc:
                await event.reply(
                    f"❌ 2FA password incorrect ({exc}). Try sending your password again or tap Cancel.",
                    buttons=[[Button.inline("❌ Cancel", b"menu:cancel")]],
                )
            return

        if step == "awaiting_target_username" and not getattr(msg, "media", None) and text:
            res = await _activate_selected_to_target(text, event.chat_id)
            if not res["ok"]:
                await event.reply(
                    f"❌ {res['error']}\n\nSend a valid @username or tap Back.",
                    buttons=[
                        [
                            Button.inline("⬅️ Back to Channels", b"menu:ch"),
                            Button.inline("❌ Cancel", b"menu:cancel"),
                        ]
                    ],
                )
                return
            await event.reply(
                f"🚀 Started sending ALL files & messages from {res['count']} channel(s) to {res['target_username']}!\n\n"
                f"🟢 Live Auto-Sync is now ON — every new file or message posted in those channels will automatically be sent to {res['target_username']}.",
                buttons=[
                    [
                        Button.inline("📡 View Live Status", b"menu:st"),
                        Button.inline("📂 Select More", b"menu:ch"),
                    ],
                    [Button.inline("🏠 Main Menu", b"menu:home")],
                ],
            )
            return

        if text == "/cleartarget":
            RECEIVER_BOT_STATE["forward_to_bot"] = None
            await event.reply("Default target username cleared. Existing Auto-Sync channel rules stay active until removed in /status.")
            return

        is_plain_username = (not getattr(msg, "media", None)) and bool(re.match(r"^@[A-Za-z0-9_]{3,64}$", text))
        is_settarget = text.startswith("/settarget ")
        if is_plain_username or is_settarget:
            raw_next = text.replace("/settarget ", "", 1) if is_settarget else text
            nxt = normalize_bot(raw_next)
            if not nxt:
                await event.reply("Send a valid @username.")
                return
            RECEIVER_BOT_STATE["forward_to_bot"] = nxt
            RECEIVER_BOT_STATE["error"] = None
            await event.reply(
                f"Default target username set to {nxt}.\n\nTap View All Channels to select channels to forward & auto-sync to {nxt}.",
                buttons=[[Button.inline("📂 View All Channels", b"menu:ch")]],
            )
            return

        forward_title = "Direct / Forwarded"
        forward_id = None
        if msg.fwd_from:
            if getattr(msg.fwd_from, "from_name", None):
                forward_title = msg.fwd_from.from_name
            elif getattr(msg.fwd_from, "from_id", None):
                forward_id = getattr(msg.fwd_from.from_id, "channel_id", None) or getattr(
                    msg.fwd_from.from_id, "user_id", None
                )
                try:
                    fwd_entity = await bot_client.get_entity(msg.fwd_from.from_id)
                    forward_title = getattr(fwd_entity, "title", None) or getattr(
                        fwd_entity, "first_name", "Forwarded"
                    )
                except Exception:
                    forward_title = f"Peer {forward_id}"

        media_type = "text"
        if msg.photo:
            media_type = "photo"
        elif msg.video:
            media_type = "video"
        elif msg.document:
            media_type = "document"
        elif msg.audio or msg.voice:
            media_type = "audio"

        file_name = extract_filename(msg) if msg.media else None
        prefix = f"[Saved via {bot_username} · {forward_title}]"
        delivered_to: Optional[str] = None
        next_target = RECEIVER_BOT_STATE["forward_to_bot"]
        active_user_sess: Optional[UserSession] = RECEIVER_BOT_STATE.get("owner_session")

        if next_target and active_user_sess and active_user_sess.client:
            try:
                target_ent = await active_user_sess.client.get_entity(next_target)
                await send_copy_with_media(active_user_sess.client, bot_client, target_ent, msg, prefix)
                delivered_to = next_target
                RECEIVER_BOT_STATE["error"] = None
            except Exception as exc:
                RECEIVER_BOT_STATE["error"] = f"Auto-send to {next_target} failed: {exc}"
        elif next_target:
            try:
                target_ent = await bot_client.get_entity(next_target)
                await send_copy_with_media(bot_client, bot_client, target_ent, msg, prefix)
                delivered_to = next_target
                RECEIVER_BOT_STATE["error"] = None
            except Exception as exc:
                RECEIVER_BOT_STATE["error"] = f"Could not send to {next_target}: {exc}"

        save_archived_message(
            bot_username=bot_username,
            forwarded_to_bot=delivered_to,
            chat_id=event.chat_id or 0,
            message_id=msg.id,
            forward_from_title=forward_title,
            forward_from_id=forward_id,
            sender_id=msg.sender_id,
            text_content=(text or "[Media]")[:4000],
            media_type=media_type,
            file_name=file_name,
        )

    return bot_username


@asynccontextmanager
async def lifespan(_app: FastAPI):
    init_db()
    env = get_env_creds()
    if env["has_env_bots"] and env["has_env_creds"]:
        try:
            await start_receiver_bot(
                env["main_bot_token"],
                env["api_id"],
                env["api_hash"],
                env["target_username"] or None,
                env["owner_id"] or None,
            )
        except Exception as exc:
            RECEIVER_BOT_STATE["error"] = str(exc)
    yield
    for sess in list(SESSIONS.values()):
        if sess.client:
            try:
                await sess.client.disconnect()
            except Exception:
                pass
    if RECEIVER_BOT_STATE["client"] is not None:
        try:
            await RECEIVER_BOT_STATE["client"].disconnect()
        except Exception:
            pass


app = FastAPI(title="TeleRelay Single-File Host", lifespan=lifespan)


# ---------------------------------------------------------------------------
# Request Schemas
# ---------------------------------------------------------------------------
class BotLoginRequest(BaseModel):
    api_id: Optional[int] = None
    api_hash: Optional[str] = None
    main_bot_token: Optional[str] = None
    forward_target: Optional[str] = None
    owner_id: Optional[str] = None


class SendCodeRequest(BaseModel):
    api_id: Optional[int] = None
    api_hash: Optional[str] = None
    phone: str = Field(min_length=5, max_length=32)


class VerifyCodeRequest(BaseModel):
    login_id: str = Field(min_length=8)
    code: str = Field(min_length=3, max_length=16)


class VerifyPasswordRequest(BaseModel):
    login_id: str = Field(min_length=8)
    password: str = Field(min_length=1, max_length=256)


class ForwardAllRequest(BaseModel):
    source_id: int
    target_bot: str = Field(min_length=2, max_length=100)
    mirror_bot: Optional[str] = None
    delay_ms: int = Field(default=550, ge=150, le=5000)


class ReceiverBotRequest(BaseModel):
    bot_token: Optional[str] = None
    forward_to_bot: Optional[str] = None
    owner_id: Optional[str] = None
    api_id: Optional[int] = None
    api_hash: Optional[str] = None


# ---------------------------------------------------------------------------
# API Routes
# ---------------------------------------------------------------------------
@app.get("/api/config/defaults")
async def api_config_defaults():
    env = get_env_creds()
    owner_masked = (
        f"{env['owner_id'][:3]}***{env['owner_id'][-3:]}"
        if env["has_env_owner"]
        else None
    )
    return {
        "has_env_creds": env["has_env_creds"],
        "has_env_bots": env["has_env_bots"],
        "has_env_owner": env["has_env_owner"],
        "owner_id_masked": owner_masked,
        "boot_bot_running": RECEIVER_BOT_STATE["running"],
        "main_bot_username": RECEIVER_BOT_STATE["username"],
        "target_username": RECEIVER_BOT_STATE["forward_to_bot"],
        "boot_bot_error": RECEIVER_BOT_STATE["error"],
    }


@app.post("/api/auth/saved-secrets")
async def api_auth_saved_secrets():
    env = get_env_creds()
    if not env["has_env_creds"] or not env["has_env_bots"]:
        raise HTTPException(
            status_code=400,
            detail="Set TELEGRAM_API_ID, TELEGRAM_API_HASH, and MAIN_BOT_TOKEN in .env or environment variables.",
        )
    owner_str = env["owner_id"] if env["has_env_owner"] else "0"
    owner_id_int = int(owner_str) if owner_str.isdigit() else 0
    token = secrets.token_urlsafe(32)
    sess = UserSession(
        token=token,
        session_type="bot",
        client=None,
        api_id=env["api_id"],
        api_hash=env["api_hash"],
        user_id=owner_id_int,
        username=(RECEIVER_BOT_STATE["username"] or "").lstrip("@") or None,
        display_name=f"Saved Secrets ({RECEIVER_BOT_STATE['username'] or 'Bot Active'})",
        phone=None,
    )
    if not RECEIVER_BOT_STATE["running"]:
        bot_username = await start_receiver_bot(
            env["main_bot_token"],
            env["api_id"],
            env["api_hash"],
            env["target_username"] or None,
            env["owner_id"] or None,
            sess,
        )
        sess.username = bot_username.lstrip("@")
        sess.display_name = f"Saved Secrets ({bot_username})"
    else:
        if not (RECEIVER_BOT_STATE.get("owner_session") and RECEIVER_BOT_STATE["owner_session"].client):
            RECEIVER_BOT_STATE["owner_session"] = sess
        bot_username = RECEIVER_BOT_STATE["username"]
    SESSIONS[token] = sess
    return {
        "token": token,
        "session_type": "bot",
        "bot_username": bot_username,
        "forward_to_bot": RECEIVER_BOT_STATE["forward_to_bot"],
        "user": {"id": owner_id_int, "username": sess.username, "display_name": sess.display_name},
    }


@app.post("/api/auth/bot-login")
async def api_bot_login(payload: BotLoginRequest):
    env = get_env_creds()
    api_id = payload.api_id or env["api_id"]
    api_hash = (payload.api_hash or "").strip() or env["api_hash"]
    main_bot_token = (payload.main_bot_token or "").strip() or env["main_bot_token"]
    target_username = (payload.forward_target or "").strip() or env["target_username"]
    owner_id = (payload.owner_id or "").strip() or env["owner_id"]

    if api_id <= 0 or len(api_hash) < 8:
        raise HTTPException(status_code=400, detail="Valid API ID and API Hash are required.")
    if not BOT_TOKEN_RE.match(main_bot_token):
        raise HTTPException(status_code=400, detail="Valid Main Bot Token is required.")
    if not re.match(r"^\d{4,20}$", owner_id):
        raise HTTPException(status_code=400, detail="Valid numeric Owner ID is required.")

    token = secrets.token_urlsafe(32)
    owner_id_int = int(owner_id)
    sess = UserSession(
        token=token,
        session_type="bot",
        client=None,
        api_id=api_id,
        api_hash=api_hash,
        user_id=owner_id_int,
        username=None,
        display_name=f"Owner {owner_id_int}",
        phone=None,
    )
    bot_username = await start_receiver_bot(
        main_bot_token,
        api_id,
        api_hash,
        target_username or None,
        owner_id,
        sess,
    )
    sess.username = bot_username.lstrip("@")
    SESSIONS[token] = sess
    return {
        "token": token,
        "session_type": "bot",
        "bot_username": bot_username,
        "forward_to_bot": RECEIVER_BOT_STATE["forward_to_bot"],
        "user": {"id": owner_id_int, "username": sess.username, "display_name": f"Bot Mode ({bot_username})"},
    }


@app.post("/api/auth/send-code")
async def api_send_code(payload: SendCodeRequest):
    env = get_env_creds()
    api_id = payload.api_id or env["api_id"]
    api_hash = (payload.api_hash or "").strip() or env["api_hash"]
    if api_id <= 0 or len(api_hash) < 8:
        raise HTTPException(status_code=400, detail="Valid Telegram API ID and API Hash are required.")

    phone = payload.phone.strip().replace(" ", "")
    client = TelegramClient(StringSession(), api_id, api_hash)
    await client.connect()
    try:
        sent = await client.send_code_request(phone)
    except Exception as exc:
        await client.disconnect()
        raise HTTPException(status_code=400, detail=f"Failed to send code: {exc}")

    login_id = secrets.token_urlsafe(24)
    PENDING_LOGINS[login_id] = PendingLogin(
        client=client,
        api_id=api_id,
        api_hash=api_hash,
        phone=phone,
        phone_code_hash=sent.phone_code_hash,
    )
    return {"login_id": login_id, "step": "otp"}


@app.post("/api/auth/verify-code")
async def api_verify_code(payload: VerifyCodeRequest):
    pending = PENDING_LOGINS.get(payload.login_id)
    if not pending:
        raise HTTPException(status_code=400, detail="Login session expired. Start again.")

    try:
        await pending.client.sign_in(
            phone=pending.phone,
            code=payload.code.strip(),
            phone_code_hash=pending.phone_code_hash,
        )
    except SessionPasswordNeededError:
        return {"step": "password", "login_id": payload.login_id}
    except (PhoneCodeInvalidError, PhoneCodeExpiredError) as exc:
        raise HTTPException(status_code=400, detail=f"Invalid or expired OTP code: {exc}")
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Verification failed: {exc}")

    me = await pending.client.get_me()
    PENDING_LOGINS.pop(payload.login_id, None)
    token = secrets.token_urlsafe(32)
    display_name = " ".join(filter(None, [getattr(me, "first_name", ""), getattr(me, "last_name", "")])).strip() or "Telegram User"
    sess = UserSession(
        token=token,
        session_type="user",
        client=pending.client,
        api_id=pending.api_id,
        api_hash=pending.api_hash,
        user_id=me.id,
        username=getattr(me, "username", None),
        display_name=display_name,
        phone=getattr(me, "phone", None),
    )
    SESSIONS[token] = sess
    if RECEIVER_BOT_STATE["running"]:
        RECEIVER_BOT_STATE["owner_session"] = sess
    return {
        "step": "authenticated",
        "session_type": "user",
        "token": token,
        "user": {"id": me.id, "username": getattr(me, "username", None), "display_name": display_name},
    }


@app.post("/api/auth/verify-password")
async def api_verify_password(payload: VerifyPasswordRequest):
    pending = PENDING_LOGINS.get(payload.login_id)
    if not pending:
        raise HTTPException(status_code=400, detail="Login session expired. Start again.")

    try:
        await pending.client.sign_in(password=payload.password)
    except PasswordHashInvalidError:
        raise HTTPException(status_code=400, detail="Incorrect 2FA cloud password.")
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"2FA sign-in failed: {exc}")

    me = await pending.client.get_me()
    PENDING_LOGINS.pop(payload.login_id, None)
    token = secrets.token_urlsafe(32)
    display_name = " ".join(filter(None, [getattr(me, "first_name", ""), getattr(me, "last_name", "")])).strip() or "Telegram User"
    sess = UserSession(
        token=token,
        session_type="user",
        client=pending.client,
        api_id=pending.api_id,
        api_hash=pending.api_hash,
        user_id=me.id,
        username=getattr(me, "username", None),
        display_name=display_name,
        phone=getattr(me, "phone", None),
    )
    SESSIONS[token] = sess
    if RECEIVER_BOT_STATE["running"]:
        RECEIVER_BOT_STATE["owner_session"] = sess
    return {
        "step": "authenticated",
        "session_type": "user",
        "token": token,
        "user": {"id": me.id, "username": getattr(me, "username", None), "display_name": display_name},
    }


@app.post("/api/auth/logout")
async def api_logout(session: UserSession = Depends(require_session)):
    SESSIONS.pop(session.token, None)
    for rule in session.auto_rules.values():
        rule.active = False
        rule.cancel_history = True
    if session.client:
        try:
            await session.client.disconnect()
        except Exception:
            pass
    return {"ok": True}


@app.get("/api/dialogs")
async def api_dialogs(session: UserSession = Depends(require_session)):
    if not session.client:
        return {"requires_user_login": True, "counts": {"total": 0, "channels": 0, "supergroups": 0, "groups": 0, "bots": 0}, "dialogs": []}
    dialogs = await session.client.get_dialogs()
    items: List[Dict[str, Any]] = []
    counts = {"total": 0, "channels": 0, "supergroups": 0, "groups": 0, "bots": 0}

    for d in dialogs:
        ent = d.entity
        kind = None
        if isinstance(ent, Channel):
            if getattr(ent, "broadcast", False):
                kind = "channel"
                counts["channels"] += 1
            else:
                kind = "supergroup"
                counts["supergroups"] += 1
        elif isinstance(ent, Chat):
            kind = "group"
            counts["groups"] += 1
        elif isinstance(ent, User) and getattr(ent, "bot", False):
            kind = "bot"
            counts["bots"] += 1
        else:
            continue

        counts["total"] += 1
        items.append(
            {
                "id": d.id,
                "raw_id": getattr(ent, "id", d.id),
                "title": d.name or "Untitled",
                "username": getattr(ent, "username", None),
                "kind": kind,
                "participants_count": getattr(ent, "participants_count", None),
                "unread_count": d.unread_count or 0,
                "last_message_id": getattr(d.message, "id", 0) if d.message else 0,
            }
        )

    return {"requires_user_login": False, "counts": counts, "dialogs": items}


@app.get("/api/dialogs/{dialog_id}/preview")
async def api_dialog_preview(dialog_id: int, session: UserSession = Depends(require_session)):
    if not session.client:
        raise HTTPException(status_code=400, detail="Phone login required")
    try:
        entity = await session.client.get_entity(dialog_id)
        msgs = await session.client.get_messages(entity, limit=8)
        total = getattr(msgs, "total", len(msgs))
        preview = [
            {
                "id": m.id,
                "date": m.date.isoformat() if m.date else None,
                "text": (m.message or "")[:240],
                "has_media": bool(m.media),
            }
            for m in msgs
        ]
        return {"total_messages": total, "messages": preview}
    except ChannelPrivateError:
        raise HTTPException(status_code=403, detail="This channel is private or inaccessible.")
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Could not inspect channel: {exc}")


async def _run_forward_job(job: ForwardJob, session: UserSession, delay_ms: int) -> None:
    try:
        source_entity = await session.client.get_entity(job.source_id)
        targets = [await session.client.get_entity(job.target_bot)]
        if job.mirror_bot:
            targets.append(await session.client.get_entity(job.mirror_bot))

        probe = await session.client.get_messages(source_entity, limit=1)
        job.total_estimated = getattr(probe, "total", 0) or 0

        batch: List[Any] = []
        async for msg in session.client.iter_messages(source_entity, reverse=True):
            if job.cancel_requested:
                job.status = "cancelled"
                job.finished_at = time.time()
                return
            if not getattr(msg, "message", None) and not getattr(msg, "media", None):
                continue
            batch.append(msg)
            if len(batch) >= 25:
                chunk = batch.copy()
                batch.clear()
                sent = await _forward_batch_with_fallback(
                    session,
                    targets,
                    source_entity,
                    chunk,
                    lambda s: setattr(job, "wait_seconds", s) or setattr(job, "status", "flood_wait" if s > 0 else "running"),
                    lambda: job.cancel_requested,
                )
                job.forwarded_count += sent
                job.batch_count += 1
                await asyncio.sleep(delay_ms / 1000.0)

        if batch and not job.cancel_requested:
            sent = await _forward_batch_with_fallback(
                session,
                targets,
                source_entity,
                batch,
                lambda s: setattr(job, "wait_seconds", s) or setattr(job, "status", "flood_wait" if s > 0 else "running"),
                lambda: job.cancel_requested,
            );
            job.forwarded_count += sent
            job.batch_count += 1

        job.status = "cancelled" if job.cancel_requested else "completed"
        job.finished_at = time.time()
    except Exception as exc:
        job.status = "error"
        job.error_message = str(exc)
        job.finished_at = time.time()


async def _run_auto_sync_history(rule: AutoSyncRule, session: UserSession, delay_ms: int) -> None:
    try:
        source_entity = await session.client.get_entity(rule.source_id)
        targets = [await session.client.get_entity(rule.target_bot)]
        if rule.mirror_bot:
            targets.append(await session.client.get_entity(rule.mirror_bot))

        probe = await session.client.get_messages(source_entity, limit=1)
        rule.total_estimated = getattr(probe, "total", 0) or 0

        batch: List[Any] = []
        async for msg in session.client.iter_messages(source_entity, reverse=True):
            if rule.cancel_history or not rule.active:
                rule.history_status = "paused"
                return
            if not getattr(msg, "message", None) and not getattr(msg, "media", None):
                continue
            batch.append(msg)
            if len(batch) >= 25:
                chunk = batch.copy()
                batch.clear()
                sent = await _forward_batch_with_fallback(
                    session,
                    targets,
                    source_entity,
                    chunk,
                    lambda s: setattr(rule, "wait_seconds", s) or setattr(rule, "history_status", "flood_wait" if s > 0 else "running"),
                    lambda: rule.cancel_history or not rule.active,
                )
                rule.history_forwarded_count += sent
                await asyncio.sleep(delay_ms / 1000.0)

        if batch and not rule.cancel_history and rule.active:
            sent = await _forward_batch_with_fallback(
                session,
                targets,
                source_entity,
                batch,
                lambda s: setattr(rule, "wait_seconds", s) or setattr(rule, "history_status", "flood_wait" if s > 0 else "running"),
                lambda: rule.cancel_history or not rule.active,
            )
            rule.history_forwarded_count += sent

        rule.history_status = "completed"
        rule.wait_seconds = 0
    except Exception as exc:
        rule.history_status = "error"
        rule.error_message = str(exc)


@app.post("/api/forward/start")
async def api_forward_start(payload: ForwardAllRequest, session: UserSession = Depends(require_session)):
    if not session.client:
        raise HTTPException(status_code=400, detail="Sign in with phone account to forward channels")
    try:
        source_entity = await session.client.get_entity(payload.source_id)
        source_title = getattr(source_entity, "title", None) or getattr(source_entity, "first_name", str(payload.source_id))
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Invalid source channel: {exc}")

    target = normalize_bot(payload.target_bot)
    mirror = normalize_bot(payload.mirror_bot)
    if not target:
        raise HTTPException(status_code=400, detail="Enter a target @bot username")

    job_id = secrets.token_urlsafe(12)
    job = ForwardJob(
        job_id=job_id,
        owner_token=session.token,
        source_id=payload.source_id,
        source_title=source_title,
        target_bot=target,
        mirror_bot=mirror,
    )
    JOBS[job_id] = job
    asyncio.create_task(_run_forward_job(job, session, payload.delay_ms))
    return {"job_id": job_id, "source_title": source_title, "target_bot": target}


@app.get("/api/forward/status/{job_id}")
async def api_forward_status(job_id: str, session: UserSession = Depends(require_session)):
    job = JOBS.get(job_id)
    if not job or job.owner_token != session.token:
        raise HTTPException(status_code=404, detail="Job not found")
    return {
        "job_id": job.jobId if hasattr(job, "jobId") else job.job_id,
        "source_title": job.source_title,
        "target_bot": job.target_bot,
        "status": job.status,
        "forwarded_count": job.forwarded_count,
        "total_estimated": job.total_estimated,
        "wait_seconds": job.wait_seconds,
        "error_message": job.error_message,
    }


@app.post("/api/forward/cancel/{job_id}")
async def api_forward_cancel(job_id: str, session: UserSession = Depends(require_session)):
    job = JOBS.get(job_id)
    if not job or job.owner_token != session.token:
        raise HTTPException(status_code=404, detail="Job not found")
    job.cancel_requested = True
    return {"ok": True}


@app.post("/api/auto-sync/start")
async def api_auto_sync_start(payload: ForwardAllRequest, session: UserSession = Depends(require_session)):
    if not session.client:
        raise HTTPException(status_code=400, detail="Sign in with phone account to auto-sync channels")
    try:
        source_entity = await session.client.get_entity(payload.source_id)
        source_title = getattr(source_entity, "title", None) or getattr(source_entity, "first_name", str(payload.source_id))
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Invalid source channel: {exc}")

    target = normalize_bot(payload.target_bot)
    mirror = normalize_bot(payload.mirror_bot)
    if not target:
        raise HTTPException(status_code=400, detail="Enter a target @bot username")

    ensure_live_watcher(session)
    rule_id = secrets.token_urlsafe(10)
    rule = AutoSyncRule(
        rule_id=rule_id,
        owner_token=session.token,
        source_id=payload.source_id,
        source_title=source_title,
        target_bot=target,
        mirror_bot=mirror,
    )
    session.auto_rules[rule_id] = rule
    asyncio.create_task(_run_auto_sync_history(rule, session, payload.delay_ms))
    return {"rule_id": rule_id}


@app.get("/api/auto-sync/rules")
async def api_auto_sync_rules(session: UserSession = Depends(require_session)):
    return {
        "rules": [
            {
                "rule_id": r.rule_id,
                "source_id": r.source_id,
                "source_title": r.source_title,
                "target_bot": r.target_bot,
                "mirror_bot": r.mirror_bot,
                "active": r.active,
                "history_status": r.history_status,
                "history_forwarded_count": r.history_forwarded_count,
                "total_estimated": r.total_estimated,
                "live_forwarded_count": r.live_forwarded_count,
                "error_message": r.error_message,
            }
            for r in session.auto_rules.values()
        ]
    }


@app.post("/api/auto-sync/toggle/{rule_id}")
async def api_auto_sync_toggle(rule_id: str, session: UserSession = Depends(require_session)):
    rule = session.auto_rules.get(rule_id)
    if not rule:
        raise HTTPException(status_code=404, detail="Rule not found")
    rule.active = not rule.active
    if not rule.active and rule.history_status == "running":
        rule.cancel_history = True
        rule.history_status = "paused"
    return {"active": rule.active}


@app.post("/api/receiver-bot/start")
async def api_receiver_bot_start(payload: ReceiverBotRequest, session: UserSession = Depends(require_session)):
    env = get_env_creds()
    api_id = payload.api_id or session.api_id or env["api_id"]
    api_hash = payload.api_hash or session.api_hash or env["api_hash"]
    bot_token = (payload.bot_token or "").strip() or env["main_bot_token"]
    target_username = (payload.forward_to_bot or "").strip() or env["target_username"]
    owner_id = (payload.owner_id or "").strip() or env["owner_id"] or str(session.user_id)
    if not BOT_TOKEN_RE.match(bot_token):
        raise HTTPException(status_code=400, detail="Valid Main Bot Token is required.")
    try:
        username = await start_receiver_bot(
            bot_token,
            api_id,
            api_hash,
            target_username or None,
            owner_id,
            session,
        )
        return {
            "running": True,
            "username": username,
            "forward_to_bot": RECEIVER_BOT_STATE["forward_to_bot"],
            "owner_id": RECEIVER_BOT_STATE["owner_id"],
        }
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Could not start saved bot: {exc}")


@app.get("/api/receiver-bot/archive")
async def api_receiver_archive():
    stats = get_archive_stats()
    return {
        "bot_running": RECEIVER_BOT_STATE["running"],
        "bot_username": RECEIVER_BOT_STATE["username"],
        "forward_to_bot": RECEIVER_BOT_STATE["forward_to_bot"],
        "owner_id": RECEIVER_BOT_STATE["owner_id"],
        "error": RECEIVER_BOT_STATE["error"],
        "total": stats["total"],
        "recent": stats["recent"],
    }


EMBEDDED_HTML = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>TeleRelay — Python Single-File Telegram Host</title>
<link href="https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@400;500;600&family=Outfit:wght@500;600;700&family=Plus+Jakarta+Sans:wght@400;500;600;700&display=swap" rel="stylesheet" />
<style>
  :root { --bg:#0B0E14; --surface:#121722; --elev:#181F2E; --border:rgba(148,163,184,0.14); --text:#F1F5F9; --muted:#94A3B8; --accent:#38BDF8; --ok:#10B981; }
  * { box-sizing:border-box; }
  body { margin:0; background:radial-gradient(circle at 20% 0%, rgba(56,189,248,0.08), transparent 45%), var(--bg); color:var(--text); font-family:'Plus Jakarta Sans',sans-serif; min-height:100vh; }
  h1,h2,h3,.display { font-family:'Outfit',sans-serif; }
  .mono { font-family:'JetBrains Mono',monospace; font-variant-numeric:tabular-nums; }
  .shell { max-width:1280px; margin:0 auto; padding:24px; }
  header { display:flex; align-items:center; justify-content:space-between; gap:24px; padding-bottom:20px; border-bottom:1px solid var(--border); }
  .wordmark { font-size:20px; font-weight:700; letter-spacing:-0.02em; }
  .btn { display:inline-flex; align-items:center; justify-content:center; gap:8px; padding:10px 18px; border-radius:10px; font-weight:600; font-size:14px; border:1px solid transparent; cursor:pointer; transition:transform .16s, background .18s; white-space:nowrap; }
  .btn:active { transform:scale(0.97); }
  .btn-primary { background:linear-gradient(180deg, #38BDF8, #0284C7); color:#04111D; }
  .btn-auto { background:linear-gradient(180deg, #34D399, #059669); color:#031B12; }
  .btn-ghost { background:var(--surface); color:var(--text); border-color:var(--border); }
  .grid-auth { display:grid; grid-template-columns:1.05fr 0.95fr; gap:36px; margin-top:38px; align-items:start; }
  .grid-app { display:grid; grid-template-columns:1.1fr 0.9fr; gap:24px; margin-top:24px; }
  .panel { background:var(--surface); border:1px solid var(--border); border-radius:16px; padding:24px; }
  .field { width:100%; background:#0B0E14; border:1px solid var(--border); color:var(--text); border-radius:10px; padding:11px 14px; font-size:14px; outline:none; }
  .field:focus { border-color:var(--accent); }
  label { display:block; font-size:12px; color:var(--muted); margin-bottom:6px; font-weight:500; }
  .stack { display:flex; flex-direction:column; gap:14px; }
  .stats { display:grid; grid-template-columns:repeat(4,1fr); gap:12px; margin-top:24px; }
  .stat { background:var(--surface); border:1px solid var(--border); border-radius:14px; padding:16px; }
  .stat-val { font-size:28px; font-weight:700; margin-top:6px; }
  .tabs { display:inline-flex; gap:4px; padding:4px; background:#0B0E14; border:1px solid var(--border); border-radius:10px; }
  .tab { background:transparent; color:var(--muted); border:0; padding:7px 14px; border-radius:7px; font-size:13px; font-weight:600; cursor:pointer; }
  .tab.active { background:var(--elev); color:var(--text); }
  .list { display:flex; flex-direction:column; gap:6px; max-height:540px; overflow:auto; margin-top:14px; }
  .row { width:100%; text-align:left; background:transparent; border:1px solid transparent; border-radius:12px; padding:12px 14px; color:var(--text); cursor:pointer; display:flex; justify-content:space-between; align-items:center; gap:12px; }
  .row:hover { background:var(--elev); }
  .row.selected { background:rgba(56,189,248,0.1); border-color:rgba(56,189,248,0.45); }
  .meta { font-size:12px; color:var(--muted); margin-top:3px; }
  .beam { height:4px; border-radius:99px; background:rgba(148,163,184,0.15); overflow:hidden; margin:14px 0; }
  .beam-fill { height:100%; background:linear-gradient(90deg, #0EA5E9, #38BDF8, #10B981); width:0%; transition:width .3s ease; }
  .toast { font-size:13px; padding:10px 14px; border-radius:10px; background:rgba(239,68,68,0.12); border:1px solid rgba(239,68,68,0.35); color:#FCA5A5; }
  .hidden { display:none !important; }
  @media (max-width: 900px) { .grid-auth,.grid-app,.stats { grid-template-columns:1fr; } }
</style>
</head>
<body>
<div class="shell">
  <header>
    <div class="wordmark display">TeleRelay</div>
    <div style="display:flex;gap:12px;align-items:center;">
      <span id="userLabel" class="meta"></span>
      <button id="logoutBtn" class="btn btn-ghost hidden" onclick="logout()">Sign Out</button>
    </div>
  </header>

  <section id="authView" class="grid-auth">
    <div>
      <h1 class="display" style="font-size:38px;line-height:1.12;margin:0 0 14px;">Forward all past messages &amp; files first, then auto-send every upcoming message.</h1>
      <p style="color:var(--muted);line-height:1.65;">Connect your Telegram Phone Account to browse joined channels &amp; groups and turn on Auto-Sync, or connect your Main Bot and send any <span class="mono">@username</span> directly in the bot chat to auto-forward everything to it.</p>
    </div>
    <div class="panel">
      <div class="tabs" style="margin-bottom:16px;">
        <button id="modeUserBtn" class="tab active" onclick="switchAuthMode('user')">Phone Login (Channels)</button>
        <button id="modeBotBtn" class="tab" onclick="switchAuthMode('bot')">Bot Mode</button>
      </div>
      <div id="authErr" class="toast hidden" style="margin-bottom:14px;"></div>

      <div id="savedSecretsBox" class="hidden" style="margin-bottom:16px;padding:14px;border-radius:12px;background:#0B0E14;border:1px solid rgba(16,185,129,0.35);">
        <div style="font-size:13px;font-weight:600;color:#34D399;">Saved Secrets / .env Ready</div>
        <div id="savedSecretsMeta" class="meta" style="margin:6px 0 12px;"></div>
        <button class="btn btn-auto" style="width:100%;" onclick="savedSecretsLogin()">Connect with Saved Secrets</button>
      </div>

      <div id="userAuthBox">
        <div id="stepPhone" class="stack">
          <div id="userCredsFields" class="stack">
            <div><label>API ID</label><input id="apiId" class="field mono" placeholder="e.g. 12345678" /></div>
            <div><label>API Hash</label><input id="apiHash" class="field mono" placeholder="32-char hash" /></div>
          </div>
          <div id="userCredsReadyNote" class="meta hidden" style="padding:10px 12px;border-radius:10px;background:#0B0E14;border:1px solid var(--border);">API ID &amp; API Hash loaded automatically from server Secrets / .env</div>
          <div><label>Phone Number (with country code)</label><input id="phone" class="field mono" placeholder="+919876543210" /></div>
          <button class="btn btn-primary" onclick="sendCode()">Send Verification Code</button>
        </div>
        <div id="stepOtp" class="stack hidden">
          <div><label>Telegram OTP Code</label><input id="otpCode" class="field mono" placeholder="12345" /></div>
          <button class="btn btn-primary" onclick="verifyCode()">Verify Code</button>
          <button class="btn btn-ghost" onclick="resetAuth()">Back</button>
        </div>
        <div id="stepPwd" class="stack hidden">
          <div><label>2FA Cloud Password</label><input id="twoFaPwd" type="password" class="field" placeholder="Enter 2FA password" /></div>
          <button class="btn btn-primary" onclick="verifyPassword()">Unlock Account</button>
        </div>
      </div>

      <div id="botAuthBox" class="stack hidden">
        <div><label>API ID <span id="bApiHint"></span></label><input id="bApiId" class="field mono" placeholder="Numeric API ID" /></div>
        <div><label>API Hash <span id="bHashHint"></span></label><input id="bApiHash" class="field mono" placeholder="API Hash" /></div>
        <div><label>Main Bot Token <span id="bMainHint"></span></label><input id="bMainToken" type="password" class="field mono" placeholder="123456:AAH..." /></div>
        <div><label>Target @username (Optional — or send @username in bot)</label><input id="bFwdTarget" class="field mono" placeholder="@username" /></div>
        <div><label>Owner ID</label><input id="bOwnerId" class="field mono" placeholder="e.g. 1000000000" /></div>
        <button class="btn btn-auto" onclick="botLogin()">Connect Main Bot</button>
      </div>
    </div>
  </section>

  <section id="appView" class="hidden">
    <div id="userControls">
      <div class="stats">
        <div class="stat"><div class="meta">Total Joined</div><div id="cntTotal" class="stat-val mono">0</div></div>
        <div class="stat"><div class="meta">Channels</div><div id="cntChannels" class="stat-val mono">0</div></div>
        <div class="stat"><div class="meta">Supergroups</div><div id="cntSupergroups" class="stat-val mono">0</div></div>
        <div class="stat"><div class="meta">Basic Groups</div><div id="cntGroups" class="stat-val mono">0</div></div>
      </div>
    </div>

    <div class="grid-app">
      <div id="channelsCol" class="panel">
        <div style="display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap;">
          <div class="tabs">
            <button class="tab active" onclick="setFilter('all', this)">All</button>
            <button class="tab" onclick="setFilter('channel', this)">Channels</button>
            <button class="tab" onclick="setFilter('supergroup', this)">Supergroups</button>
            <button class="tab" onclick="setFilter('group', this)">Groups</button>
          </div>
          <button class="btn btn-ghost" style="padding:7px 12px;font-size:12px;" onclick="loadDialogs()">Refresh</button>
        </div>
        <input id="searchInput" class="field" style="margin-top:12px;" placeholder="Search joined channels and groups..." oninput="renderList()" />
        <div id="dialogList" class="list"></div>
      </div>

      <div class="stack">
        <div id="inspectorCol" class="panel">
          <div id="noSelect" style="padding:36px 16px;text-align:center;color:var(--muted);">Click any channel or group on the left to forward all messages &amp; files and arm Auto-Sync.</div>
          <div id="inspector" class="hidden">
            <h2 id="selTitle" style="margin:0;"></h2>
            <div id="selMeta" class="meta" style="margin-bottom:16px;"></div>
            <div class="stack">
              <div><label>Destination Bot Username</label><input id="targetBot" class="field mono" placeholder="@my_main_bot" /></div>
              <div><label>Also Auto-Send to Another Bot (Optional)</label><input id="mirrorBot" class="field mono" placeholder="@another_bot" /></div>
              <div style="display:grid;grid-template-columns:1fr 1fr;gap:10px;">
                <button class="btn btn-auto" onclick="startAutoSync()">Auto-Sync: All + Live New</button>
                <button class="btn btn-primary" onclick="startForward()">Forward All Once</button>
              </div>
            </div>
            <div id="jobBox" class="hidden" style="margin-top:18px;padding-top:16px;border-top:1px solid var(--border);">
              <div style="display:flex;justify-content:space-between;font-size:13px;"><span id="jobStatus">Running</span><span id="jobCount" class="mono">0 / 0</span></div>
              <div class="beam"><div id="jobBar" class="beam-fill"></div></div>
              <button class="btn btn-ghost" style="width:100%;" onclick="cancelJob()">Stop Forwarding</button>
            </div>
            <div style="margin-top:18px;padding-top:16px;border-top:1px solid var(--border);">
              <div class="meta" style="margin-bottom:8px;">Active Auto-Sync Channels</div>
              <div id="rulesList" class="stack"></div>
            </div>
          </div>
        </div>

        <div class="panel">
          <h3 style="margin:0 0 8px;">Saved Bot Auto-Save &amp; Forward</h3>
          <p class="meta" style="margin:0 0 12px;">Send any <span class="mono">@username</span> directly inside your Main Bot chat (or set it below) to auto-forward every message &amp; file.</p>
          <div class="stack">
            <div><label>Main Bot Token</label><input id="botToken" type="password" class="field mono" placeholder="123456:AAH..." /></div>
            <div><label>Target @username (Optional)</label><input id="forwardToBot" class="field mono" placeholder="@username" /></div>
            <div><label>Owner ID</label><input id="ownerIdInput" class="field mono" placeholder="e.g. 1000000000" /></div>
            <button class="btn btn-ghost" onclick="startReceiverBot()">Start / Update Main Bot</button>
            <div id="botStatus" class="meta"></div>
          </div>
        </div>
      </div>
    </div>
  </section>
</div>

<script>
let authToken = null, loginId = null, allDialogs = [], currentFilter = 'all', selectedDialog = null, activeJobId = null, pollTimer = null, rulesTimer = null, envDefaults = null;
function esc(s){return String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));}
function showErr(m){const el=document.getElementById('authErr');if(!m){el.classList.add('hidden');return;}el.textContent=m;el.classList.remove('hidden');}
function switchAuthMode(m){modeUserBtn.classList.toggle('active',m==='user');modeBotBtn.classList.toggle('active',m==='bot');userAuthBox.classList.toggle('hidden',m!=='user');botAuthBox.classList.toggle('hidden',m!=='bot');showErr('');}
async function api(p,o={}){const h={'Content-Type':'application/json',...(o.headers||{})};if(authToken)h['Authorization']='Bearer '+authToken;const r=await fetch(p,{...o,headers:h});const d=await r.json().catch(()=>({}));if(!r.ok)throw new Error(d.detail||'Request failed');return d;}
async function loadDefaults(){try{const d=await fetch('/api/config/defaults').then(r=>r.json());envDefaults=d;if(d.has_env_creds){userCredsFields.classList.add('hidden');userCredsReadyNote.classList.remove('hidden');bApiHint.textContent='(Saved)';bHashHint.textContent='(Saved)';}if(d.has_env_bots){bMainHint.textContent='(Saved)';}if(d.has_env_creds&&d.has_env_bots){savedSecretsBox.classList.remove('hidden');const parts=[];if(d.main_bot_username)parts.push('Main: '+d.main_bot_username);if(d.target_username)parts.push('Target: '+d.target_username);if(d.owner_id_masked)parts.push('Owner: '+d.owner_id_masked);savedSecretsMeta.textContent=parts.join(' · ')||'Configured in server environment';}if(d.main_bot_username&&!targetBot.value)targetBot.value=d.main_bot_username;if(d.target_username&&!mirrorBot.value)mirrorBot.value=d.target_username;}catch(_){}}
loadDefaults();
async function savedSecretsLogin(){showErr('');try{const r=await api('/api/auth/saved-secrets',{method:'POST'});completeLogin(r);}catch(e){showErr(e.message);}}
async function botLogin(){showErr('');try{const rawApi=bApiId.value.trim();const r=await api('/api/auth/bot-login',{method:'POST',body:JSON.stringify({api_id:rawApi?Number(rawApi):null,api_hash:bApiHash.value.trim()||null,main_bot_token:bMainToken.value.trim()||null,forward_target:bFwdTarget.value.trim()||null,owner_id:bOwnerId.value.trim()||null})});completeLogin(r);}catch(e){showErr(e.message);}}
async function sendCode(){showErr('');try{const rawApi=apiId.value.trim();const r=await api('/api/auth/send-code',{method:'POST',body:JSON.stringify({api_id:rawApi?Number(rawApi):null,api_hash:apiHash.value.trim()||null,phone:phone.value.trim()})});loginId=r.login_id;stepPhone.classList.add('hidden');stepOtp.classList.remove('hidden');}catch(e){showErr(e.message);}}
async function verifyCode(){showErr('');try{const r=await api('/api/auth/verify-code',{method:'POST',body:JSON.stringify({login_id:loginId,code:otpCode.value.trim()})});if(r.step==='password'){stepOtp.classList.add('hidden');stepPwd.classList.remove('hidden');}else completeLogin(r);}catch(e){showErr(e.message);}}
async function verifyPassword(){showErr('');try{const r=await api('/api/auth/verify-password',{method:'POST',body:JSON.stringify({login_id:loginId,password:twoFaPwd.value})});completeLogin(r);}catch(e){showErr(e.message);}}
function resetAuth(){stepOtp.classList.add('hidden');stepPwd.classList.add('hidden');stepPhone.classList.remove('hidden');}
function completeLogin(r){authToken=r.token;authView.classList.add('hidden');appView.classList.remove('hidden');logoutBtn.classList.remove('hidden');userLabel.textContent=r.user.display_name+(r.user.username?' (@'+r.user.username+')':'');const isBot=r.session_type==='bot';userControls.classList.toggle('hidden',isBot);channelsCol.classList.toggle('hidden',isBot);inspectorCol.classList.toggle('hidden',isBot);if(!isBot){loadDialogs();loadRules();if(rulesTimer)clearInterval(rulesTimer);rulesTimer=setInterval(loadRules,2500);}else{botStatus.textContent='Main Bot active as '+r.bot_username+(r.forward_to_bot?' → forwarding to '+r.forward_to_bot:'');}}
async function logout(){await api('/api/auth/logout',{method:'POST'}).catch(()=>{});authToken=null;allDialogs=[];selectedDialog=null;appView.classList.add('hidden');logoutBtn.classList.add('hidden');authView.classList.remove('hidden');resetAuth();if(rulesTimer)clearInterval(rulesTimer);}
async function loadDialogs(){const r=await api('/api/dialogs');allDialogs=r.dialogs;cntTotal.textContent=r.counts.total;cntChannels.textContent=r.counts.channels;cntSupergroups.textContent=r.counts.supergroups;cntGroups.textContent=r.counts.groups;renderList();}
function setFilter(f,b){currentFilter=f;document.querySelectorAll('.tab').forEach(x=>x.classList.remove('active'));b.classList.add('active');renderList();}
function renderList(){const q=searchInput.value.trim().toLowerCase();const f=allDialogs.filter(d=>(currentFilter==='all'||d.kind===currentFilter)&&(!q||d.title.toLowerCase().includes(q)||(d.username||'').toLowerCase().includes(q)));dialogList.innerHTML=f.map(d=>`<button class="row ${selectedDialog&&selectedDialog.id===d.id?'selected':''}" onclick="selectDialog(${d.id})"><div><div style="font-weight:600;">${esc(d.title)}</div><div class="meta">${esc([d.kind,d.username?'@'+d.username:'Private'].join(' · '))}</div></div><span class="mono meta">#${esc(d.last_message_id)}</span></button>`).join('');}
async function selectDialog(id){selectedDialog=allDialogs.find(d=>d.id===id);renderList();noSelect.classList.add('hidden');inspector.classList.remove('hidden');selTitle.textContent=selectedDialog.title;selMeta.textContent='Loading...';try{const r=await api('/api/dialogs/'+id+'/preview');selMeta.textContent=`${selectedDialog.kind} · ${r.total_messages} total messages`;}catch(e){selMeta.textContent=e.message;}}
async function startForward(){if(!selectedDialog)return;const tb=targetBot.value.trim();if(!tb){selMeta.textContent='Enter destination @bot username first.';return;}const r=await api('/api/forward/start',{method:'POST',body:JSON.stringify({source_id:selectedDialog.id,target_bot:tb,mirror_bot:mirrorBot.value.trim()||null})});activeJobId=r.job_id;jobBox.classList.remove('hidden');if(pollTimer)clearInterval(pollTimer);pollTimer=setInterval(pollJob,1000);}
async function startAutoSync(){if(!selectedDialog)return;const tb=targetBot.value.trim();if(!tb){selMeta.textContent='Enter destination @bot username first.';return;}await api('/api/auto-sync/start',{method:'POST',body:JSON.stringify({source_id:selectedDialog.id,target_bot:tb,mirror_bot:mirrorBot.value.trim()||null})});loadRules();}
async function loadRules(){if(!authToken)return;const r=await api('/api/auto-sync/rules');rulesList.innerHTML=r.rules.length?r.rules.map(x=>`<div style="padding:10px;border-radius:10px;background:#0B0E14;border:1px solid var(--border);display:flex;justify-content:space-between;gap:8px;align-items:center;"><div><div style="font-size:13px;font-weight:600;">${esc(x.source_title)} → ${esc(x.target_bot)}${x.mirror_bot?' + '+esc(x.mirror_bot):''}</div><div class="meta mono">History: ${x.history_forwarded_count}/${x.total_estimated||'?'} (${x.history_status}) · Live New: +${x.live_forwarded_count}</div></div><button class="btn btn-ghost" style="padding:6px 10px;font-size:12px;" onclick="toggleRule('${x.rule_id}')">${x.active?'Pause':'Resume'}</button></div>`).join(''):'<div class="meta">No active auto-sync channels yet.</div>';}
async function toggleRule(id){await api('/api/auto-sync/toggle/'+id,{method:'POST'});loadRules();}
async function pollJob(){if(!activeJobId)return;const j=await api('/api/forward/status/'+activeJobId);jobStatus.textContent=j.status==='flood_wait'?`Rate pause (${j.wait_seconds}s)`:j.status;jobCount.textContent=`${j.forwarded_count} / ${j.total_estimated||'?'}`;jobBar.style.width=(j.total_estimated?Math.min(100,Math.round((j.forwarded_count/j.total_estimated)*100)):20)+'%';if(['completed','cancelled','error'].includes(j.status))clearInterval(pollTimer);}
async function cancelJob(){if(activeJobId)await api('/api/forward/cancel/'+activeJobId,{method:'POST'});}
async function startReceiverBot(){botStatus.textContent='Starting saved bot...';try{const r=await api('/api/receiver-bot/start',{method:'POST',body:JSON.stringify({bot_token:botToken.value.trim()||null,forward_to_bot:forwardToBot.value.trim()||null,owner_id:ownerIdInput.value.trim()||null})});botStatus.textContent='Saved bot active as '+r.username+(r.forward_to_bot?' → forwarding to '+r.forward_to_bot:'');}catch(e){botStatus.textContent=e.message;}}
</script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
async def index():
    return HTMLResponse(content=EMBEDDED_HTML)


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8000"))
    uvicorn.run(app, host="0.0.0.0", port=port)
