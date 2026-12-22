import asyncio
import io
import logging
import os
import random
import re
from datetime import date

import aiosqlite
from aiohttp import web
from aiogram import BaseMiddleware, Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (BufferedInputFile, CallbackQuery, InlineKeyboardButton,
                           InlineKeyboardMarkup, Message)
from cryptography.fernet import Fernet
from dotenv import load_dotenv
from telethon import TelegramClient, events
from telethon.errors import (ChatAdminRequiredError, ChatWriteForbiddenError,
                             FloodWaitError, PhoneCodeExpiredError,
                             PhoneCodeInvalidError, SessionPasswordNeededError,
                             SlowModeWaitError, UserAlreadyParticipantError,
                             UserBannedInChannelError)
from telethon.sessions import StringSession
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.functions.messages import ImportChatInviteRequest
from telethon.tl.types import Channel, MessageEntityTextUrl

from translit import to_russian

load_dotenv()
logging.basicConfig(level=logging.INFO)
log = logging.getLogger("postbot")

BOT_TOKEN  = os.environ["BOT_TOKEN"]
API_ID     = int(os.environ["API_ID"])
API_HASH   = os.environ["API_HASH"]
FERNET     = Fernet(os.environ["FERNET_KEY"].encode())
REQUIRED   = os.getenv("REQUIRED_CHANNEL", "@o11abu")
DB         = os.getenv("DB_PATH", "bot.db")
ADMIN_ID   = int(os.getenv("ADMIN_ID", "0"))
DELAY      = 3            # forward/copy orasida soniya
TARGET_VIEWS = 100_000
PAGE       = 10
MAX_CHANNELS = 5          # bir foydalanuvchiga maksimal kanal soni

# ---------- Premium emoji ----------
PE_DEFAULTS = {"ok": "✅", "no": "❌", "user": "👤", "chan": "📢", "grp": "👥",
               "play": "▶️", "stop": "⏹", "bell": "🔕", "abc": "🔤", "stat": "📊",
               "lock": "🔐", "fire": "🔥", "list": "📋", "del": "🗑"}
PE_LABELS   = {"ok": "Muvaffaqiyat", "no": "Xato", "user": "Profil", "chan": "Kanal",
               "grp": "Guruhlar", "play": "Boshlash", "stop": "To'xtatish", "bell": "Mention",
               "abc": "Lotin→Kirill", "stat": "Holat", "lock": "Avto-obuna",
               "fire": "Sarlavha", "list": "Ro'yxat", "del": "O'chirish"}
EMOJI: dict[str, str] = {}


def pe(key: str) -> str:
    cid = EMOJI.get(key)
    fb  = PE_DEFAULTS[key]
    return f'<tg-emoji emoji-id="{cid}">{fb}</tg-emoji>' if cid else fb


def btn(text: str, data: str = None, key: str = None, url: str = None):
    kw  = {}
    cid = EMOJI.get(key) if key else None
    if cid:
        kw["icon_custom_emoji_id"] = cid
    elif key:
        text = f"{PE_DEFAULTS[key]} {text}"
    return InlineKeyboardButton(text=text, callback_data=data, url=url, **kw)


# ---------- DB ----------
async def db_init():
    async with aiosqlite.connect(DB) as db:
        await db.executescript("""
        CREATE TABLE IF NOT EXISTS users(
            id INTEGER PRIMARY KEY,
            session TEXT,
            running INTEGER DEFAULT 0,
            ignore_mentions INTEGER DEFAULT 0,
            autojoin INTEGER DEFAULT 1
        );
        CREATE TABLE IF NOT EXISTS channels(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER,
            channel_id TEXT,
            title TEXT,
            running INTEGER DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS sel(
            user_id INTEGER,
            channel_id TEXT,
            group_id INTEGER,
            PRIMARY KEY(user_id, channel_id, group_id)
        );
        CREATE TABLE IF NOT EXISTS emoji(key TEXT PRIMARY KEY, cid TEXT);
        CREATE TABLE IF NOT EXISTS sent(
            user_id INTEGER, post_id INTEGER, group_id INTEGER, day TEXT,
            PRIMARY KEY(user_id, post_id, group_id, day)
        );
        """)
        # Eski bazalar uchun migratsiya (users jadvalidagi channel ustunini e'tiborsiz qoldiring)
        try:
            await db.execute("ALTER TABLE users ADD COLUMN autojoin INTEGER DEFAULT 1")
        except Exception:
            pass
        await db.commit()


async def q(sql, args=(), one=False, commit=False):
    async with aiosqlite.connect(DB) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(sql, args)
        if commit:
            await db.commit()
            return None
        rows = await cur.fetchall()
        return (rows[0] if rows else None) if one else rows


async def get_user(uid):
    return await q("SELECT * FROM users WHERE id=?", (uid,), one=True)


async def set_user(uid, **fields):
    await q("INSERT OR IGNORE INTO users(id) VALUES(?)", (uid,), commit=True)
    for k, v in fields.items():
        await q(f"UPDATE users SET {k}=? WHERE id=?", (v, uid), commit=True)


# ---------- Kanal DB yordamchilari ----------
async def get_channels(uid: int):
    return await q("SELECT * FROM channels WHERE user_id=?", (uid,))


async def add_channel(uid: int, channel_id: str, title: str):
    await q("INSERT INTO channels(user_id, channel_id, title) VALUES(?,?,?)",
            (uid, channel_id, title), commit=True)


async def del_channel(uid: int, channel_id: str):
    await q("DELETE FROM channels WHERE user_id=? AND channel_id=?", (uid, channel_id), commit=True)
    await q("DELETE FROM sel WHERE user_id=? AND channel_id=?", (uid, channel_id), commit=True)
    await q("UPDATE channels SET running=0 WHERE user_id=? AND channel_id=?",
            (uid, channel_id), commit=True)


async def set_channel_running(uid: int, channel_id: str, val: int):
    await q("UPDATE channels SET running=? WHERE user_id=? AND channel_id=?",
            (val, uid, channel_id), commit=True)


# ---------- Telethon clients ----------
CLIENTS:    dict[int, TelegramClient] = {}
WORKERS:    dict[tuple, asyncio.Task] = {}   # (uid, channel_id) -> Task
GCACHE:     dict[int, list] = {}
LOGIN:      dict[int, dict] = {}
IGNORE:     dict[int, bool] = {}
AUTOJOIN:   dict[int, bool] = {}
SENT_IDS:   dict[tuple, set] = {}            # (uid, group_id) -> set of msg ids
JOINS:      dict[int, list] = {}
JOIN_DAILY_LIMIT = int(os.getenv("JOIN_DAILY_LIMIT", "15"))
INVITE_RE = re.compile(r"(?:t|telegram)\.me/(?:\+|joinchat/)([\w-]{10,})", re.I)
PUB_RE    = re.compile(r"(?:t|telegram)\.me/([A-Za-z]\w{3,})", re.I)
USER_RE   = re.compile(r"(?<![\w/])@([A-Za-z]\w{4,})")
SKIP_NAMES = {"joinchat", "addlist", "c", "s", "share", "proxy", "socks", "login"}

bot    = Bot(BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
router = Router()


def _blob(msg) -> str:
    parts = [msg.raw_text or ""]
    for ent, _ in (msg.get_entities_text() or []):
        if isinstance(ent, MessageEntityTextUrl):
            parts.append(ent.url)
    for row in (msg.buttons or []):
        for b in row:
            if getattr(b, "url", None):
                parts.append(b.url)
    return " ".join(parts)


def _joins_left(uid) -> int:
    today = date.today().isoformat()
    if JOINS.get(uid, [None])[0] != today:
        JOINS[uid] = [today, 0]
    return JOIN_DAILY_LIMIT - JOINS[uid][1]


async def join_targets(uid, client, msg):
    blob    = _blob(msg)
    targets = [("i", h) for h in INVITE_RE.findall(blob)]
    seen    = set()
    for n in PUB_RE.findall(blob) + USER_RE.findall(blob):
        if n.lower() in SKIP_NAMES or n.lower() in seen:
            continue
        seen.add(n.lower())
        targets.append(("u", n))
    for kind, val in targets[:5]:
        if _joins_left(uid) <= 0:
            break
        try:
            if kind == "i":
                await client(ImportChatInviteRequest(val))
            else:
                ent = await client.get_entity(val)
                if not isinstance(ent, Channel):
                    continue
                await client(JoinChannelRequest(ent))
            JOINS[uid][1] += 1
            await notify(uid, f"{pe('ok')} Avtomatik obuna bo'lindi: <code>{val}</code>")
        except UserAlreadyParticipantError:
            pass
        except FloodWaitError as e:
            await asyncio.sleep(min(e.seconds, 300))
            break
        except Exception as e:
            log.warning("autojoin %s: %s", val, e)
        await asyncio.sleep(random.uniform(4, 9))


async def autojoin_from_recent(uid, client, gid):
    if not AUTOJOIN.get(uid):
        return
    try:
        async for m in client.iter_messages(gid, limit=15):
            if m.out:
                continue
            if m.mentioned or getattr(m.sender, "bot", False):
                await join_targets(uid, client, m)
    except Exception as e:
        log.warning("recent: %s", e)


def attach_handlers(uid: int, client: TelegramClient):
    @client.on(events.NewMessage(incoming=True))
    async def on_msg(ev):
        if not ev.is_group:
            return
        m = ev.message
        try:
            ours = m.is_reply and m.reply_to_msg_id in SENT_IDS.get((uid, ev.chat_id), ())
            if AUTOJOIN.get(uid) and (m.mentioned or ours):
                await join_targets(uid, client, m)
            if IGNORE.get(uid) and m.mentioned:
                await client.send_read_acknowledge(ev.chat_id, clear_mentions=True)
        except Exception as e:
            log.warning("on_msg: %s", e)

    @client.on(events.MessageDeleted())
    async def on_deleted(ev):
        try:
            ids = SENT_IDS.get((uid, ev.chat_id))
            if not ev.chat_id or not ids:
                return
            hit = ids & set(ev.deleted_ids)
            if hit:
                ids -= hit
                await autojoin_from_recent(uid, client, ev.chat_id)
        except Exception as e:
            log.warning("on_deleted: %s", e)


async def get_client(uid: int) -> TelegramClient | None:
    if uid in CLIENTS and CLIENTS[uid].is_connected():
        return CLIENTS[uid]
    u = await get_user(uid)
    if not u or not u["session"]:
        return None
    sess   = FERNET.decrypt(u["session"].encode()).decode()
    client = TelegramClient(StringSession(sess), API_ID, API_HASH)
    await client.connect()
    if not await client.is_user_authorized():
        return None
    await client.get_dialogs()
    IGNORE[uid]   = bool(u["ignore_mentions"])
    AUTOJOIN[uid] = bool(u["autojoin"])
    attach_handlers(uid, client)
    CLIENTS[uid]  = client
    return client


async def load_groups(uid: int, refresh=False):
    if refresh or uid not in GCACHE:
        client      = await get_client(uid)
        GCACHE[uid] = [(d.id, d.title or str(d.id))
                       async for d in client.iter_dialogs() if d.is_group]
    return GCACHE[uid]


# ---------- Forward ----------


# ---------- Worker ----------
async def notify(uid, text):
    try:
        await bot.send_message(uid, text)
    except Exception:
        pass


COUNT: dict[tuple, list] = {}   # (uid, channel_id) -> [kun, bugungi son]


def _count(uid, channel_id, n=1):
    today = date.today().isoformat()
    key   = (uid, channel_id)
    if COUNT.get(key, [None])[0] != today:
        COUNT[key] = [today, 0]
    COUNT[key][1] += n
    return COUNT[key][1]


async def worker(uid: int, channel_id: str):
    """Bitta kanal uchun worker — 100k ko'rishgacha copy+send qiladi."""
    log.info("worker start uid=%s chan=%s", uid, channel_id)
    batch_ids: list[int] = []
    threshold  = 0
    rounds     = 0
    while True:
        u = await get_user(uid)
        if not u:
            return
        # Kanal hali ham running=1 ekanligini tekshirish
        chan_row = await q("SELECT * FROM channels WHERE user_id=? AND channel_id=?",
                           (uid, channel_id), one=True)
        if not chan_row or not chan_row["running"]:
            log.info("worker stop uid=%s chan=%s", uid, channel_id)
            return

        client = await get_client(uid)
        if client is None:
            await notify(uid, f"{pe('no')} Profil sessiyasi eskirgan. Profilni qayta ulang.")
            await set_channel_running(uid, channel_id, 0)
            return

        chan = int(channel_id)

        # 1) Postlarni yangilash
        try:
            if not batch_ids or rounds % 10 == 0:
                posts = [m async for m in client.iter_messages(chan)
                         if (m.message or m.media) and not m.action and m.views is not None]
                views = {m.id: m.views for m in posts}
                if not views or min(views.values()) >= TARGET_VIEWS:
                    await set_channel_running(uid, channel_id, 0)
                    await notify(uid, f"{pe('ok')} Kanal <code>{channel_id}</code> barcha postlar "
                                      f"{TARGET_VIEWS:,} ko'rishga yetdi. To'xtatildi.")
                    return
                lowest    = min(views.values())
                threshold = min((lowest // 100 + 1) * 100, TARGET_VIEWS)
                batch_ids = [i for i, v in views.items() if v < threshold]
            else:
                msgs      = await client.get_messages(chan, ids=batch_ids)
                batch_ids = [m.id for m in msgs
                             if m and m.views is not None and m.views < threshold]
        except Exception as e:
            await notify(uid, f"{pe('no')} Kanalni o'qib bo'lmadi: {e}")
            await asyncio.sleep(300)
            continue
        rounds += 1
        if not batch_ids:
            rounds = 0
            continue

        # 2) Shu kanalga tanlangan guruhlarga copy+send
        groups = [r["group_id"] for r in
                  await q("SELECT group_id FROM sel WHERE user_id=? AND channel_id=?",
                          (uid, channel_id))]
        if not groups:
            await asyncio.sleep(60)
            continue

        for pid in sorted(batch_ids):
            # Kanal hali ham running ekanligini tekshir
            chan_row = await q("SELECT running FROM channels WHERE user_id=? AND channel_id=?",
                               (uid, channel_id), one=True)
            if not chan_row or not chan_row["running"]:
                return
            for gid in groups:
                chan_row = await q("SELECT running FROM channels WHERE user_id=? AND channel_id=?",
                                   (uid, channel_id), one=True)
                if not chan_row or not chan_row["running"]:
                    return
                try:
                    res = await client.forward_messages(gid, pid, from_peer=chan)
                    sm  = res[0] if isinstance(res, list) else res
                    if sm:
                        SENT_IDS.setdefault((uid, gid), set()).add(sm.id)
                    _count(uid, channel_id)
                except FloodWaitError as e:
                    await asyncio.sleep(e.seconds + 1)
                except SlowModeWaitError:
                    pass
                except (ChatWriteForbiddenError, UserBannedInChannelError, ChatAdminRequiredError):
                    await autojoin_from_recent(uid, client, gid)
                except Exception as e:
                    log.warning("send %s->%s: %s", pid, gid, e)
                await asyncio.sleep(DELAY)


def start_worker(uid: int, channel_id: str):
    key = (uid, channel_id)
    t   = WORKERS.get(key)
    if t and not t.done():
        return
    WORKERS[key] = asyncio.create_task(worker(uid, channel_id))


# ---------- Majburiy obuna ----------
async def is_subscribed(uid: int) -> bool:
    try:
        m = await bot.get_chat_member(REQUIRED, uid)
        return m.status in ("member", "administrator", "creator")
    except Exception:
        return False


def sub_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [btn("Kanalga obuna bo'lish", url=f"https://t.me/{REQUIRED.lstrip('@')}", key="chan")],
        [btn("Tekshirish", "check_sub", key="ok")]])


class SubMiddleware(BaseMiddleware):
    async def __call__(self, handler, event, data):
        user = event.from_user
        if isinstance(event, CallbackQuery) and event.data == "check_sub":
            return await handler(event, data)
        if user and not await is_subscribed(user.id):
            text = f"{pe('lock')} Botdan foydalanish uchun avval kanalimizga obuna bo'ling:"
            if isinstance(event, CallbackQuery):
                await event.answer("Avval obuna bo'ling!", show_alert=True)
                await event.message.answer(text, reply_markup=sub_kb())
            else:
                await event.answer(text, reply_markup=sub_kb())
            return
        return await handler(event, data)


# ---------- Menyu ----------
async def main_kb(uid):
    u       = await get_user(uid)
    ign     = bool(u and u["ignore_mentions"])
    aj      = bool(u and u["autojoin"])
    chans   = await get_channels(uid)
    any_run = any(c["running"] for c in chans)
    extra   = [[InlineKeyboardButton(text="🎨 Emoji sozlash", callback_data="emoji")]] \
              if ADMIN_ID and uid == ADMIN_ID else []
    return InlineKeyboardMarkup(inline_keyboard=extra + [
        [btn("Profil ulash", "login", "user")],
        [btn(f"Kanal qo'shish ({len(chans)}/{MAX_CHANNELS})", "chan_add", "chan")],
        [btn("Kanallar ro'yxati", "chan_list", "list")],
        [btn("Guruhlarni sozlash", "chan_sel", "grp")],
        [btn("Hammasini to'xtatish" if any_run else "Hammasini boshlash",
             "toggle_all", "stop" if any_run else "play")],
        [btn("Mention e'tiborsiz: " + ("YOQIQ" if ign else "O'CHIQ"), "toggle_ign", "bell")],
        [btn("Avto-obuna: " + ("YOQIQ" if aj else "O'CHIQ"), "toggle_aj", "lock")],
        [btn("Lotin → Rus (Kirill)", "translit", "abc"), btn("Holat", "stat", "stat")],
    ])


async def show_menu(target, uid):
    chans = await get_channels(uid)
    lines = []
    for c in chans:
        st = "🟢" if c["running"] else "🔴"
        lines.append(f"  {st} {c['title']}")
    chan_info = "\n".join(lines) if lines else "  — kanal yo'q"
    text = (f"{pe('fire')} <b>Post tarqatuvchi bot</b>\n\n"
            f"<b>Kanallar:</b>\n{chan_info}\n\n"
            "1) Profilni ulang\n2) Kanal(lar) qo'shing\n"
            "3) Har kanal uchun guruhlarni belgilang\n4) «Boshlash» ni bosing")
    kb = await main_kb(uid)
    if isinstance(target, CallbackQuery):
        try:
            await target.message.edit_text(text, reply_markup=kb)
        except Exception:
            await target.message.answer(text, reply_markup=kb)
    else:
        await target.answer(text, reply_markup=kb)


# ---------- States ----------
class Login(StatesGroup):
    phone    = State()
    code     = State()
    password = State()


class ChanS(StatesGroup):
    link = State()


class Em(StatesGroup):
    wait = State()


class Tr(StatesGroup):
    text = State()


# ---------- Kanallar ro'yxati ----------
@router.callback_query(F.data == "chan_list")
async def chan_list(c: CallbackQuery):
    uid   = c.from_user.id
    chans = await get_channels(uid)
    if not chans:
        await c.answer("Hali kanal qo'shilmagan!", show_alert=True)
        return
    rows = []
    for ch in chans:
        st = "🟢" if ch["running"] else "🔴"
        rows.append([
            InlineKeyboardButton(
                text=f"{st} {ch['title'][:30]}",
                callback_data=f"ctl:{ch['channel_id']}"),
            InlineKeyboardButton(
                text="🗑", callback_data=f"cdel:{ch['channel_id']}"),
        ])
    rows.append([InlineKeyboardButton(text="⬅️ Menyu", callback_data="menu")])
    await c.message.edit_text(
        f"{pe('list')} <b>Kanallar</b> ({len(chans)}/{MAX_CHANNELS})\n"
        "Kanal nomiga bosing — boshlatish/to'xtatish\n🗑 — o'chirish",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))
    await c.answer()


@router.callback_query(F.data.startswith("ctl:"))
async def chan_toggle(c: CallbackQuery):
    uid        = c.from_user.id
    channel_id = c.data.split(":", 1)[1]
    chan_row   = await q("SELECT * FROM channels WHERE user_id=? AND channel_id=?",
                         (uid, channel_id), one=True)
    if not chan_row:
        await c.answer("Kanal topilmadi!", show_alert=True)
        return
    client = await get_client(uid)
    if client is None:
        await c.answer("Avval profilni ulang!", show_alert=True)
        return
    sel = await q("SELECT 1 FROM sel WHERE user_id=? AND channel_id=?",
                  (uid, channel_id), one=True)
    if not sel:
        await c.answer("Bu kanal uchun guruhlar tanlanmagan!", show_alert=True)
        return
    if chan_row["running"]:
        await set_channel_running(uid, channel_id, 0)
        await c.answer("To'xtatildi")
    else:
        await set_channel_running(uid, channel_id, 1)
        start_worker(uid, channel_id)
        await c.answer("Boshlandi!")
    await chan_list(c)


@router.callback_query(F.data.startswith("cdel:"))
async def chan_del(c: CallbackQuery):
    uid        = c.from_user.id
    channel_id = c.data.split(":", 1)[1]
    # Avval workerni to'xtatamiz
    await set_channel_running(uid, channel_id, 0)
    key = (uid, channel_id)
    t   = WORKERS.get(key)
    if t and not t.done():
        t.cancel()
    await del_channel(uid, channel_id)
    await c.answer("Kanal o'chirildi")
    await chan_list(c)


# ---------- Kanal qo'shish ----------
@router.callback_query(F.data == "chan_add")
async def chan_add_start(c: CallbackQuery, state: FSMContext):
    uid   = c.from_user.id
    chans = await get_channels(uid)
    if len(chans) >= MAX_CHANNELS:
        await c.answer(f"Maksimal {MAX_CHANNELS} ta kanal qo'sha olasiz!", show_alert=True)
        return
    if not await get_client(uid):
        await c.answer("Avval profilni ulang!", show_alert=True)
        return
    await state.set_state(ChanS.link)
    await c.message.answer(f"{pe('chan')} Kanal havolasi yoki @username ni yuboring:")
    await c.answer()


@router.message(ChanS.link)
async def chan_link(m: Message, state: FSMContext):
    uid    = m.from_user.id
    client = await get_client(uid)
    link   = (m.text or "").strip().replace("https://t.me/", "@").replace("t.me/", "@")
    try:
        ent = await client.get_entity(link)
    except Exception as e:
        await m.answer(f"{pe('no')} Kanal topilmadi: {e}")
        return
    if not isinstance(ent, Channel) or getattr(ent, "megagroup", False):
        await m.answer(f"{pe('no')} Bu kanal emas. Kanal username'ini to'g'ri yuboring.")
        return
    from telethon.utils import get_peer_id
    channel_id = str(get_peer_id(ent))
    title      = getattr(ent, "title", link)
    # Allaqachon qo'shilganmi?
    existing = await q("SELECT 1 FROM channels WHERE user_id=? AND channel_id=?",
                       (uid, channel_id), one=True)
    if existing:
        await m.answer(f"{pe('no')} Bu kanal allaqachon qo'shilgan!")
        await state.clear()
        return
    await add_channel(uid, channel_id, title)
    await state.clear()
    await m.answer(f"{pe('ok')} Kanal qo'shildi: <b>{title}</b>\n\n"
                   f"Endi bu kanal uchun guruhlarni belgilang.")
    await show_menu(m, uid)


# ---------- Guruhlarni belgilash (kanal tanlab) ----------
@router.callback_query(F.data == "chan_sel")
async def chan_sel_start(c: CallbackQuery):
    uid   = c.from_user.id
    chans = await get_channels(uid)
    if not chans:
        await c.answer("Avval kanal qo'shing!", show_alert=True)
        return
    rows = []
    for ch in chans:
        rows.append([InlineKeyboardButton(
            text=f"{pe('chan')} {ch['title'][:35]}",
            callback_data=f"gsel:{ch['channel_id']}")])
    rows.append([InlineKeyboardButton(text="⬅️ Menyu", callback_data="menu")])
    await c.message.edit_text(
        f"{pe('grp')} Qaysi kanal uchun guruhlarni sozlamoqchisiz?",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))
    await c.answer()


@router.callback_query(F.data.startswith("gsel:"))
async def gsel_chan(c: CallbackQuery):
    channel_id = c.data.split(":", 1)[1]
    await render_groups(c, 0, channel_id)


async def groups_markup(uid, page, channel_id):
    groups = await load_groups(uid)
    chosen = {r["group_id"] for r in
              await q("SELECT group_id FROM sel WHERE user_id=? AND channel_id=?",
                      (uid, channel_id))}
    pages  = max(1, (len(groups) + PAGE - 1) // PAGE)
    page   = max(0, min(page, pages - 1))
    rows   = []
    for gid, title in groups[page * PAGE:(page + 1) * PAGE]:
        mark = "✅" if gid in chosen else "⬜️"
        rows.append([InlineKeyboardButton(
            text=f"{mark} {title[:40]}",
            callback_data=f"gt:{channel_id}:{gid}:{page}")])
    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton(text="⬅️", callback_data=f"gp:{channel_id}:{page - 1}"))
    nav.append(InlineKeyboardButton(text=f"{page + 1}/{pages}", callback_data="noop"))
    if page < pages - 1:
        nav.append(InlineKeyboardButton(text="➡️", callback_data=f"gp:{channel_id}:{page + 1}"))
    rows.append(nav)
    rows.append([
        InlineKeyboardButton(text="Hammasini belgilash", callback_data=f"ga:{channel_id}:{page}"),
        InlineKeyboardButton(text="Tozalash",            callback_data=f"gc:{channel_id}:{page}"),
    ])
    rows.append([
        InlineKeyboardButton(text="🔄 Yangilash", callback_data=f"gr:{channel_id}"),
        InlineKeyboardButton(text="⬅️ Menyu",    callback_data="menu"),
    ])
    return InlineKeyboardMarkup(inline_keyboard=rows), len(chosen), len(groups)


async def render_groups(c: CallbackQuery, page, channel_id):
    uid = c.from_user.id
    if not await get_client(uid):
        await c.answer("Avval profilni ulang!", show_alert=True)
        return
    chan_row = await q("SELECT title FROM channels WHERE user_id=? AND channel_id=?",
                       (uid, channel_id), one=True)
    title    = chan_row["title"] if chan_row else channel_id
    kb, n, total = await groups_markup(uid, page, channel_id)
    text     = (f"{pe('grp')} <b>{title}</b> kanali uchun guruhlar\n"
                f"{n}/{total} belgilangan\nKerakli guruhlarni belgilang:")
    try:
        await c.message.edit_text(text, reply_markup=kb)
    except Exception:
        await c.message.answer(text, reply_markup=kb)
    await c.answer()


@router.callback_query(F.data.startswith("gp:"))
async def g_page(c: CallbackQuery):
    _, channel_id, page = c.data.split(":")
    await render_groups(c, int(page), channel_id)


@router.callback_query(F.data.startswith("gr:"))
async def g_refresh(c: CallbackQuery):
    channel_id = c.data.split(":", 1)[1]
    await load_groups(c.from_user.id, refresh=True)
    await render_groups(c, 0, channel_id)


@router.callback_query(F.data.startswith("gt:"))
async def g_toggle(c: CallbackQuery):
    parts      = c.data.split(":")
    channel_id = parts[1]
    gid        = int(parts[2])
    page       = int(parts[3])
    uid        = c.from_user.id
    if await q("SELECT 1 FROM sel WHERE user_id=? AND channel_id=? AND group_id=?",
               (uid, channel_id, gid), one=True):
        await q("DELETE FROM sel WHERE user_id=? AND channel_id=? AND group_id=?",
                (uid, channel_id, gid), commit=True)
    else:
        await q("INSERT OR IGNORE INTO sel VALUES(?,?,?)", (uid, channel_id, gid), commit=True)
    await render_groups(c, page, channel_id)


@router.callback_query(F.data.startswith("ga:"))
async def g_all(c: CallbackQuery):
    parts      = c.data.split(":")
    channel_id = parts[1]
    page       = int(parts[2])
    uid        = c.from_user.id
    for gid, _ in await load_groups(uid):
        await q("INSERT OR IGNORE INTO sel VALUES(?,?,?)", (uid, channel_id, gid), commit=True)
    await render_groups(c, page, channel_id)


@router.callback_query(F.data.startswith("gc:"))
async def g_clear(c: CallbackQuery):
    parts      = c.data.split(":")
    channel_id = parts[1]
    page       = int(parts[2])
    uid        = c.from_user.id
    await q("DELETE FROM sel WHERE user_id=? AND channel_id=?", (uid, channel_id), commit=True)
    await render_groups(c, page, channel_id)


@router.callback_query(F.data == "noop")
async def noop(c: CallbackQuery):
    await c.answer()


# ---------- Hammasini boshlash / to'xtatish ----------
@router.callback_query(F.data == "toggle_all")
async def toggle_all(c: CallbackQuery):
    uid   = c.from_user.id
    chans = await get_channels(uid)
    if not chans:
        await c.answer("Kanal yo'q!", show_alert=True)
        return
    client = await get_client(uid)
    if client is None:
        await c.answer("Avval profilni ulang!", show_alert=True)
        return
    any_run = any(ch["running"] for ch in chans)
    if any_run:
        # Hammasini to'xtatish
        for ch in chans:
            await set_channel_running(uid, ch["channel_id"], 0)
        await c.answer("Barchasi to'xtatildi")
    else:
        # Hammasini boshlash
        started = 0
        for ch in chans:
            sel = await q("SELECT 1 FROM sel WHERE user_id=? AND channel_id=?",
                          (uid, ch["channel_id"]), one=True)
            if not sel:
                continue
            await set_channel_running(uid, ch["channel_id"], 1)
            start_worker(uid, ch["channel_id"])
            started += 1
        if started == 0:
            await c.answer("Guruhlar tanlanmagan! Avval guruhlarni belgilang.", show_alert=True)
            return
        await c.answer(f"{started} ta kanal boshlandi!")
    await show_menu(c, uid)


# ---------- Mention, Avto-obuna, Holat ----------
@router.callback_query(F.data == "toggle_ign")
async def toggle_ign(c: CallbackQuery):
    uid = c.from_user.id
    u   = await get_user(uid)
    new = 0 if u["ignore_mentions"] else 1
    await set_user(uid, ignore_mentions=new)
    IGNORE[uid] = bool(new)
    await c.answer("Yoqildi" if new else "O'chirildi")
    await show_menu(c, uid)


@router.callback_query(F.data == "toggle_aj")
async def toggle_aj(c: CallbackQuery):
    uid = c.from_user.id
    u   = await get_user(uid)
    new = 0 if u["autojoin"] else 1
    await set_user(uid, autojoin=new)
    AUTOJOIN[uid] = bool(new)
    await c.answer("Yoqildi" if new else "O'chirildi")
    await show_menu(c, uid)


@router.callback_query(F.data == "stat")
async def stat(c: CallbackQuery):
    uid   = c.from_user.id
    chans = await get_channels(uid)
    u     = await get_user(uid)
    profil_st = "ulangan ✅" if u["session"] else "yo'q ❌"
    lines = [f"{pe('stat')} <b>Holat</b>",
             f"Profil: {profil_st}",
             f"Kanallar: {len(chans)}/{MAX_CHANNELS}", ""]
    today = date.today().isoformat()
    for ch in chans:
        st  = "🟢" if ch["running"] else "🔴"
        cnt = COUNT.get((uid, ch["channel_id"]), [None, 0])
        s   = cnt[1] if cnt[0] == today else 0
        n   = (await q("SELECT COUNT(*) n FROM sel WHERE user_id=? AND channel_id=?",
                        (uid, ch["channel_id"]), one=True))["n"]
        lines.append(f"{st} <b>{ch['title']}</b>")
        lines.append(f"  Guruhlar: {n} ta | Bugun: {s} ta yuborildi")
    await c.message.answer("\n".join(lines))
    await c.answer()


# ---------- Lotin → Rus ----------
@router.callback_query(F.data == "translit")
async def tr_start(c: CallbackQuery, state: FSMContext):
    await state.set_state(Tr.text)
    kb = InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="⬅️ Menyu", callback_data="menu")]])
    await c.message.answer(
        f"{pe('abc')} Ingliz (lotin) alifbosida matn yuboring — rus alifbosida yozib beraman.",
        reply_markup=kb)
    await c.answer()


@router.message(Tr.text)
async def tr_text(m: Message):
    if m.text:
        await m.answer(f"<code>{to_russian(m.text)}</code>")


# ---------- Emoji sozlash (faqat admin) ----------
def emoji_kb():
    rows, row = [], []
    for k, label in PE_LABELS.items():
        mark = "✔" if k in EMOJI else PE_DEFAULTS[k]
        row.append(InlineKeyboardButton(text=f"{mark} {label}", callback_data=f"em:{k}"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([InlineKeyboardButton(text="⬅️ Menyu", callback_data="menu")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


EM_TEXT = "🎨 <b>Premium emoji sozlash</b>\nO'rnini tanlang, so'ng premium emoji yuboring. ✔ — sozlangan."


@router.message(Command("emoji"))
async def emoji_cmd(m: Message, state: FSMContext):
    if not ADMIN_ID or m.from_user.id != ADMIN_ID:
        return
    await state.clear()
    await m.answer(EM_TEXT, reply_markup=emoji_kb())


@router.callback_query(F.data == "emoji")
async def emoji_open(c: CallbackQuery, state: FSMContext):
    if not ADMIN_ID or c.from_user.id != ADMIN_ID:
        return await c.answer()
    await state.clear()
    await c.message.edit_text(EM_TEXT, reply_markup=emoji_kb())
    await c.answer()


@router.callback_query(F.data.startswith("em:"))
async def emoji_pick(c: CallbackQuery, state: FSMContext):
    if not ADMIN_ID or c.from_user.id != ADMIN_ID:
        return await c.answer()
    key = c.data.split(":")[1]
    await state.set_state(Em.wait)
    await state.update_data(key=key)
    kb  = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="Oddiy emojiga qaytarish", callback_data=f"emx:{key}"),
        InlineKeyboardButton(text="⬅️ Orqaga",              callback_data="emoji")]])
    await c.message.edit_text(f"«{PE_LABELS[key]}» uchun premium emoji yuboring:", reply_markup=kb)
    await c.answer()


@router.callback_query(F.data.startswith("emx:"))
async def emoji_reset(c: CallbackQuery, state: FSMContext):
    if not ADMIN_ID or c.from_user.id != ADMIN_ID:
        return await c.answer()
    key = c.data.split(":")[1]
    EMOJI.pop(key, None)
    await q("DELETE FROM emoji WHERE key=?", (key,), commit=True)
    await state.clear()
    await c.message.edit_text(EM_TEXT, reply_markup=emoji_kb())
    await c.answer("Qaytarildi")


@router.message(Em.wait)
async def emoji_save(m: Message, state: FSMContext):
    if not ADMIN_ID or m.from_user.id != ADMIN_ID:
        return
    ents = [e for e in (m.entities or []) if e.type == "custom_emoji"]
    if not ents:
        return await m.answer("Premium emoji yuboring (oddiy emoji emas).")
    key        = (await state.get_data())["key"]
    cid        = ents[0].custom_emoji_id
    EMOJI[key] = cid
    await q("INSERT OR REPLACE INTO emoji VALUES(?,?)", (key, cid), commit=True)
    await state.clear()
    await m.answer(f"{pe(key)} Saqlandi.", reply_markup=emoji_kb())


# ---------- Start, menyu ----------
@router.message(CommandStart())
async def start(m: Message, state: FSMContext):
    await state.clear()
    await set_user(m.from_user.id)
    await show_menu(m, m.from_user.id)


@router.callback_query(F.data == "check_sub")
async def check_sub(c: CallbackQuery):
    if await is_subscribed(c.from_user.id):
        await set_user(c.from_user.id)
        await show_menu(c, c.from_user.id)
    else:
        await c.answer("Hali obuna bo'lmagansiz!", show_alert=True)


@router.callback_query(F.data == "menu")
async def menu(c: CallbackQuery, state: FSMContext):
    await state.clear()
    await show_menu(c, c.from_user.id)


# ---------- Profil ulash ----------
QR_KB = InlineKeyboardMarkup(inline_keyboard=[[
    InlineKeyboardButton(text="📷 QR orqali ulash", callback_data="login_qr")]])


@router.callback_query(F.data == "login")
async def login_start(c: CallbackQuery, state: FSMContext):
    await state.set_state(Login.phone)
    await c.message.answer(
        f"{pe('user')} Telefon raqamingizni xalqaro formatda yuboring "
        f"(masalan: <code>+998901234567</code>).\n\n"
        "⚠️ Kod kelganda <b>nuqta bilan</b> yozing: <code>1.2.3.4.5</code>\n\n"
        "Kod kelmasa, QR tugmasidan foydalaning 👇",
        reply_markup=QR_KB)
    await c.answer()


@router.message(Login.phone)
async def login_phone(m: Message, state: FSMContext):
    phone = re.sub(r"[^\d+]", "", m.text or "")
    if not phone.startswith("+"):
        phone = "+" + phone
    old = LOGIN.pop(m.from_user.id, None)
    if old:
        try:
            await old["client"].disconnect()
        except Exception:
            pass
    client = TelegramClient(StringSession(), API_ID, API_HASH)
    await client.connect()
    try:
        sent = await client.send_code_request(phone)
    except Exception as e:
        await m.answer(f"{pe('no')} Xato: {e}")
        await client.disconnect()
        return
    LOGIN[m.from_user.id] = {"client": client, "phone": phone, "hash": sent.phone_code_hash}
    await state.set_state(Login.code)
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📩 SMS bilan qayta yuborish", callback_data="resend_code")],
        [InlineKeyboardButton(text="📷 QR orqali ulash",          callback_data="login_qr")]])
    await m.answer(
        "📲 Kod yuborildi. Telegram ilovangizdagi «Telegram» rasmiy chatini tekshiring.\n\n"
        "Kodni nuqta bilan yozing: <code>1.2.3.4.5</code>", reply_markup=kb)


@router.callback_query(F.data == "login_qr")
async def login_qr(c: CallbackQuery, state: FSMContext):
    import qrcode
    uid = c.from_user.id
    await c.answer()
    old = LOGIN.pop(uid, None)
    if old:
        try:
            await old["client"].disconnect()
        except Exception:
            pass
    client = TelegramClient(StringSession(), API_ID, API_HASH)
    await client.connect()
    try:
        qr = await client.qr_login()
        for _ in range(5):
            buf = io.BytesIO()
            qrcode.make(qr.url).save(buf, format="PNG")
            await c.message.answer_photo(
                BufferedInputFile(buf.getvalue(), "qr.png"),
                caption="📷 Telegram → Sozlamalar → Qurilmalar → Qurilma ulash → QR skanerlang\n"
                        "⏳ 30 soniya ichida.")
            try:
                await qr.wait(30)
                break
            except asyncio.TimeoutError:
                await qr.recreate()
            except SessionPasswordNeededError:
                LOGIN[uid] = {"client": client, "phone": "", "hash": ""}
                await state.set_state(Login.password)
                await c.message.answer("🔑 Ikki bosqichli parolni kiriting:")
                return
        else:
            await client.disconnect()
            await c.message.answer(f"{pe('no')} QR skanerlanmadi. Qaytadan urinib ko'ring.")
            return
    except SessionPasswordNeededError:
        LOGIN[uid] = {"client": client, "phone": "", "hash": ""}
        await state.set_state(Login.password)
        await c.message.answer("🔑 Ikki bosqichli parolni kiriting:")
        return
    except Exception as e:
        await client.disconnect()
        await c.message.answer(f"{pe('no')} Xato: {e}")
        return
    await finish_login(c.message, state, client, uid)


@router.callback_query(F.data == "resend_code")
async def resend_code(c: CallbackQuery):
    d = LOGIN.get(c.from_user.id)
    if not d:
        return await c.answer("Avval telefon raqam yuboring", show_alert=True)
    try:
        sent    = await d["client"].send_code_request(d["phone"], force_sms=True)
        d["hash"] = sent.phone_code_hash
        await c.message.answer("📩 Kod SMS orqali qayta yuborildi.")
    except Exception as e:
        await c.message.answer(f"{pe('no')} Xato: {e}")
    await c.answer()


async def finish_login(m: Message, state: FSMContext, client, uid: int = None):
    uid = uid or m.from_user.id
    enc = FERNET.encrypt(client.session.save().encode()).decode()
    await set_user(uid, session=enc)
    if uid in CLIENTS:
        await CLIENTS[uid].disconnect()
    u             = await get_user(uid)
    IGNORE[uid]   = bool(u["ignore_mentions"])
    AUTOJOIN[uid] = bool(u["autojoin"])
    attach_handlers(uid, client)
    CLIENTS[uid] = client
    await client.get_dialogs()
    GCACHE.pop(uid, None)
    LOGIN.pop(uid, None)
    await state.clear()
    await m.answer(f"{pe('ok')} Profil ulandi!")
    await show_menu(m, uid)


@router.message(Login.code)
async def login_code(m: Message, state: FSMContext):
    d = LOGIN.get(m.from_user.id)
    if not d:
        await state.clear()
        return
    code = re.sub(r"\D", "", m.text or "")
    try:
        await d["client"].sign_in(d["phone"], code, phone_code_hash=d["hash"])
    except SessionPasswordNeededError:
        await state.set_state(Login.password)
        await m.answer("🔑 Ikki bosqichli parolni kiriting:")
        return
    except (PhoneCodeInvalidError, PhoneCodeExpiredError):
        await m.answer(f"{pe('no')} Kod noto'g'ri yoki eskirgan. Qaytadan /start.")
        await state.clear()
        return
    await finish_login(m, state, d["client"])


@router.message(Login.password)
async def login_pass(m: Message, state: FSMContext):
    d = LOGIN.get(m.from_user.id)
    try:
        await d["client"].sign_in(password=m.text)
    except Exception as e:
        await m.answer(f"{pe('no')} Parol xato: {e}")
        return
    try:
        await m.delete()
    except Exception:
        pass
    await finish_login(m, state, d["client"])


# ---------- Health server (Render uchun) ----------
async def health_server():
    app = web.Application()
    app.add_routes([web.get("/", lambda r: web.Response(text="ok"))])
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", int(os.getenv("PORT", "10000"))).start()


# ---------- Main ----------
async def main():
    await health_server()
    await db_init()
    for r in await q("SELECT key, cid FROM emoji"):
        EMOJI[r["key"]] = r["cid"]
    dp = Dispatcher(storage=MemoryStorage())
    router.message.outer_middleware(SubMiddleware())
    router.callback_query.outer_middleware(SubMiddleware())
    dp.include_router(router)
    # Restart bo'lganda faol workerlarni tiklash
    for ch in await q("SELECT user_id, channel_id FROM channels WHERE running=1"):
        start_worker(ch["user_id"], ch["channel_id"])
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
