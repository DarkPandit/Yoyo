import io
import os
import html
import base64
import re
import json
import time
import random
import asyncio
import datetime
import urllib.parse
from zoneinfo import ZoneInfo

import discord
from discord.ext import commands, tasks
import qrcode
# Use the shared database package when present. A standalone copy is included
# for deployments that upload only this bot.py file.
try:
    from database import db
except ModuleNotFoundError as exc:
    if exc.name not in ("database", "database.db"):
        raise
    import types as _types
    db = _types.ModuleType("embedded_store_database")
    db.__file__ = __file__
    _database_source = r'''"""SQLite persistence shared by the Discord bot and FastAPI dashboard."""
import os, sqlite3, json, threading
from contextlib import contextmanager
from pathlib import Path

DATA_DIR = Path(os.getenv("DATA_DIR", str(Path(__file__).resolve().parent / "data")))
DATA_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = Path(os.getenv("DATABASE_PATH", str(DATA_DIR / "shadow_store.db")))
_LOCK = threading.RLock()

SCHEMA = """
PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS users (
 discord_id TEXT PRIMARY KEY, username TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS customers (
 discord_id TEXT PRIMARY KEY REFERENCES users(discord_id), total_purchases INTEGER DEFAULT 0,
 total_spending REAL DEFAULT 0, feedback_count INTEGER DEFAULT 0
);
CREATE TABLE IF NOT EXISTS products (
 id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL UNIQUE, description TEXT DEFAULT '',
 price REAL DEFAULT 0, image TEXT DEFAULT '', category TEXT DEFAULT 'General',
 available INTEGER DEFAULT 1, stock INTEGER DEFAULT 0, sold INTEGER DEFAULT 0,
 updated_at TEXT DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS inventory (
 product_id INTEGER PRIMARY KEY REFERENCES products(id) ON DELETE CASCADE,
 available_stock INTEGER DEFAULT 0, sold_stock INTEGER DEFAULT 0
);
CREATE TABLE IF NOT EXISTS orders (
 id TEXT PRIMARY KEY, customer_id TEXT, product_id INTEGER, product_name TEXT NOT NULL,
 quantity INTEGER DEFAULT 1, amount REAL DEFAULT 0, currency TEXT DEFAULT 'INR',
 payment_status TEXT DEFAULT 'Verified', status TEXT DEFAULT 'Completed',
 assigned_staff TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP, delivered_at TEXT,
 source TEXT DEFAULT 'discord'
);
CREATE TABLE IF NOT EXISTS payments (
 id INTEGER PRIMARY KEY AUTOINCREMENT, order_id TEXT, amount REAL, method TEXT DEFAULT 'UPI',
 status TEXT DEFAULT 'Verified', reference TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS feedback (
 id INTEGER PRIMARY KEY AUTOINCREMENT, order_id TEXT UNIQUE, customer_id TEXT,
 rating INTEGER, comment TEXT DEFAULT '', created_at TEXT DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS vouches (
 id INTEGER PRIMARY KEY AUTOINCREMENT, order_id TEXT UNIQUE, customer_id TEXT,
 product_name TEXT, rating INTEGER, feedback TEXT DEFAULT '', channel_id TEXT,
 created_at TEXT DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS staff (
 discord_id TEXT PRIMARY KEY, username TEXT, active INTEGER DEFAULT 1
);
CREATE TABLE IF NOT EXISTS staff_logs (
 id INTEGER PRIMARY KEY AUTOINCREMENT, staff_id TEXT, action TEXT, details TEXT,
 created_at TEXT DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS tickets (
 channel_id TEXT PRIMARY KEY, owner_id TEXT, kind TEXT, claimed_by TEXT,
 closed INTEGER DEFAULT 0, state_json TEXT DEFAULT '{}', created_at TEXT DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS server_settings (
 key TEXT PRIMARY KEY, value TEXT
);
CREATE TABLE IF NOT EXISTS stock_history (
 id INTEGER PRIMARY KEY AUTOINCREMENT, product_id INTEGER, product_name TEXT,
 change_qty INTEGER, reason TEXT, actor_id TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS activity_logs (
 id INTEGER PRIMARY KEY AUTOINCREMENT, actor TEXT, action TEXT, details TEXT,
 created_at TEXT DEFAULT CURRENT_TIMESTAMP
);
"""

@contextmanager
def connect():
    with _LOCK:
        con = sqlite3.connect(DB_PATH, timeout=20)
        con.row_factory = sqlite3.Row
        con.execute("PRAGMA foreign_keys=ON")
        try:
            yield con
            con.commit()
        except Exception:
            con.rollback()
            raise
        finally:
            con.close()

def init_db():
    with connect() as con:
        con.executescript(SCHEMA)

def _user(con, discord_id, username=None):
    if discord_id is None: return
    uid = str(discord_id)
    con.execute("INSERT INTO users(discord_id,username) VALUES(?,?) ON CONFLICT(discord_id) DO UPDATE SET username=COALESCE(excluded.username,users.username)", (uid, username))

def sync_product(name, description="", price=0, image="", category="General", available=1, stock=None):
    init_db()
    with connect() as con:
        con.execute("""INSERT INTO products(name,description,price,image,category,available,stock)
        VALUES(?,?,?,?,?,?,?) ON CONFLICT(name) DO UPDATE SET description=excluded.description,
        image=excluded.image, available=excluded.available, updated_at=CURRENT_TIMESTAMP""",
        (name, description, float(price or 0), image or "", category, int(bool(available)), int(stock or 0)))
        row=con.execute("SELECT id,stock FROM products WHERE name=?", (name,)).fetchone()
        con.execute("INSERT OR IGNORE INTO inventory(product_id,available_stock,sold_stock) VALUES(?,?,0)", (row["id"], row["stock"]))

def remove_product(name):
    with connect() as con:
        con.execute("DELETE FROM products WHERE name=? COLLATE NOCASE", (name,))

def sync_sale(sale, order_id=None):
    init_db()
    uid=str(sale.get("customer",""))
    staff_id=str(sale.get("staff",""))
    product=str(sale.get("product","Unknown"))
    quantity=_quantity(sale.get("quantity"))
    with connect() as con:
        _user(con, uid); _user(con, staff_id)
        con.execute("INSERT OR IGNORE INTO customers(discord_id) VALUES(?)", (uid,))
        cur=con.execute("SELECT id FROM products WHERE name=? COLLATE NOCASE", (product,)).fetchone()
        product_id=cur["id"] if cur else None
        oid=str(order_id or f"SS-{int(sale.get('id',0)):06d}")
        existing = con.execute("SELECT 1 FROM orders WHERE id=?", (oid,)).fetchone()
        if existing:
            return oid
        con.execute("""INSERT OR IGNORE INTO orders(id,customer_id,product_id,product_name,quantity,amount,currency,
        payment_status,status,assigned_staff,delivered_at) VALUES(?,?,?,?,?,?,?,?,?,?,CURRENT_TIMESTAMP)""",
        (oid,uid,product_id,product,quantity,float(sale.get("amount",0)),str(sale.get("currency","INR")),
         "Verified","Completed",staff_id))
        con.execute("INSERT OR IGNORE INTO payments(order_id,amount,status) VALUES(?,?,?)",
                    (oid,float(sale.get("amount",0)),"Verified"))
        con.execute("""UPDATE customers SET total_purchases=(SELECT COUNT(*) FROM orders WHERE customer_id=? AND status='Completed'),
        total_spending=(SELECT COALESCE(SUM(amount),0) FROM orders WHERE customer_id=? AND status='Completed') WHERE discord_id=?""",
                    (uid,uid,uid))
        con.execute("INSERT INTO staff_logs(staff_id,action,details) VALUES(?,?,?)",
                    (staff_id,"order_completed",f"{oid} • {product} • {sale.get('paid','')}"))
        con.execute("INSERT INTO activity_logs(actor,action,details) VALUES(?,?,?)",
                    (staff_id,"sale_completed",f"{oid} • {product} • {sale.get('paid','')}"))
        if product_id:
            con.execute("UPDATE products SET sold=sold+?, stock=MAX(0,stock-?) WHERE id=?", (quantity,quantity,product_id))
            con.execute("UPDATE inventory SET available_stock=MAX(0,available_stock-?), sold_stock=sold_stock+? WHERE product_id=?",
                        (quantity,quantity,product_id))
            con.execute("INSERT INTO stock_history(product_id,product_name,change_qty,reason,actor_id) VALUES(?,?,?,?,?)",
                        (product_id,product,-quantity,"Order completed",staff_id))
        con.execute("INSERT OR IGNORE INTO vouches(order_id,customer_id,product_name,rating,feedback) VALUES(?,?,?,?,?)",
                    (oid,uid,product,int(sale["rating"]) if sale.get("rating") else None,"Verified purchase"))
        if sale.get("rating"):
            con.execute("INSERT OR IGNORE INTO feedback(order_id,customer_id,rating) VALUES(?,?,?)",
                        (oid,uid,int(sale["rating"])))
        return oid

def record_rating(order_id, customer_id, rating):
    init_db()
    with connect() as con:
        con.execute("INSERT INTO feedback(order_id,customer_id,rating) VALUES(?,?,?) ON CONFLICT(order_id) DO UPDATE SET rating=excluded.rating",
                    (str(order_id),str(customer_id),int(rating)))
        con.execute("UPDATE vouches SET rating=? WHERE order_id=?",(int(rating),str(order_id)))
        con.execute("UPDATE customers SET feedback_count=(SELECT COUNT(*) FROM feedback WHERE customer_id=?) WHERE discord_id=?",
                    (str(customer_id),str(customer_id)))

def _quantity(value):
    import re
    m=re.search(r"\d+", str(value or "1"))
    return max(1,int(m.group())) if m else 1

def dashboard_summary():
    init_db()
    with connect() as con:
        def scalar(sql): return con.execute(sql).fetchone()[0]
        return {
          "revenue": scalar("SELECT COALESCE(SUM(amount),0) FROM orders WHERE status='Completed'"),
          "completed_orders": scalar("SELECT COUNT(*) FROM orders WHERE status='Completed'"),
          "pending_orders": scalar("SELECT COUNT(*) FROM orders WHERE status NOT IN ('Completed','Cancelled','Refunded')"),
          "products": scalar("SELECT COUNT(*) FROM products"),
          "customers": scalar("SELECT COUNT(*) FROM customers"),
          "low_stock": scalar("SELECT COUNT(*) FROM products WHERE stock<=3 AND available=1"),
          "recent_orders": [dict(r) for r in con.execute("SELECT * FROM orders ORDER BY created_at DESC LIMIT 8")],
          "top_products": [dict(r) for r in con.execute("SELECT product_name,COUNT(*) orders,SUM(amount) revenue FROM orders WHERE status='Completed' GROUP BY product_name ORDER BY orders DESC LIMIT 5")]
        }
'''
    exec(compile(_database_source, "<embedded_store_database>", "exec"), db.__dict__)
    del _database_source
from dotenv import load_dotenv

load_dotenv()
TOKEN = os.getenv("DISCORD_TOKEN")
PREFIX = "!"
# On Railway, attach a Volume and set DATA_DIR to its mount path (e.g. /data)
# so config.json survives redeploys/restarts.
DATA_DIR = os.getenv("DATA_DIR", ".")
os.makedirs(DATA_DIR, exist_ok=True)
CONFIG_FILE = os.path.join(DATA_DIR, "config.json")

# ----------------------------------------------------------------------------
# Simple JSON config (single server bot)
# ----------------------------------------------------------------------------
DEFAULT_CONFIG = {
    "restock_channel": None,
    "welcome_channel": None,
    "verify_role": None,
    "staff_role": None,
    "ticket_category": None,
    "vouch_channel": None,
    "deal_channel": None,    # public "deal complete" embeds
    "store_panel": {"channel": None, "message": None},
    "upi_ids": [],
    "images": {},  # product name (lowercase) -> image url
    "transcript_channel": None,  # ticket transcripts are posted here before a ticket is deleted
    "customer_role": None,     # given after the customer confirms delivery
    "showcase_channel": None,  # last channel used by the Showcase button
    "catalog": {},             # product name (lowercase) -> {name, price} - used by the ticket scanner
    "products": {},            # customer menu: name (lowercase) -> {name, emoji, lines, image}
    "catalog_panels": [],      # posted !cataloghere messages [{channel, message}]
}


def load_config():
    if os.path.exists(CONFIG_FILE):
        with open(CONFIG_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        for k, v in DEFAULT_CONFIG.items():
            data.setdefault(k, v)
        return data
    return json.loads(json.dumps(DEFAULT_CONFIG))


def save_config():
    with open(CONFIG_FILE, "w", encoding="utf-8") as f:
        json.dump(cfg, f, indent=2)


cfg = load_config()


def refresh_runtime_config():
    """Pick up dashboard edits while keeping the legacy JSON configuration format."""
    try:
        latest = load_config()
        cfg.clear()
        cfg.update(latest)
    except Exception as config_error:
        print(f"Config refresh warning: {config_error!r}")

# Ticket state (owner, product, claimed by, closed, done-flow stage ...) lives in its own file
TICKETS_FILE = os.path.join(DATA_DIR, "tickets.json")


def load_tickets():
    if os.path.exists(TICKETS_FILE):
        with open(TICKETS_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    return {}


def save_tickets():
    with open(TICKETS_FILE, "w", encoding="utf-8") as f:
        json.dump(tickets, f, indent=2)


tickets = load_tickets()  # str(channel id) -> state dict

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
BANNER_PATH = os.path.join(BASE_DIR, "assets", "banner.png")
PURPLE = discord.Color.from_rgb(123, 47, 247)
LOGO_FILE = os.path.join(DATA_DIR, "logo.png")          # saved by !setlogo
ASSET_LOGO = os.path.join(BASE_DIR, "assets", "logo.png")  # or just drop a file here


def find_logo():
    for p in (LOGO_FILE, ASSET_LOGO):
        if os.path.exists(p):
            return p
    return None


# ----------------------------------------------------------------------------
# Sales + giveaway storage
# ----------------------------------------------------------------------------
SALES_FILE = os.path.join(DATA_DIR, "sales.json")
GIVEAWAYS_FILE = os.path.join(DATA_DIR, "giveaways.json")
TZ = ZoneInfo(os.getenv("TIMEZONE", "Asia/Kolkata"))   # used for Today / This week / This month
DEFAULT_CURRENCY = "₹"                                  # used when staff type an amount with no symbol
STORE_NAME = "Shadow Store"


def load_json(path, default):
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    return default


def save_json(path, data):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)


sales = load_json(SALES_FILE, [])          # list of sale dicts
giveaways = load_json(GIVEAWAYS_FILE, {})  # str(message id) -> giveaway dict

# ----------------------------------------------------------------------------
# Bot setup
# ----------------------------------------------------------------------------
intents = discord.Intents.default()
intents.members = True           # needed for welcome
intents.message_content = True   # needed for ! commands


class StoreBot(commands.Bot):
    async def setup_hook(self):
        db.init_db()
        # Mirror existing JSON catalog into the shared dashboard database.
        for _key, _product in cfg.get('products', {}).items():
            try:
                db.sync_product(_product.get('name', _key), '\n'.join(_product.get('lines', [])), 0, _product.get('image', ''))
            except Exception as _e:
                print(f'Database product sync warning: {_e!r}')
        # Persistent views: buttons keep working after a restart
        self.add_view(TicketPanelView())
        self.add_view(TicketControlView())
        self.add_view(DeleteTicketView())
        self.add_view(ConfirmDeliveryView())
        self.add_view(PaymentFlowView())
        self.add_view(RatingView())
        self.add_view(VerifyView())
        self.add_view(GiveawayView())
        self.add_view(ProductPanelView())
        self.add_view(CatalogView())
        giveaway_loop.start()


bot = StoreBot(command_prefix=PREFIX, intents=intents, help_command=None)

URL_PREFIXES = ("http://", "https://")


async def extract_image(ctx, args: list):
    """Find an image for restock/showcase.
    1) an attached image (re-uploaded by the bot so it never expires), or
    2) an image link as the LAST argument (removed from args).
    Returns (image_url_for_embed, discord.File or None)."""
    for att in ctx.message.attachments:
        if att.content_type and att.content_type.startswith("image/"):
            data = await att.read()
            ext = os.path.splitext(att.filename)[1] or ".png"
            filename = f"image{ext}"
            return f"attachment://{filename}", discord.File(io.BytesIO(data), filename=filename)
    if args and args[-1].lower().startswith(URL_PREFIXES):
        return args.pop(), None
    return None, None


def is_staff(member: discord.Member) -> bool:
    if member.guild_permissions.manage_channels:
        return True
    role_id = cfg.get("staff_role")
    return bool(role_id and any(r.id == role_id for r in member.roles))


# ----------------------------------------------------------------------------
# TICKETS
# ----------------------------------------------------------------------------
def get_state(channel):
    """Return the saved state of a ticket channel (None if it is not a ticket)."""
    st = tickets.get(str(channel.id))
    if st is None and channel.topic and channel.topic.startswith("ticket:"):
        try:  # old tickets made before this update only have the owner in the topic
            owner = int(channel.topic.split(":")[1])
        except ValueError:
            return None
        st = {"owner": owner, "kind": "buy" if channel.name.startswith("buy") else "support",
              "claimed_by": None, "closed": False, "members": [], "stage": None}
        tickets[str(channel.id)] = st
        save_tickets()
    return st


def find_open_ticket(guild: discord.Guild, user_id: int):
    for ch_id, st in list(tickets.items()):
        if st.get("owner") == user_id and not st.get("closed"):
            ch = guild.get_channel(int(ch_id))
            if ch:
                return ch
    for ch in guild.text_channels:  # old tickets (topic only)
        if ch.topic == f"ticket:{user_id}" and str(ch.id) not in tickets:
            return ch
    return None


def ticket_embed(state: dict) -> discord.Embed:
    is_buy = state["kind"] == "buy"
    embed = discord.Embed(
        title="🛒 Purchase Ticket" if is_buy else "🎧 Support Ticket",
        description=f"Hello <@{state['owner']}>! Our team will be with you shortly.",
        color=PURPLE,
    )
    if is_buy:
        embed.add_field(name="📦 Product Name", value=state.get("product") or "—", inline=True)
        embed.add_field(name="🔢 Quantity/Month", value=state.get("quantity") or "—", inline=True)
    else:
        embed.add_field(name="🛠️ Support Needed", value=state.get("issue") or "—", inline=False)
    embed.add_field(name="Status", value="🔒 Closed" if state.get("closed") else "🟢 Open", inline=True)
    claimed = state.get("claimed_by")
    embed.add_field(name="Claimed By", value=f"<@{claimed}>" if claimed else "Nobody yet", inline=True)
    embed.set_footer(text="Shadow Store • Shop • Get • Support")
    return embed


async def set_ticket_lock(channel: discord.TextChannel, state: dict, locked: bool):
    """Closing = people can still read, but nobody except staff can write. Opening undoes it."""
    ids = [state["owner"]] + list(state.get("members", []))
    for uid in ids:
        member = channel.guild.get_member(uid)
        if not member:
            continue
        await channel.set_permissions(
            member,
            overwrite=discord.PermissionOverwrite(
                view_channel=True, read_message_history=True,
                send_messages=not locked, attach_files=not locked,
            ),
        )


async def create_ticket(interaction: discord.Interaction, kind: str, details: dict):
    guild = interaction.guild
    user = interaction.user

    existing = find_open_ticket(guild, user.id)
    if existing:
        return await interaction.response.send_message(
            f"You already have an open ticket: {existing.mention}", ephemeral=True
        )

    await interaction.response.defer(ephemeral=True)

    overwrites = {
        guild.default_role: discord.PermissionOverwrite(view_channel=False),
        user: discord.PermissionOverwrite(
            view_channel=True, send_messages=True,
            attach_files=True, read_message_history=True,
        ),
        guild.me: discord.PermissionOverwrite(
            view_channel=True, send_messages=True, manage_channels=True,
            embed_links=True, read_message_history=True,
        ),
    }
    staff_role = guild.get_role(cfg["staff_role"]) if cfg.get("staff_role") else None
    if staff_role:
        overwrites[staff_role] = discord.PermissionOverwrite(
            view_channel=True, send_messages=True,
            attach_files=True, read_message_history=True,
        )

    category = guild.get_channel(cfg["ticket_category"]) if cfg.get("ticket_category") else None
    if not isinstance(category, discord.CategoryChannel):
        category = None

    channel = await guild.create_text_channel(
        name=f"{kind}-{user.name}"[:90],
        category=category,
        overwrites=overwrites,
        topic=f"ticket:{user.id}",
    )

    state = {
        "owner": user.id, "kind": kind, "claimed_by": None, "closed": False,
        "members": [], "stage": None, **details,
    }
    tickets[str(channel.id)] = state
    save_tickets()

    mention = staff_role.mention if staff_role else ""
    await channel.send(
        content=f"{user.mention} {mention}".strip(),
        embed=ticket_embed(state),
        view=TicketControlView(),
    )
    await interaction.followup.send(f"Your ticket has been created: {channel.mention}", ephemeral=True)


class BuyModal(discord.ui.Modal, title="🛒 Purchase Details"):
    product = discord.ui.TextInput(label="Product Name", placeholder="Which product do you want?", max_length=100)
    quantity = discord.ui.TextInput(label="Quantity/Month", placeholder="e.g. 1 / 3 months", max_length=50)

    async def on_submit(self, interaction: discord.Interaction):
        await create_ticket(interaction, "buy", {
            "product": self.product.value.strip(),
            "quantity": self.quantity.value.strip(),
        })


class SupportModal(discord.ui.Modal, title="🎧 Support Details"):
    issue = discord.ui.TextInput(
        label="What Kind Of Support You Need",
        style=discord.TextStyle.paragraph,
        placeholder="Describe your problem...",
        max_length=1000,
    )

    async def on_submit(self, interaction: discord.Interaction):
        await create_ticket(interaction, "support", {"issue": self.issue.value.strip()})


class TicketPanelView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="Purchase", emoji="🛒", style=discord.ButtonStyle.primary, custom_id="ticket:buy")
    async def buy(self, interaction: discord.Interaction, button: discord.ui.Button):
        existing = find_open_ticket(interaction.guild, interaction.user.id)
        if existing:
            return await interaction.response.send_message(
                f"You already have an open ticket: {existing.mention}", ephemeral=True
            )
        await interaction.response.send_modal(BuyModal())

    @discord.ui.button(label="Support", emoji="🎧", style=discord.ButtonStyle.secondary, custom_id="ticket:support")
    async def support(self, interaction: discord.Interaction, button: discord.ui.Button):
        existing = find_open_ticket(interaction.guild, interaction.user.id)
        if existing:
            return await interaction.response.send_message(
                f"You already have an open ticket: {existing.mention}", ephemeral=True
            )
        await interaction.response.send_modal(SupportModal())


class AddMemberSelect(discord.ui.View):
    """Ephemeral user picker shown to staff after pressing 'Add Member'."""

    def __init__(self, channel: discord.TextChannel):
        super().__init__(timeout=120)
        self.channel = channel

    @discord.ui.select(cls=discord.ui.UserSelect, placeholder="Select member(s) to add", min_values=1, max_values=5)
    async def pick(self, interaction: discord.Interaction, select: discord.ui.UserSelect):
        state = get_state(self.channel)
        added = []
        for user in select.values:
            if user.bot:
                continue
            await self.channel.set_permissions(
                user,
                overwrite=discord.PermissionOverwrite(
                    view_channel=True, send_messages=not state.get("closed", False),
                    attach_files=True, read_message_history=True,
                ),
            )
            if user.id not in state["members"] and user.id != state["owner"]:
                state["members"].append(user.id)
            added.append(user.mention)
        save_tickets()
        await interaction.response.edit_message(content="✅ Done.", view=None)
        if added:
            await self.channel.send(f"➕ {', '.join(added)} added to the ticket by {interaction.user.mention}.")


class TicketControlView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="Close", emoji="🔒", style=discord.ButtonStyle.danger, custom_id="ticket:close", row=0)
    async def close(self, interaction: discord.Interaction, button: discord.ui.Button):
        channel = interaction.channel
        state = get_state(channel)
        if not state:
            return await interaction.response.send_message("This is not a ticket channel.", ephemeral=True)
        if not (interaction.user.id == state["owner"] or is_staff(interaction.user)):
            return await interaction.response.send_message(
                "Only the ticket owner or staff can close this ticket.", ephemeral=True
            )
        if state.get("closed"):
            return await interaction.response.send_message("This ticket is already closed.", ephemeral=True)

        state["closed"] = True
        save_tickets()
        await interaction.response.defer()
        await set_ticket_lock(channel, state, locked=True)
        await interaction.message.edit(embed=ticket_embed(state))
        embed = discord.Embed(
            title="🔒 Ticket Closed",
            description=f"Closed by {interaction.user.mention}.\nStaff can re-open it with **Open Ticket** or remove it with **Delete Ticket**.",
            color=discord.Color.red(),
        )
        await channel.send(embed=embed, view=DeleteTicketView())

    @discord.ui.button(label="Open Ticket", emoji="🔓", style=discord.ButtonStyle.success, custom_id="ticket:open", row=0)
    async def reopen(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not is_staff(interaction.user):
            return await interaction.response.send_message("Only staff can use this button.", ephemeral=True)
        channel = interaction.channel
        state = get_state(channel)
        if not state:
            return await interaction.response.send_message("This is not a ticket channel.", ephemeral=True)
        if not state.get("closed"):
            return await interaction.response.send_message("This ticket is already open.", ephemeral=True)

        state["closed"] = False
        save_tickets()
        await interaction.response.defer()
        await set_ticket_lock(channel, state, locked=False)
        await interaction.message.edit(embed=ticket_embed(state))
        await channel.send(f"🔓 Ticket re-opened by {interaction.user.mention}. <@{state['owner']}>")

    @discord.ui.button(label="Claim Ticket", emoji="🙋", style=discord.ButtonStyle.primary, custom_id="ticket:claim", row=1)
    async def claim(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not is_staff(interaction.user):
            return await interaction.response.send_message("Only staff can claim tickets.", ephemeral=True)
        state = get_state(interaction.channel)
        if not state:
            return await interaction.response.send_message("This is not a ticket channel.", ephemeral=True)
        current = state.get("claimed_by")
        if current and current != interaction.user.id:
            return await interaction.response.send_message(
                f"This ticket is already claimed by <@{current}>.", ephemeral=True
            )
        if current == interaction.user.id:  # pressing again un-claims
            state["claimed_by"] = None
            save_tickets()
            await interaction.response.edit_message(embed=ticket_embed(state))
            return await interaction.followup.send(f"{interaction.user.mention} un-claimed this ticket.")
        state["claimed_by"] = interaction.user.id
        save_tickets()
        await interaction.response.edit_message(embed=ticket_embed(state))
        await interaction.followup.send(f"🙋 This ticket has been claimed by {interaction.user.mention}.")

    @discord.ui.button(label="Add Member", emoji="➕", style=discord.ButtonStyle.secondary, custom_id="ticket:addmember", row=1)
    async def add_member(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not is_staff(interaction.user):
            return await interaction.response.send_message("Only staff can add members.", ephemeral=True)
        if not get_state(interaction.channel):
            return await interaction.response.send_message("This is not a ticket channel.", ephemeral=True)
        await interaction.response.send_message(
            "Who do you want to add to this ticket?", view=AddMemberSelect(interaction.channel), ephemeral=True
        )


class DeleteTicketView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="Delete Ticket", emoji="🗑️", style=discord.ButtonStyle.danger, custom_id="ticket:delete")
    async def delete(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not is_staff(interaction.user):
            return await interaction.response.send_message("Only staff can delete tickets.", ephemeral=True)
        channel = interaction.channel
        state = get_state(channel) or {}
        await interaction.response.send_message("🗑️ Saving the transcript, then deleting this ticket in 5 seconds...")
        async with channel.typing():
            saved = await save_transcript(channel, state, interaction.user)
        if not saved:
            return await channel.send("❌ I couldn't save the transcript, so I did **not** delete this ticket. "
                                      "Check that I can send files in the transcript channel, then try again.")
        await asyncio.sleep(5)
        tickets.pop(str(channel.id), None)
        save_tickets()
        await channel.delete(reason=f"Ticket deleted by {interaction.user}")


# ----------------------------------------------------------------------------
# "@bot done" FLOW  (staff -> customer confirm -> vouch -> rating)
# ----------------------------------------------------------------------------
def clean(text: str) -> str:
    return text.replace("`", "'").strip()


class ConfirmDeliveryView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    async def _check(self, interaction: discord.Interaction):
        state = get_state(interaction.channel)
        if not state or state.get("stage") != "awaiting_confirm":
            await interaction.response.send_message("This confirmation is no longer active.", ephemeral=True)
            return None
        if interaction.user.id != state["owner"]:
            await interaction.response.send_message("Only the customer can answer this.", ephemeral=True)
            return None
        return state

    @discord.ui.button(label="Yes, I got it", emoji="✅", style=discord.ButtonStyle.success, custom_id="done:yes")
    async def yes(self, interaction: discord.Interaction, button: discord.ui.Button):
        state = await self._check(interaction)
        if not state:
            return
        for child in self.children:
            child.disabled = True
        await interaction.response.edit_message(view=self)

        try:  # record the sale, post the public "deal complete" embed, refresh the store panel
            await complete_sale(interaction.guild, state)
        except Exception as e:
            print(f"complete_sale error: {e!r}")

        try:  # give the customer role
            await give_customer_role(interaction.channel, interaction.user, state)
        except Exception as e:
            print(f"customer role error: {e!r}")

        state["stage"] = "awaiting_rating"
        save_tickets()
        await interaction.channel.send("🎉 Delivery confirmed! A verified purchase vouch has been posted automatically.")
        await send_rating_request(interaction.channel, state)

    @discord.ui.button(label="No, I didn't get it", emoji="❌", style=discord.ButtonStyle.danger, custom_id="done:no")
    async def no(self, interaction: discord.Interaction, button: discord.ui.Button):
        state = await self._check(interaction)
        if not state:
            return
        for child in self.children:
            child.disabled = True
        await interaction.response.edit_message(view=self)
        state["stage"] = None
        save_tickets()
        staff_role = interaction.guild.get_role(cfg["staff_role"]) if cfg.get("staff_role") else None
        ping = f"<@{state['done_by']}>" if state.get("done_by") else (staff_role.mention if staff_role else "Staff")
        await interaction.channel.send(
            f"😕 {ping} the customer says they did **not** get their product.\n"
            f"Please check it and use **@{bot.user.name} done** again once it is delivered."
        )


class RatingView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    async def _rate(self, interaction: discord.Interaction, stars: int):
        state = get_state(interaction.channel)
        if not state or state.get("stage") != "awaiting_rating":
            return await interaction.response.send_message("This rating is no longer active.", ephemeral=True)
        if interaction.user.id != state["owner"]:
            return await interaction.response.send_message("Only the customer can rate.", ephemeral=True)
        state["stage"] = "rated"
        state["rating"] = stars
        save_tickets()
        for child in self.children:
            child.disabled = True
        await interaction.response.edit_message(view=self)
        try:
            for sale in sales:
                if sale["id"] == state.get("sale_id"):
                    sale["rating"] = stars
                    save_json(SALES_FILE, sales)
                    if sale.get("order_id"):
                        db.record_rating(sale["order_id"], state["owner"], stars)
                    break
            await update_store_panel()
        except Exception as e:
            print(f"rating panel error: {e!r}")
        await interaction.channel.send(f"{'⭐' * stars} Thank you for rating us **{stars}/5**, {interaction.user.mention}! 💜")

    @discord.ui.button(label="1", emoji="⭐", style=discord.ButtonStyle.secondary, custom_id="rate:1")
    async def r1(self, interaction, button):
        await self._rate(interaction, 1)

    @discord.ui.button(label="2", emoji="⭐", style=discord.ButtonStyle.secondary, custom_id="rate:2")
    async def r2(self, interaction, button):
        await self._rate(interaction, 2)

    @discord.ui.button(label="3", emoji="⭐", style=discord.ButtonStyle.secondary, custom_id="rate:3")
    async def r3(self, interaction, button):
        await self._rate(interaction, 3)

    @discord.ui.button(label="4", emoji="⭐", style=discord.ButtonStyle.secondary, custom_id="rate:4")
    async def r4(self, interaction, button):
        await self._rate(interaction, 4)

    @discord.ui.button(label="5", emoji="⭐", style=discord.ButtonStyle.primary, custom_id="rate:5")
    async def r5(self, interaction, button):
        await self._rate(interaction, 5)


async def send_rating_request(channel: discord.TextChannel, state: dict):
    state["stage"] = "awaiting_rating"
    save_tickets()
    await channel.send(f"<@{state['owner']}> from 1-5 how much you will rate our service", view=RatingView())


async def finish_done(channel: discord.TextChannel, state: dict, staff: discord.Member, parts: list):
    """Staff gave product | quantity | paid -> ask the customer to confirm."""
    product, quantity, paid = (clean(p) for p in parts[:3])
    state.update({
        "product": product, "quantity": quantity, "paid": paid,
        "done_by": staff.id, "awaiting_details": None, "stage": "awaiting_confirm",
    })
    save_tickets()
    await channel.send(
        f"<@{state['owner']}> did you got your **{product}**?",
        view=ConfirmDeliveryView(),
    )


async def handle_ticket_message(message: discord.Message):
    # ---- customer pasted the vouch in #vouches -> ask for the rating in their ticket
    vouch_id = cfg.get("vouch_channel")
    if vouch_id and message.channel.id == vouch_id:
        if "i got my" in message.content.lower():
            for ch_id, st in tickets.items():
                if st.get("owner") == message.author.id and st.get("stage") == "awaiting_vouch":
                    ticket_ch = message.guild.get_channel(int(ch_id))
                    if ticket_ch:
                        await send_rating_request(ticket_ch, st)
                    break
        return

    # ---- everything below only happens inside ticket channels, by staff
    state = tickets.get(str(message.channel.id))
    if not state or not isinstance(message.author, discord.Member) or not is_staff(message.author):
        return

    stripped = re.sub(rf"<@!?{bot.user.id}>", "", message.content).strip()
    mentioned_bot = bot.user in message.mentions

    # step 1: "@bot done" (optionally followed by "product | quantity | paid" on the same message)
    if mentioned_bot and stripped.lower().startswith("done"):
        if state.get("closed"):
            return await message.reply("This ticket is closed. Re-open it first with **Open Ticket**.")
        rest = stripped[4:].strip()
        if rest.count("|") >= 2:
            parts = [p.strip() for p in rest.split("|")]
            if all(parts[:3]):
                return await finish_done(message.channel, state, message.author, parts)
        # no details typed -> scan the whole ticket and fill everything automatically
        async with message.channel.typing():
            scan = await scan_ticket(message.channel, state, message, override=rest)
        if scan["product"] and scan["paid"]:
            await message.channel.send(embed=scan_embed(scan))
            return await finish_done(message.channel, state, message.author,
                                     [scan["product"], scan["quantity"], scan["paid"]])
        missing = " and ".join(x for x, ok in (("the product", scan["product"]), ("the payment amount", scan["paid"])) if not ok)
        hint = f"I scanned the ticket but couldn't find {missing}. "
        state["awaiting_details"] = message.author.id
        save_tickets()
        embed = discord.Embed(
            title="✅ Order Done",
            description=(
                f"{message.author.mention} {hint}Send the order details in this format:\n"
                "```Product Name | Quantity | How Much Customer Paid```"
                "Example: `Netflix Premium | 1 month | $5`"
            ),
            color=PURPLE,
        )
        return await message.channel.send(embed=embed)

    # step 2: staff replies with the details
    if state.get("awaiting_details") == message.author.id and not mentioned_bot:
        parts = [p.strip() for p in message.content.split("|")]
        if len(parts) >= 3 and all(parts[:3]):
            return await finish_done(message.channel, state, message.author, parts)
        await message.reply("❌ Wrong format. Send: `Product Name | Quantity | How Much Customer Paid`")


@bot.event
async def on_message(message: discord.Message):
    if message.author.bot or not message.guild:
        return
    try:
        await handle_ticket_message(message)
    except Exception as e:  # never let the done-flow break normal commands
        print(f"ticket message handler error: {e!r}")
    await bot.process_commands(message)


# ----------------------------------------------------------------------------
# VERIFY
# ----------------------------------------------------------------------------
class VerifyView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="Verify", emoji="✅", style=discord.ButtonStyle.success, custom_id="verify:btn")
    async def verify(self, interaction: discord.Interaction, button: discord.ui.Button):
        role = interaction.guild.get_role(cfg["verify_role"]) if cfg.get("verify_role") else None
        if not role:
            return await interaction.response.send_message(
                "Verify role is not set yet. Ask an admin to run `!setverifyrole @role`.", ephemeral=True
            )
        if role in interaction.user.roles:
            return await interaction.response.send_message("You are already verified ✅", ephemeral=True)
        try:
            await interaction.user.add_roles(role, reason="Verified via button")
        except discord.Forbidden:
            return await interaction.response.send_message(
                "I can't give that role. Move my bot role above the verify role.", ephemeral=True
            )
        await interaction.response.send_message("You are now verified! Welcome 🎉", ephemeral=True)


# ----------------------------------------------------------------------------
# WELCOME
# ----------------------------------------------------------------------------
@bot.event
async def on_member_join(member: discord.Member):
    ch_id = cfg.get("welcome_channel")
    channel = member.guild.get_channel(ch_id) if ch_id else None
    if not channel:
        return
    embed = discord.Embed(
        title=f"Welcome to {member.guild.name}!",
        description=(
            f"Hey {member.mention}, glad to have you here 👋\n\n"
            "• Verify yourself in the verify channel\n"
            "• Check our products and restocks\n"
            "• Open a ticket if you want to buy or need support"
        ),
        color=discord.Color.gold(),
    )
    embed.set_thumbnail(url=member.display_avatar.url)
    embed.set_footer(text=f"You are member #{member.guild.member_count}")
    await channel.send(content=member.mention, embed=embed)


@bot.event
async def on_ready():
    print(f"Logged in as {bot.user} ({bot.user.id})")


# ----------------------------------------------------------------------------
# SETUP COMMANDS (admin only)
# ----------------------------------------------------------------------------
admin = commands.has_permissions(manage_guild=True)


@bot.command()
@admin
async def ticketpanel(ctx):
    """Send the ticket panel (Purchase / Support buttons + banner) in this channel."""
    embed = discord.Embed(
        description=(
            "**🛒 Purchase** — buy a product\n"
            "**🎧 Support** — get help from our team\n\n"
            "Press a button below, fill the form and a private ticket will open for you."
        ),
        color=PURPLE,
    )
    embed.set_footer(text="Shadow Store • Shop • Get • Support")
    file = None
    if os.path.exists(BANNER_PATH):
        file = discord.File(BANNER_PATH, filename="banner.png")
        embed.set_image(url="attachment://banner.png")
    await ctx.send(embed=embed, view=TicketPanelView(), file=file)
    await ctx.message.delete()


@bot.command()
@admin
async def verifypanel(ctx):
    """Send the verify panel in this channel."""
    embed = discord.Embed(
        title="✅ Verify",
        description="Click the button below to verify yourself and get access to the server.",
        color=discord.Color.green(),
    )
    await ctx.send(embed=embed, view=VerifyView())
    await ctx.message.delete()


@bot.command()
@admin
async def setverifyrole(ctx, role: discord.Role):
    cfg["verify_role"] = role.id
    save_config()
    await ctx.send(f"✅ Verify role set to {role.mention}")


@bot.command()
@admin
async def setstaffrole(ctx, role: discord.Role):
    cfg["staff_role"] = role.id
    save_config()
    await ctx.send(f"✅ Staff role set to {role.mention}")


@bot.command()
@admin
async def setticketcategory(ctx, category_id: int):
    cat = ctx.guild.get_channel(category_id)
    if not isinstance(cat, discord.CategoryChannel):
        return await ctx.send("❌ That ID is not a category.")
    cfg["ticket_category"] = cat.id
    save_config()
    await ctx.send(f"✅ Tickets will be created in **{cat.name}**")


@bot.command()
@admin
async def setvouch(ctx, channel: discord.TextChannel):
    cfg["vouch_channel"] = channel.id
    save_config()
    await ctx.send(f"✅ Vouch channel set to {channel.mention}")


@bot.command()
@admin
async def settranscript(ctx, channel: discord.TextChannel):
    cfg["transcript_channel"] = channel.id
    save_config()
    await ctx.send(f"✅ Ticket transcripts will be saved in {channel.mention} when a ticket is deleted.")


@bot.command()
@admin
async def setwelcome(ctx, channel: discord.TextChannel):
    cfg["welcome_channel"] = channel.id
    save_config()
    await ctx.send(f"✅ Welcome channel set to {channel.mention}")


# ----------------------------------------------------------------------------
# PRODUCT COMMANDS
# ----------------------------------------------------------------------------
@bot.command()
@admin
async def restockc(ctx, channel_id: int):
    """!restockc <channel id>  - set the channel where restocks are posted."""
    channel = ctx.guild.get_channel(channel_id)
    if not isinstance(channel, discord.TextChannel):
        return await ctx.send("❌ I can't find a text channel with that ID.")
    cfg["restock_channel"] = channel.id
    save_config()
    await ctx.send(f"✅ Restock channel set to {channel.mention}")


@bot.command()
@admin
async def restock(ctx, *args):
    """!restock <product name> <quantity> <price> [image link or attached image]"""
    args = list(args)
    image_url, file = await extract_image(ctx, args)
    if len(args) < 3:
        return await ctx.send("Usage: `!restock <product name> <quantity> <price> [image]`")
    price, quantity = args[-1], args[-2]
    name = " ".join(args[:-2])

    channel = ctx.guild.get_channel(cfg["restock_channel"]) if cfg.get("restock_channel") else None
    if not channel:
        return await ctx.send("❌ Restock channel not set. Use `!restockc <channel id>` first.")

    embed = discord.Embed(title="📦 RESTOCKED!", color=discord.Color.green(), timestamp=discord.utils.utcnow())
    embed.add_field(name="Product", value=name, inline=False)
    embed.add_field(name="Quantity", value=quantity, inline=True)
    embed.add_field(name="Price", value=price, inline=True)
    image = image_url or cfg["images"].get(name.lower())
    if image:
        embed.set_image(url=image)

    await channel.send(embed=embed, file=file)
    await ctx.message.add_reaction("✅")


@bot.command()
@admin
async def addimage(ctx, *args):
    """!addimage <product name> <link>"""
    if len(args) < 2 or not args[-1].lower().startswith(URL_PREFIXES):
        return await ctx.send("Usage: `!addimage <product name> <image link>`")
    name = " ".join(args[:-1])
    cfg["images"][name.lower()] = args[-1]
    save_config()
    await ctx.send(f"🖼️ Image saved for **{name}**. It will be used in `!restock` and `!showcase`.")


@bot.command()
@admin
async def setlogo(ctx):
    """!setlogo  (attach your logo image) - used as the small top-right picture in !showcase."""
    att = next((a for a in ctx.message.attachments if a.content_type and a.content_type.startswith("image/")), None)
    if not att:
        return await ctx.send("Usage: attach your logo image to the message: `!setlogo`")
    await att.save(LOGO_FILE)
    await ctx.send("✅ Logo saved. It will show on the top right of every `!showcase`.")


@bot.command()
@admin
async def showcase(ctx, *args):
    """!showcase "<title>" "line 1" "line 2" ... [image link or attached image]"""
    args = list(args)
    if len(args) < 2:
        return await ctx.send(
            'Usage: `!showcase "Instagram Followers" "1k Followers" "Price - ₹210/2.1$" "Many plans"` + attach the big image\n'
            'You can also put all lines in one: `!showcase "Instagram Followers" "1k Followers | Price - ₹210/2.1$ | Many plans"`'
        )

    name = args.pop(0)
    image, file = await extract_image(ctx, args)

    lines = []
    for a in args:
        lines += [p.strip() for p in a.split("|") if p.strip()]
    lines = lines[:8]
    # bold only the price line (any line with the word "price" or a currency symbol like $ / ₹)
    price_re = re.compile(r"price|[$₹€£]", re.IGNORECASE)
    lines = [f"**{l}**" if price_re.search(l) and "**" not in l else l for l in lines]

    embed = discord.Embed(
        title=name,
        description="\n".join(f"> - {line}" for line in lines),
        color=PURPLE,
    )

    files = []
    logo_path = find_logo()
    if logo_path:
        files.append(discord.File(logo_path, filename="logo.png"))
        embed.set_thumbnail(url="attachment://logo.png")
    elif ctx.guild.icon:
        embed.set_thumbnail(url=ctx.guild.icon.url)

    image = image or cfg["images"].get(name.lower())
    if image:
        embed.set_image(url=image)
    if file:
        files.append(file)

    await ctx.send(embed=embed, files=files)
    try:
        await ctx.message.delete()
    except discord.Forbidden:
        pass


# ----------------------------------------------------------------------------
# PRODUCT PANEL  (!productpanel -> Restock / Showcase buttons + forms)
# ----------------------------------------------------------------------------
def parse_lines(raw: str, limit: int = 5) -> list:
    """One line per row of the form field, empty rows skipped."""
    return [l.strip() for l in (raw or "").splitlines() if l.strip()][:limit]


def valid_link(url: str) -> bool:
    return url.lower().startswith(URL_PREFIXES)


def remember_product(name: str, price: str = None):
    """Keep a small catalog so the ticket scanner can recognise product names / prices."""
    key = name.strip().lower()
    if not key:
        return
    item = cfg["catalog"].get(key, {"name": name.strip()})
    item["name"] = name.strip()
    if price:
        item["price"] = price.strip()
    cfg["catalog"][key] = item
    save_config()


def restock_embed(name, quantity, price, lines, image):
    embed = discord.Embed(
        title="📦 RESTOCKED!",
        description="\n".join(f"> - {l}" for l in lines) or None,
        color=discord.Color.green(),
        timestamp=discord.utils.utcnow(),
    )
    embed.add_field(name="Product", value=name, inline=False)
    embed.add_field(name="Quantity", value=quantity, inline=True)
    embed.add_field(name="Price", value=f"**{price}**", inline=True)   # price is always bold
    if image:
        embed.set_image(url=image)
    return embed


def showcase_embed(guild, name, lines, image):
    embed = discord.Embed(
        title=name,
        description="\n".join(f"> - {l}" for l in lines) or None,
        color=PURPLE,
    )
    files = []
    logo_path = find_logo()
    if logo_path:
        files.append(discord.File(logo_path, filename="logo.png"))
        embed.set_thumbnail(url="attachment://logo.png")
    elif guild.icon:
        embed.set_thumbnail(url=guild.icon.url)
    if image:
        embed.set_image(url=image)
    return embed, files


class RestockModal(discord.ui.Modal, title="📦 Restock"):
    # Discord allows max 5 inputs per form, so line 1-5 are ONE box (one line per row).
    product = discord.ui.TextInput(label="Product Name", max_length=100)
    quantity = discord.ui.TextInput(label="Quantity", max_length=50)
    lines = discord.ui.TextInput(
        label="Lines (1 per row, max 5, optional)", style=discord.TextStyle.paragraph,
        required=False, max_length=800, placeholder="Line 1\nLine 2\nLine 3\nLine 4\nLine 5",
    )
    price = discord.ui.TextInput(label="Price", max_length=50, placeholder="e.g. ₹210 / $2.1")
    image = discord.ui.TextInput(label="Image Link (optional)", required=False, max_length=500,
                                 placeholder="https://...")

    async def on_submit(self, interaction: discord.Interaction):
        if not is_staff(interaction.user):
            return await interaction.response.send_message("Only staff can use this.", ephemeral=True)
        channel = interaction.guild.get_channel(cfg["restock_channel"]) if cfg.get("restock_channel") else None
        if not channel:
            return await interaction.response.send_message(
                "❌ Restock channel not set. An admin must run `!restockc <channel id>` first.", ephemeral=True)
        name = self.product.value.strip()
        image = self.image.value.strip()
        if image and not valid_link(image):
            return await interaction.response.send_message("❌ Image link must start with http:// or https://", ephemeral=True)
        image = image or cfg["images"].get(name.lower())
        embed = restock_embed(name, self.quantity.value.strip(), self.price.value.strip(),
                              parse_lines(self.lines.value), image)
        try:
            await channel.send(embed=embed)
        except discord.Forbidden:
            return await interaction.response.send_message(f"❌ I can't send messages in {channel.mention}.", ephemeral=True)
        remember_product(name, self.price.value)
        await interaction.response.send_message(f"✅ Restock posted in {channel.mention}", ephemeral=True)


class ShowcaseModal(discord.ui.Modal, title="✨ Showcase"):
    channel_id = discord.ui.TextInput(label="Channel ID (where to post)", max_length=30, placeholder="123456789012345678")
    product = discord.ui.TextInput(label="Product Name", max_length=100)
    lines = discord.ui.TextInput(
        label="Lines (1 per row, max 5, optional)", style=discord.TextStyle.paragraph,
        required=False, max_length=800, placeholder="Line 1\nLine 2\nLine 3\nLine 4\nLine 5",
    )
    image = discord.ui.TextInput(label="Image Link (optional)", required=False, max_length=500,
                                 placeholder="https://...")

    def __init__(self):
        super().__init__()
        if cfg.get("showcase_channel"):  # remember the last channel so staff don't retype it
            self.channel_id.default = str(cfg["showcase_channel"])

    async def on_submit(self, interaction: discord.Interaction):
        if not is_staff(interaction.user):
            return await interaction.response.send_message("Only staff can use this.", ephemeral=True)
        m = re.search(r"\d{15,20}", self.channel_id.value)
        channel = interaction.guild.get_channel(int(m.group())) if m else None
        if not isinstance(channel, discord.TextChannel):
            return await interaction.response.send_message("❌ I can't find a text channel with that ID.", ephemeral=True)
        name = self.product.value.strip()
        image = self.image.value.strip()
        if image and not valid_link(image):
            return await interaction.response.send_message("❌ Image link must start with http:// or https://", ephemeral=True)
        image = image or cfg["images"].get(name.lower())
        embed, files = showcase_embed(interaction.guild, name, parse_lines(self.lines.value), image)
        try:
            await channel.send(embed=embed, files=files)
        except discord.Forbidden:
            return await interaction.response.send_message(f"❌ I can't send messages in {channel.mention}.", ephemeral=True)
        cfg["showcase_channel"] = channel.id
        save_config()
        try: db.sync_product(name, '\\n'.join(parse_lines(self.lines.value, 4)), 0, image)
        except Exception as db_error: print(f'Database product sync error: {db_error!r}')
        remember_product(name)
        await interaction.response.send_message(f"✅ Showcase posted in {channel.mention}", ephemeral=True)


class ProductPanelView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="Restock", emoji="📦", style=discord.ButtonStyle.success, custom_id="product:restock")
    async def restock_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not is_staff(interaction.user):
            return await interaction.response.send_message("Only staff can use this.", ephemeral=True)
        await interaction.response.send_modal(RestockModal())

    @discord.ui.button(label="Showcase", emoji="✨", style=discord.ButtonStyle.primary, custom_id="product:showcase")
    async def showcase_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not is_staff(interaction.user):
            return await interaction.response.send_message("Only staff can use this.", ephemeral=True)
        await interaction.response.send_modal(ShowcaseModal())


@bot.command()
@admin
async def productpanel(ctx):
    """!productpanel - send the Restock / Showcase panel in this channel."""
    embed = discord.Embed(
        title="🧰 Product Panel",
        description=(
            "**📦 Restock** — post a restock (name, quantity, lines, price, image)\n"
            "**✨ Showcase** — post a showcase in any channel (name, lines, image)\n\n"
            "Staff only. Press a button and fill the form."
        ),
        color=PURPLE,
    )
    await ctx.send(embed=embed, view=ProductPanelView())
    try:
        await ctx.message.delete()
    except discord.Forbidden:
        pass


@bot.command()
@admin
async def setcustomerrole(ctx, role: discord.Role):
    """!setcustomerrole @role - role given to a customer after they confirm delivery."""
    cfg["customer_role"] = role.id
    save_config()
    await ctx.send(f"✅ Customers will get {role.mention} after they confirm they received their product.")


async def give_customer_role(channel: discord.TextChannel, member: discord.Member, state: dict):
    role_id = cfg.get("customer_role")
    role = channel.guild.get_role(role_id) if role_id else None
    if not role:
        print("customer role not set - use !setcustomerrole @role")
        return
    if role in member.roles:
        return
    try:
        await member.add_roles(role, reason="Confirmed delivery in ticket")
    except discord.Forbidden:
        staff_ping = f"<@{state['done_by']}>" if state.get("done_by") else "Staff"
        return await channel.send(
            f"⚠️ {staff_ping} I couldn't give {role.mention} — move my bot role above it in Server Settings → Roles."
        )
    await channel.send(f"🎖️ {member.mention} you now have the {role.mention} role. Thank you for your purchase!")


# ----------------------------------------------------------------------------
# CUSTOMER CATALOG  (!cataloghere = product menu for customers, !catalogadd = add products)
# ----------------------------------------------------------------------------
MAX_PRODUCTS = 25   # Discord select menus hold max 25 options


def emoji_ok(token: str):
    """Return (True, PartialEmoji) if token is a usable emoji (unicode or a custom one the bot can see)."""
    pe = discord.PartialEmoji.from_str(token)
    if pe.id:
        return (bot.get_emoji(pe.id) is not None), pe
    if token and len(token) <= 16 and not re.search(r"[A-Za-z]", token) and any(ord(c) > 127 for c in token):
        return True, pe
    return False, None


def catalog_options() -> list:
    refresh_runtime_config()
    opts = []
    for key, p in cfg["products"].items():
        first = (p.get("lines") or [""])[0]
        opts.append(discord.SelectOption(
            label=p["name"][:100], value=key[:100],
            emoji=p.get("emoji") or None, description=first[:100] or None,
        ))
    return opts[:MAX_PRODUCTS]


async def refresh_catalog_panels():
    """Re-draw the menu on every posted !cataloghere panel after products are added/removed."""
    keep = []
    for p in cfg["catalog_panels"]:
        ch = bot.get_channel(p["channel"])
        if not ch:
            keep.append(p)
            continue
        try:
            msg = await ch.fetch_message(p["message"])
            await msg.edit(view=CatalogView())
            keep.append(p)
        except discord.NotFound:
            pass                      # panel was deleted
        except discord.HTTPException:
            keep.append(p)
    cfg["catalog_panels"] = keep
    save_config()


class QuickBuyModal(BuyModal):
    """Same as the ticket Purchase form, but the product name is already filled in."""
    def __init__(self, product_name: str):
        super().__init__()
        self.product.default = product_name[:100]


class BuyNowView(discord.ui.View):
    def __init__(self, product_name: str):
        super().__init__(timeout=900)
        self.product_name = product_name

    @discord.ui.button(label="Buy Me!", emoji="🛒", style=discord.ButtonStyle.success)
    async def buy(self, interaction: discord.Interaction, button: discord.ui.Button):
        existing = find_open_ticket(interaction.guild, interaction.user.id)
        if existing:
            return await interaction.response.send_message(
                f"You already have an open ticket: {existing.mention}", ephemeral=True)
        await interaction.response.send_modal(QuickBuyModal(self.product_name))


class CatalogView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)
        self.pick.options = catalog_options() or [discord.SelectOption(label="No products yet", value="none")]

    @discord.ui.select(placeholder="🛍️ Select a product...", custom_id="catalog:select",
                       options=[discord.SelectOption(label="No products yet", value="none")])
    async def pick(self, interaction: discord.Interaction, select: discord.ui.Select):
        refresh_runtime_config()
        product = cfg["products"].get(select.values[0])
        if not product:
            await interaction.response.send_message("❌ That product is no longer available.", ephemeral=True)
        else:
            title = f"{product['emoji']} {product['name']}" if product.get("emoji") else product["name"]
            embed, files = showcase_embed(interaction.guild, title, product.get("lines", []), product.get("image"))
            kwargs = {"files": files} if files else {}
            await interaction.response.send_message(
                embed=embed, view=BuyNowView(product["name"]), ephemeral=True, **kwargs)
        try:  # reset the menu so the same product can be picked again
            await interaction.message.edit(view=CatalogView())
        except discord.HTTPException:
            pass


class CatalogAddModal(discord.ui.Modal, title="🛍️ Add Product"):
    # Discord allows max 5 inputs per form, so line 1-4 are ONE box (one line per row).
    name = discord.ui.TextInput(label="Product Name", max_length=100)
    lines = discord.ui.TextInput(
        label="Lines (1 per row, max 4, optional)", style=discord.TextStyle.paragraph,
        required=False, max_length=600, placeholder="Line 1\nLine 2\nLine 3\nLine 4",
    )
    image = discord.ui.TextInput(label="Image Link (optional)", required=False, max_length=500,
                                 placeholder="https://...")

    def __init__(self, product_name: str, emoji: str):
        super().__init__()
        self.emoji = emoji
        self.name.default = product_name

    async def on_submit(self, interaction: discord.Interaction):
        if not is_staff(interaction.user):
            return await interaction.response.send_message("Only staff can use this.", ephemeral=True)
        name = self.name.value.strip()
        image = self.image.value.strip()
        if image and not valid_link(image):
            return await interaction.response.send_message("❌ Image link must start with http:// or https://", ephemeral=True)
        key = name.lower()
        if key not in cfg["products"] and len(cfg["products"]) >= MAX_PRODUCTS:
            return await interaction.response.send_message(
                f"❌ The menu is full ({MAX_PRODUCTS} products). Remove one with `!catalogremove <name>`.", ephemeral=True)
        cfg["products"][key] = {"name": name, "emoji": self.emoji,
                                "lines": parse_lines(self.lines.value, 4), "image": image}
        save_config()
        try: db.sync_product(name, '\\n'.join(parse_lines(self.lines.value, 4)), 0, image)
        except Exception as db_error: print(f'Database product sync error: {db_error!r}')
        remember_product(name)
        await interaction.response.send_message(f"✅ {self.emoji} **{name}** added to the catalog.", ephemeral=True)
        await refresh_catalog_panels()


class CatalogAddView(discord.ui.View):
    """A form can only be opened from a button click, so !catalogadd shows this button."""
    def __init__(self, author_id: int, product_name: str, emoji: str):
        super().__init__(timeout=600)
        self.author_id, self.product_name, self.emoji = author_id, product_name, emoji

    @discord.ui.button(label="Fill Details", emoji="📝", style=discord.ButtonStyle.primary)
    async def fill(self, interaction: discord.Interaction, button: discord.ui.Button):
        if interaction.user.id != self.author_id:
            return await interaction.response.send_message("Only the staff who ran !catalogadd can use this.", ephemeral=True)
        await interaction.response.send_modal(CatalogAddModal(self.product_name, self.emoji))


@bot.command()
@admin
async def catalogadd(ctx, *args):
    """!catalogadd <product name> <emoji> - then press the button to fill in the details."""
    if len(args) < 2:
        return await ctx.send("Usage: `!catalogadd <product name> <emoji>` e.g. `!catalogadd Netflix Premium 🎬`")
    name = " ".join(args[:-1]).strip()
    ok, pe = emoji_ok(args[-1])
    if not ok:
        return await ctx.send("❌ The last word must be an emoji (custom emojis must be from a server I'm in). "
                              "Example: `!catalogadd Netflix Premium 🎬`")
    if len(name) > 100:
        return await ctx.send("❌ Product name is too long (max 100 characters).")
    if name.lower() not in cfg["products"] and len(cfg["products"]) >= MAX_PRODUCTS:
        return await ctx.send(f"❌ The menu is full ({MAX_PRODUCTS} products). Remove one with `!catalogremove <name>`.")
    await ctx.send(f"{pe} **{name}** — press the button to fill in the details.",
                   view=CatalogAddView(ctx.author.id, name, str(pe)))


@bot.command()
@admin
async def catalogremove(ctx, *, name: str):
    """!catalogremove <product name> - take a product off the customer menu."""
    if cfg["products"].pop(name.strip().lower(), None) is None:
        return await ctx.send("❌ I can't find that product in the catalog.")
    save_config()
    try:
        db.remove_product(name.strip())
    except Exception as db_error:
        print(f"Database product sync error: {db_error!r}")
    await ctx.send(f"🗑️ **{name.strip()}** removed from the catalog.")
    await refresh_catalog_panels()


@bot.command()
@admin
async def cataloghere(ctx):
    """!cataloghere - post the customer product menu in this channel."""
    if not cfg["products"]:
        return await ctx.send("❌ No products yet. Add one first: `!catalogadd <product name> <emoji>`")
    embed = discord.Embed(
        title="🛍️ Product Catalog",
        description="Pick a product from the menu below to see its details.\nThen press **Buy Me!** to open your ticket.",
        color=PURPLE,
    )
    msg = await ctx.send(embed=embed, view=CatalogView())
    cfg["catalog_panels"].append({"channel": ctx.channel.id, "message": msg.id})
    save_config()
    try:
        await ctx.message.delete()
    except discord.Forbidden:
        pass


# ----------------------------------------------------------------------------
# TICKET TRANSCRIPT  (saved to the transcript channel right before a ticket is deleted)
# ----------------------------------------------------------------------------
IMG_EXT = (".png", ".jpg", ".jpeg", ".gif", ".webp")
MAX_INLINE_IMAGE = 2 * 1024 * 1024      # each screenshot is embedded in the file up to 2 MB
MAX_INLINE_TOTAL = 6 * 1024 * 1024      # ...and 6 MB per transcript


async def build_transcript(channel: discord.TextChannel, state: dict, with_images: bool = True):
    """Return (html_bytes, message_count)."""
    owner_id = state.get("owner")
    esc = html.escape
    rows, count, inline_total = [], 0, 0

    async for m in channel.history(limit=None, oldest_first=True):
        count += 1
        if m.author.bot:
            badge, cls = "BOT", "bot"
        elif m.author.id == owner_id:
            badge, cls = "CUSTOMER", "cust"
        else:
            badge, cls = "STAFF", "staff"
        when = m.created_at.astimezone(TZ).strftime("%d %b %Y, %H:%M")
        body = esc(m.clean_content or "").replace("\n", "<br>")

        extra = []
        for e in m.embeds:
            parts = []
            if e.title:
                parts.append(f"<b>{esc(e.title)}</b>")
            if e.description:
                parts.append(esc(e.description).replace("\n", "<br>"))
            for f in e.fields:
                parts.append(f"<b>{esc(f.name)}:</b> {esc(f.value)}".replace("\n", "<br>"))
            if parts:
                extra.append(f'<div class="embed">{"<br>".join(parts)}</div>')

        for a in m.attachments:
            is_img = (a.content_type or "").startswith("image/") or a.filename.lower().endswith(IMG_EXT)
            if with_images and is_img and a.size <= MAX_INLINE_IMAGE and inline_total + a.size <= MAX_INLINE_TOTAL:
                try:
                    data = await a.read()
                    inline_total += len(data)
                    mime = a.content_type or "image/png"
                    extra.append(f'<img src="data:{mime};base64,{base64.b64encode(data).decode()}" alt="{esc(a.filename)}">')
                    continue
                except discord.HTTPException:
                    pass
            extra.append(f'<div class="file">📎 <a href="{esc(a.url)}">{esc(a.filename)}</a></div>')

        rows.append(
            f'<div class="msg"><div class="head"><span class="name">{esc(m.author.display_name)}</span> '
            f'<span class="badge {cls}">{badge}</span> <span class="time">{when} · {m.author.id}</span></div>'
            f'<div class="body">{body}{"".join(extra)}</div></div>'
        )

    title = esc(channel.name)
    doc = f"""<!DOCTYPE html><html><head><meta charset="utf-8"><title>Transcript - {title}</title>
<style>
body{{background:#1e1f22;color:#dbdee1;font-family:Arial,Helvetica,sans-serif;margin:0;padding:24px}}
h1{{font-size:20px;margin:0 0 4px}} .sub{{color:#949ba4;margin-bottom:20px;font-size:13px}}
.msg{{padding:8px 0;border-bottom:1px solid #2b2d31}} .name{{font-weight:bold;color:#fff}}
.time{{color:#949ba4;font-size:12px;margin-left:6px}} .body{{margin-top:3px;line-height:1.4;word-wrap:break-word}}
.badge{{font-size:10px;padding:1px 5px;border-radius:4px;color:#fff}}
.bot{{background:#5865f2}} .staff{{background:#7b2ff7}} .cust{{background:#248046}}
.embed{{border-left:4px solid #7b2ff7;background:#2b2d31;padding:8px;margin-top:6px;border-radius:4px}}
.file{{margin-top:6px}} a{{color:#00a8fc}} img{{max-width:420px;max-height:420px;display:block;margin-top:6px;border-radius:6px}}
</style></head><body>
<h1>Transcript — #{title}</h1>
<div class="sub">{count} messages · saved {datetime.datetime.now(TZ).strftime("%d %b %Y, %H:%M")} · {esc(STORE_NAME)}</div>
{"".join(rows)}
</body></html>"""
    return doc.encode("utf-8"), count


async def save_transcript(channel: discord.TextChannel, state: dict, deleted_by: discord.Member) -> bool:
    """True = safe to delete the ticket (transcript saved, or no transcript channel is set).
    False = saving failed, so the ticket must NOT be deleted."""
    ch_id = cfg.get("transcript_channel")
    target = channel.guild.get_channel(ch_id) if ch_id else None
    if not target:
        await channel.send("⚠️ No transcript channel is set, so this ticket won't be saved. "
                           "An admin should run `!settranscript #channel`.")
        return True
    try:
        data, count = await build_transcript(channel, state, with_images=True)
        limit = channel.guild.filesize_limit
        if len(data) > limit:   # too big for this server -> leave the screenshots out
            data, count = await build_transcript(channel, state, with_images=False)
        if len(data) > limit:
            return False
        owner = state.get("owner")
        claimed = state.get("claimed_by")
        embed = discord.Embed(title="📄 Ticket Transcript", color=PURPLE, timestamp=discord.utils.utcnow())
        embed.add_field(name="Ticket", value=f"`{channel.name}`", inline=True)
        embed.add_field(name="Customer", value=f"<@{owner}>" if owner else "—", inline=True)
        embed.add_field(name="Type", value="Purchase" if state.get("kind") == "buy" else "Support", inline=True)
        if state.get("product"):
            embed.add_field(name="Product", value=state["product"], inline=True)
        embed.add_field(name="Claimed By", value=f"<@{claimed}>" if claimed else "Nobody", inline=True)
        embed.add_field(name="Deleted By", value=deleted_by.mention, inline=True)
        embed.add_field(name="Messages", value=str(count), inline=True)
        embed.add_field(name="Opened", value=f"<t:{int(channel.created_at.timestamp())}:f>", inline=True)
        embed.set_footer(text="Download the file and open it in a browser")
        await target.send(embed=embed, file=discord.File(io.BytesIO(data), filename=f"transcript-{channel.name}.html"))
        return True
    except Exception as e:
        print(f"transcript error: {e!r}")
        return False


# ----------------------------------------------------------------------------
# TICKET SCANNER  ("@bot done" reads the whole ticket and fills product / quantity / paid)
# ----------------------------------------------------------------------------
_CUR = r"₹|\$|€|£|rs\.?|inr|usd|eur|gbp|rupees?|dollars?|/-"
MONEY_RE = re.compile(
    rf"(?:(?<![A-Za-z])(?P<c1>{_CUR})\s*(?P<n1>\d[\d,]*(?:\.\d+)?)"
    rf"|(?<![\w.,])(?P<n2>\d[\d,]*(?:\.\d+)?)\s*(?P<c2>{_CUR})(?![A-Za-z]))",
    re.IGNORECASE,
)
BARE_NUM_RE = re.compile(
    r"(?<![\w.,])(\d[\d,]*(?:\.\d+)?)(?!\s*(?:months?|mos?|days?|weeks?|years?|pcs|x\b|followers?|likes?|views?|members?|gb|tb|k\b|%))(?!\w)",
    re.IGNORECASE,
)
CUR_MAP = {"$": "$", "usd": "$", "dollar": "$", "dollars": "$", "€": "€", "eur": "€", "£": "£", "gbp": "£",
           "₹": "₹", "rs": "₹", "inr": "₹", "rupee": "₹", "rupees": "₹", "/-": "₹"}
RECEIVED_RE = re.compile(r"\b(received|recieved|got|credited|confirmed|verified|payment\s+(?:done|received|confirmed))\b", re.I)
PAID_RE = re.compile(r"\b(paid|payment|pay|sent|transferred|transfer|done)\b", re.I)
PAY_SOURCE = {9: "typed with @bot done", 5: "staff confirmed payment", 4: "payment QR", 3: "customer said they paid",
              2: "price mentioned by staff", 1: "amount mentioned by customer", 0: "product price list"}


def fmt_money(amount: float, cur: str) -> str:
    return f"{cur}{amount:.2f}".rstrip("0").rstrip(".")


def find_money(text: str) -> list:
    found = []
    for m in MONEY_RE.finditer(text or ""):
        num = m.group("n1") or m.group("n2")
        cur = (m.group("c1") or m.group("c2")).lower().rstrip(".")
        try:
            amount = float(num.replace(",", ""))
        except ValueError:
            continue
        if amount > 0:
            found.append((amount, CUR_MAP.get(cur, DEFAULT_CURRENCY)))
    return found


def find_amount_in_text(text: str, allow_bare: bool):
    found = find_money(text)
    if found:
        return found[-1]
    if allow_bare:
        nums = BARE_NUM_RE.findall(text or "")
        if nums:
            try:
                return float(nums[-1].replace(",", "")), DEFAULT_CURRENCY
            except ValueError:
                pass
    return None


def _word_in(key: str, low_text: str) -> bool:
    return len(key) >= 3 and re.search(rf"(?<!\w){re.escape(key)}(?!\w)", low_text) is not None


async def scan_ticket(channel: discord.TextChannel, state: dict, trigger: discord.Message, override: str = "") -> dict:
    """Read the whole ticket (form + chat + QR messages + payment proof) and work out
    product, quantity and how much the customer paid."""
    owner = state["owner"]
    catalog = cfg.get("catalog", {})
    msgs = [m async for m in channel.history(limit=500, oldest_first=True) if m.id != trigger.id]

    pay = []                 # (score, index, amount, currency)
    prod_score = {}          # catalog key -> score
    explicit_product = None
    qty_found = None
    proof = False

    # the product typed in the ticket form
    modal_name = (state.get("product") or "").strip()
    modal_key = None
    if modal_name:
        low = modal_name.lower()
        for key in catalog:
            if len(key) >= 3 and (key == low or key in low or low in key):
                modal_key = key
                break
        if modal_key:
            prod_score[modal_key] = prod_score.get(modal_key, 0) + 3

    for i, m in enumerate(msgs):
        text = m.content or ""
        low = text.lower()

        if m.author.id == bot.user.id:                      # QR the bot made = amount staff asked for
            for e in m.embeds:
                if e.title and e.title.startswith("💳 Pay"):
                    for amount, cur in find_money(e.title):
                        pay.append((4, i, amount, cur))
            continue
        if m.author.bot:
            continue

        is_owner = m.author.id == owner
        staff_msg = (not is_owner) and isinstance(m.author, discord.Member) and is_staff(m.author)
        if not (is_owner or staff_msg):
            continue  # added members etc. are ignored

        if is_owner and any(a.content_type and a.content_type.startswith("image/") for a in m.attachments):
            proof = True

        # staff typed "!qr 140rs"
        mq = re.match(r"^!qr\s+(.+)", text, re.I) if staff_msg else None
        if mq:
            hit = find_amount_in_text(mq.group(1), allow_bare=True)
            if hit:
                pay.append((4, i, hit[0], hit[1]))
            continue

        # payment amounts
        kw = RECEIVED_RE.search(text) if staff_msg else PAID_RE.search(text)
        hit = find_amount_in_text(text, allow_bare=bool(kw))
        if hit:
            score = (5 if kw else 2) if staff_msg else (3 if kw else 1)
            pay.append((score, i, hit[0], hit[1]))

        # product evidence
        mp = re.search(r"\bproduct(?:\s*name)?\s*[:=\-]\s*(.+)", text, re.I)
        if mp and staff_msg:
            explicit_product = clean(mp.group(1).splitlines()[0])[:100]
        for key in catalog:
            if _word_in(key, low):
                prod_score[key] = prod_score.get(key, 0) + (2 if staff_msg else 1)

        mqty = re.search(r"\b(?:qty|quantity)\s*[:=\-]?\s*(\d+)", text, re.I)
        if mqty:
            qty_found = mqty.group(1)

    if override:
        hit = find_amount_in_text(override, allow_bare=True)
        if hit:
            pay.append((9, len(msgs) + 1, hit[0], hit[1]))

    # ---- decide product
    product, product_src = None, None
    best_key = max(prod_score, key=lambda k: (prod_score[k], k == modal_key)) if prod_score else None
    if explicit_product:
        key = explicit_product.lower()
        product = catalog[key]["name"] if key in catalog else explicit_product
        best_key = key if key in catalog else best_key
        product_src = "staff wrote the product name"
    elif best_key and (best_key == modal_key or prod_score[best_key] >= 3 or not modal_name):
        product = catalog[best_key]["name"]
        product_src = "ticket form + chat" if best_key == modal_key else "mentioned in chat"
    elif modal_name:
        product, product_src = modal_name, "ticket form"

    # ---- decide payment
    paid, paid_src = None, None
    if pay:
        score, _, amount, cur = max(pay, key=lambda p: (p[0], p[1]))
        paid, paid_src = fmt_money(amount, cur), PAY_SOURCE.get(score, "chat")
    elif best_key and catalog.get(best_key, {}).get("price"):
        hit = find_amount_in_text(catalog[best_key]["price"], allow_bare=True)
        if hit:
            paid, paid_src = fmt_money(*hit), PAY_SOURCE[0]

    return {
        "product": product, "product_src": product_src,
        "quantity": qty_found or (state.get("quantity") or "").strip() or "1",
        "paid": paid, "paid_src": paid_src, "proof": proof,
    }


def scan_embed(scan: dict) -> discord.Embed:
    embed = discord.Embed(title="🔎 Ticket Scanned", color=PURPLE)
    embed.add_field(name="📦 Product", value=scan["product"], inline=True)
    embed.add_field(name="🔢 Quantity", value=scan["quantity"], inline=True)
    embed.add_field(name="💰 Paid", value=f"**{scan['paid']}**", inline=True)
    embed.add_field(name="🧾 How I know",
                    value=f"Product: {scan['product_src']}\nPrice: {scan['paid_src']}\n"
                          f"Payment screenshot: {'✅ seen' if scan['proof'] else '—'}", inline=False)
    embed.set_footer(text="Wrong? Run @bot done Product | Quantity | Paid to correct it.")
    return embed


# ----------------------------------------------------------------------------
# SALES  +  STORE INFO PANEL  +  DEAL COMPLETE
# ----------------------------------------------------------------------------
def parse_paid(text: str):
    """'$5' -> (5.0, '$'), '210rs' -> (210.0, '₹'), '1,000 inr' -> (1000.0, '₹')"""
    m = re.search(r"\d[\d,]*\.?\d*", text)
    amount = float(m.group().replace(",", "")) if m else 0.0
    t = text.lower()
    if "$" in t or re.search(r"\b(usd|dollars?)\b", t):
        cur = "$"
    elif "€" in t or re.search(r"\beur\b", t):
        cur = "€"
    elif "£" in t or re.search(r"\bgbp\b", t):
        cur = "£"
    elif "₹" in t or re.search(r"\b(rs|inr|rupees?)\b", t):
        cur = "₹"
    else:
        cur = DEFAULT_CURRENCY
    return amount, cur


def money(totals: dict) -> str:
    parts = []
    for cur, amt in totals.items():
        if amt:
            parts.append(f"{cur}{amt:,.2f}".rstrip("0").rstrip("."))
    return " + ".join(parts) if parts else "0"


def sum_by_currency(rows: list) -> dict:
    totals = {}
    for r in rows:
        totals[r["currency"]] = totals.get(r["currency"], 0) + r["amount"]
    return totals


def build_store_embed(with_banner: bool) -> discord.Embed:
    now = datetime.datetime.now(TZ)
    start_today = now.replace(hour=0, minute=0, second=0, microsecond=0)
    start_week = start_today - datetime.timedelta(days=now.weekday())  # Monday
    start_month = start_today.replace(day=1)

    embed = discord.Embed(title=f"{STORE_NAME} - store info", color=PURPLE)
    if with_banner:
        embed.set_image(url="attachment://banner.png")

    ratings = [x["rating"] for x in sales if x.get("rating")]
    avg = f"{sum(ratings) / len(ratings):.1f} / 5" if ratings else "—"
    embed.add_field(name="Total sales", value=f"**{len(sales)}**", inline=True)
    embed.add_field(name="Total revenue", value=f"**{money(sum_by_currency(sales))}**", inline=True)
    embed.add_field(name="Avg rating", value=f"**{avg}**", inline=True)

    for label, since in (("Today", start_today), ("This week", start_week), ("This month", start_month)):
        rows = [x for x in sales if x["ts"] >= int(since.timestamp())]
        embed.add_field(name=label, value=f"{len(rows)} sales • {money(sum_by_currency(rows))}", inline=True)

    if sales:
        last = sales[-1]
        embed.add_field(name="Last sale", value=(
            f"**Product:** {last['product']}\n"
            f"**Customer:** <@{last['customer']}>\n"
            f"**Paid:** {last['paid']}\n"
            f"**Staff:** <@{last['staff']}>\n"
            f"**Time:** <t:{last['ts']}:f>"
        ), inline=False)
        recent = "\n".join(f"{x['product']} • {x['paid']} • <t:{x['ts']}:t>" for x in reversed(sales[-5:]))
        embed.add_field(name="Recent sales", value=recent, inline=False)
    else:
        embed.add_field(name="Last sale", value="No sales yet.", inline=False)

    embed.set_footer(text="Last updated")
    embed.timestamp = discord.utils.utcnow()
    return embed


panel_lock = asyncio.Lock()


async def update_store_panel():
    """Edit the store info message (re-send it if it was deleted)."""
    info = cfg.get("store_panel") or {}
    if not info.get("channel"):
        return
    async with panel_lock:
        channel = bot.get_channel(info["channel"])
        if not channel:
            return
        has_banner = os.path.exists(BANNER_PATH)
        if info.get("message"):
            try:
                msg = await channel.fetch_message(info["message"])
                await msg.edit(embed=build_store_embed(has_banner and bool(msg.attachments)))
                return
            except discord.NotFound:
                pass
        file = discord.File(BANNER_PATH, filename="banner.png") if has_banner else None
        msg = await channel.send(embed=build_store_embed(has_banner), file=file)
        cfg["store_panel"]["message"] = msg.id
        save_config()


async def complete_sale(guild: discord.Guild, state: dict):
    if state.get("sale_id"):  # already recorded
        return
    amount, cur = parse_paid(state["paid"])
    sale = {
        "id": (sales[-1]["id"] + 1) if sales else 1,
        "ts": int(time.time()),
        "product": state["product"], "quantity": state.get("quantity", ""),
        "paid": state["paid"], "amount": amount, "currency": cur,
        "customer": state["owner"], "staff": state["done_by"], "rating": None,
    }
    sales.append(sale)
    save_json(SALES_FILE, sales)
    try:
        sale["order_id"] = db.sync_sale(sale, order_id=f"SS-{sale['id']:06d}")
        save_json(SALES_FILE, sales)
    except Exception as db_error:
        print(f"Dashboard database sync error: {db_error!r}")
    state["sale_id"] = sale["id"]
    save_tickets()

    vouch_ch = guild.get_channel(cfg["vouch_channel"]) if cfg.get("vouch_channel") else None
    if vouch_ch:
        vouch_embed = discord.Embed(
            title="💜 Verified Purchase",
            description=f"**Customer:** <@{sale['customer']}>\\n**Product:** {sale['product']}\\n**Order:** `SS-{sale['id']:06d}`\\n**Status:** Successfully delivered",
            color=PURPLE,
        )
        vouch_embed.set_footer(text=f"{STORE_NAME} • Verified customer order")
        await vouch_ch.send(embed=vouch_embed)

    # public "deal complete" embed - product name only, no price
    deal_ch = guild.get_channel(cfg["deal_channel"]) if cfg.get("deal_channel") else None
    if deal_ch:
        embed = discord.Embed(title="✅ Deal Complete", description=f"**Product:** {sale['product']}", color=PURPLE)
        embed.set_footer(text=f"{STORE_NAME} • Shop • Get • Support")
        logo = find_logo()
        files = []
        if logo:
            files.append(discord.File(logo, filename="logo.png"))
            embed.set_thumbnail(url="attachment://logo.png")
        await deal_ch.send(embed=embed, files=files)

    await update_store_panel()


# ----------------------------------------------------------------------------
# UPI QR
# ----------------------------------------------------------------------------
UPI_RE = re.compile(r"^[\w.\-]{2,256}@[A-Za-z][A-Za-z0-9.]{1,63}$")


def make_qr(upi: str, amount: float):
    query = urllib.parse.urlencode(
        {"pa": upi, "pn": STORE_NAME, "am": f"{amount:.2f}", "cu": "INR"},
        quote_via=urllib.parse.quote,
    )
    qr = qrcode.QRCode(error_correction=qrcode.constants.ERROR_CORRECT_M, box_size=12, border=3)
    qr.add_data(f"upi://pay?{query}")
    qr.make(fit=True)
    img = qr.make_image(fill_color="black", back_color="white").convert("RGB")
    buf = io.BytesIO()
    img.save(buf, "PNG")
    buf.seek(0)
    embed = discord.Embed(
        title=f"💳 Pay ₹{amount:,.2f}".replace(".00", ""),
        description=f"UPI ID: `{upi}`",
        color=PURPLE,
    )
    embed.set_image(url="attachment://upi_qr.png")
    embed.set_footer(text="Scan with any UPI app - the amount fills in automatically. Send the screenshot here after paying.")
    return embed, discord.File(buf, filename="upi_qr.png")


payment_flow_lock = asyncio.Lock()


def payment_ticket(channel):
    if not isinstance(channel, discord.TextChannel):
        return None
    state = get_state(channel)
    if not state or state.get("closed"):
        return None
    # Older purchase tickets may have been saved under a different kind.
    legacy_buy = (
        channel.name.lower().startswith("buy-")
        and channel.topic == f"ticket:{state.get('owner')}"
    )
    if state.get("kind") != "buy" and not legacy_buy:
        return None
    return state


class PaymentFlowView(discord.ui.View):
    def __init__(self, status=None):
        super().__init__(timeout=None)
        if status in ("received", "processing"):
            self.received.disabled = True
        if status != "received":
            self.processing.disabled = True

    async def check_staff_ticket(self, interaction):
        if not isinstance(interaction.user, discord.Member) or not is_staff(interaction.user):
            await interaction.response.send_message("Only staff can update payment status.", ephemeral=True)
            return None
        state = payment_ticket(interaction.channel)
        if not state:
            await interaction.response.send_message("Use this in an open purchase ticket.", ephemeral=True)
        return state

    @discord.ui.button(label="Payment Received", style=discord.ButtonStyle.success, custom_id="payment:received")
    async def received(self, interaction: discord.Interaction, button: discord.ui.Button):
        state = await self.check_staff_ticket(interaction)
        if not state:
            return
        async with payment_flow_lock:
            if state.get("payment_status") in ("received", "processing"):
                return await interaction.response.send_message("Payment was already confirmed.", ephemeral=True)
            state.update(payment_status="received", payment_confirmed_by=interaction.user.id,
                         payment_confirmed_at=int(time.time()))
            save_tickets()
            await interaction.response.edit_message(view=PaymentFlowView("received"))
            await interaction.channel.send(
                f"<@{state['owner']}> Payment received and confirmed. Our team will process your purchase shortly.",
                allowed_mentions=discord.AllowedMentions(users=[discord.Object(id=state['owner'])]))

    @discord.ui.button(label="Processing Purchase", style=discord.ButtonStyle.primary, custom_id="payment:processing")
    async def processing(self, interaction: discord.Interaction, button: discord.ui.Button):
        state = await self.check_staff_ticket(interaction)
        if not state:
            return
        async with payment_flow_lock:
            if state.get("payment_status") != "received":
                return await interaction.response.send_message("Confirm payment first, or processing was already started.", ephemeral=True)
            state.update(payment_status="processing", processing_by=interaction.user.id,
                         processing_at=int(time.time()))
            save_tickets()
            await interaction.response.edit_message(view=PaymentFlowView("processing"))
            product = discord.utils.escape_markdown(str(state.get("product") or "your order"))[:200]
            await interaction.channel.send(
                f"<@{state['owner']}> We are now processing your purchase of **{product}**. We will update you here when it is ready.",
                allowed_mentions=discord.AllowedMentions(users=[discord.Object(id=state['owner'])]))


def payment_view_for(channel):
    state = payment_ticket(channel)
    return PaymentFlowView(state.get("payment_status")) if state else None


@bot.command()
async def payment(ctx):
    """Post staff payment controls in an open purchase ticket."""
    if not isinstance(ctx.author, discord.Member) or not is_staff(ctx.author):
        return await ctx.send("Only staff can use this command.")
    view = payment_view_for(ctx.channel)
    if not view:
        return await ctx.send("Use this in an open purchase ticket.")
    await ctx.send("Staff: verify the payment in your payment account before pressing Payment Received.", view=view)


class UpiSelectView(discord.ui.View):
    def __init__(self, author_id: int, amount: float, channel=None):
        super().__init__(timeout=60)
        self.author_id = author_id
        self.amount = amount
        self.channel = channel
        options = [discord.SelectOption(label=u, value=u, emoji="💳") for u in cfg["upi_ids"][:25]]
        select = discord.ui.Select(placeholder="Choose which UPI to use", options=options)
        select.callback = self.picked
        self.add_item(select)

    async def picked(self, interaction: discord.Interaction):
        if interaction.user.id != self.author_id:
            return await interaction.response.send_message("Only the staff who ran !qr can choose.", ephemeral=True)
        embed, file = make_qr(interaction.data["values"][0], self.amount)
        await interaction.response.edit_message(content=None, embed=embed, attachments=[file], view=payment_view_for(self.channel))
        self.stop()


@bot.command()
async def qr(ctx, amount: str):
    """!qr 140rs - make a UPI QR for that amount."""
    if not is_staff(ctx.author):
        return await ctx.send("❌ Only staff can use this.")
    m = re.search(r"\d+(?:\.\d{1,2})?", amount)
    if not m or float(m.group()) <= 0:
        return await ctx.send("❌ Use it like `!qr 140rs`")
    value = float(m.group())
    if not cfg["upi_ids"]:
        return await ctx.send("❌ No UPI saved yet. An admin must run `!setqr <upi id>` first.")
    if len(cfg["upi_ids"]) == 1:
        embed, file = make_qr(cfg["upi_ids"][0], value)
        return await ctx.send(embed=embed, file=file, view=payment_view_for(ctx.channel))
    await ctx.send(f"Which UPI should be used for **₹{value:g}**?", view=UpiSelectView(ctx.author.id, value, ctx.channel))


@bot.command()
@admin
async def setqr(ctx, upi: str):
    """!setqr name@bank - save a UPI id (run it again to add more)."""
    upi = upi.strip().lower()
    if not UPI_RE.match(upi):
        return await ctx.send("❌ That doesn't look like a UPI id. Example: `shadowstore@okaxis`")
    if upi in cfg["upi_ids"]:
        return await ctx.send("That UPI is already saved.")
    cfg["upi_ids"].append(upi)
    save_config()
    await ctx.send(f"✅ UPI saved: `{upi}`\nSaved UPIs: " + ", ".join(f"`{u}`" for u in cfg["upi_ids"]))


@bot.command()
@admin
async def delqr(ctx, upi: str):
    """!delqr name@bank - remove a saved UPI id."""
    upi = upi.strip().lower()
    if upi not in cfg["upi_ids"]:
        return await ctx.send("That UPI is not saved.")
    cfg["upi_ids"].remove(upi)
    save_config()
    await ctx.send(f"🗑️ Removed `{upi}`")


@bot.command()
@admin
async def qrlist(ctx):
    await ctx.send("Saved UPIs: " + (", ".join(f"`{u}`" for u in cfg["upi_ids"]) or "none"))


# ----------------------------------------------------------------------------
# BLACKLIST (ban by id)
# ----------------------------------------------------------------------------
@bot.command()
@commands.has_permissions(ban_members=True)
async def bl(ctx, user: str, *, reason: str = "Blacklisted"):
    """!bl <user id> - ban that user (works even if they already left the server)."""
    m = re.search(r"\d{15,20}", user)
    if not m:
        return await ctx.send("❌ Use it like `!bl 123456789012345678`")
    uid = int(m.group())
    if uid in (ctx.author.id, bot.user.id):
        return await ctx.send("❌ I can't ban that user.")
    member = ctx.guild.get_member(uid)
    if member and ctx.author.id != ctx.guild.owner_id and member.top_role >= ctx.author.top_role:
        return await ctx.send("❌ That user has a role equal or higher than yours.")
    try:
        await ctx.guild.ban(discord.Object(id=uid), reason=f"{reason} (by {ctx.author})")
    except discord.NotFound:
        return await ctx.send("❌ No user exists with that id.")
    except discord.Forbidden:
        return await ctx.send("❌ I can't ban them. Give me **Ban Members** and put my role above theirs.")
    await ctx.send(f"🔨 <@{uid}> (`{uid}`) has been blacklisted and banned.")


# ----------------------------------------------------------------------------
# GIVEAWAYS
# ----------------------------------------------------------------------------
def parse_duration(text: str):
    """'2d' '3h' '2s' '1d12h30m' -> seconds (None if invalid)."""
    text = text.lower().strip()
    if not re.fullmatch(r"(\d+[smhdw])+", text):
        return None
    units = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}
    return sum(int(n) * units[u] for n, u in re.findall(r"(\d+)([smhdw])", text))


def giveaway_embed(g: dict) -> discord.Embed:
    ended = g.get("ended")
    embed = discord.Embed(
        title="🎉 GIVEAWAY ENDED 🎉" if ended else "🎉 GIVEAWAY 🎉",
        color=discord.Color.dark_grey() if ended else PURPLE,
    )
    lines = [f"**Prize:** {g['prize']}", f"**Winners:** {g['winners']}"]
    if ended:
        won = g.get("winner_ids") or []
        lines.append("**Winner(s):** " + (", ".join(f"<@{w}>" for w in won) if won else "No valid entries"))
    else:
        lines.append(f"**Ends:** <t:{g['end']}:R> (<t:{g['end']}:f>)")
    lines.append(f"**Hosted by:** <@{g['host']}>")
    lines.append(f"**Entries:** {len(g['entrants'])}")
    embed.description = "\n".join(lines)
    if not ended:
        embed.set_footer(text="Press the button to enter!")
    return embed


class GiveawayView(discord.ui.View):
    def __init__(self, disabled: bool = False):
        super().__init__(timeout=None)
        if disabled:
            for child in self.children:
                child.disabled = True

    @discord.ui.button(label="Enter Giveaway", emoji="🎉", style=discord.ButtonStyle.primary, custom_id="gw:enter")
    async def enter(self, interaction: discord.Interaction, button: discord.ui.Button):
        g = giveaways.get(str(interaction.message.id))
        if not g or g.get("ended"):
            return await interaction.response.send_message("This giveaway has ended.", ephemeral=True)
        uid = interaction.user.id
        if uid in g["entrants"]:
            g["entrants"].remove(uid)
            note = "You left the giveaway."
        else:
            g["entrants"].append(uid)
            note = "✅ You entered the giveaway. Good luck!"
        save_json(GIVEAWAYS_FILE, giveaways)
        await interaction.response.edit_message(embed=giveaway_embed(g))
        await interaction.followup.send(note, ephemeral=True)


async def end_giveaway(message_id: str, reroll: bool = False):
    g = giveaways.get(message_id)
    if not g:
        return False
    channel = bot.get_channel(g["channel"])
    pool = list(g["entrants"])
    g["winner_ids"] = random.sample(pool, min(g["winners"], len(pool))) if pool else []
    g["ended"] = True
    save_json(GIVEAWAYS_FILE, giveaways)
    if not channel:
        return True
    try:
        msg = await channel.fetch_message(int(message_id))
        await msg.edit(embed=giveaway_embed(g), view=GiveawayView(disabled=True))
        if g["winner_ids"]:
            mentions = ", ".join(f"<@{w}>" for w in g["winner_ids"])
            text = f"🎉 Congratulations {mentions}! You won **{g['prize']}**!"
            if reroll:
                text = "🔁 **Reroll!** " + text
            await msg.reply(text)
        else:
            await msg.reply("😕 Nobody entered, so there is no winner.")
    except discord.NotFound:
        pass
    return True


@tasks.loop(seconds=2)
async def giveaway_loop():
    now = int(time.time())
    for mid, g in list(giveaways.items()):
        if not g.get("ended") and g["end"] <= now:
            try:
                await end_giveaway(mid)
            except Exception as e:
                print(f"giveaway end error: {e!r}")


@giveaway_loop.before_loop
async def before_giveaway_loop():
    await bot.wait_until_ready()


@bot.command()
async def gw(ctx, *args):
    """!gw <prize> <winners> <time>  e.g. !gw Discord Nitro 2 1d"""
    if not is_staff(ctx.author):
        return await ctx.send("❌ Only staff can start giveaways.")
    if len(args) < 3 or not args[-2].isdigit():
        return await ctx.send("Usage: `!gw <prize> <how many winners> <time>` e.g. `!gw Discord Nitro 2 1d` (time: 2s, 30m, 3h, 2d)")
    seconds = parse_duration(args[-1])
    winners = int(args[-2])
    prize = " ".join(args[:-2])
    if not seconds or seconds > 90 * 86400:
        return await ctx.send("❌ Time must look like `2s`, `30m`, `3h`, `2d` (max 90 days).")
    if not 1 <= winners <= 50:
        return await ctx.send("❌ Winners must be between 1 and 50.")

    g = {
        "channel": ctx.channel.id, "prize": prize, "winners": winners,
        "end": int(time.time()) + seconds, "host": ctx.author.id,
        "entrants": [], "ended": False, "winner_ids": [],
    }
    msg = await ctx.send(embed=giveaway_embed(g), view=GiveawayView())
    giveaways[str(msg.id)] = g
    save_json(GIVEAWAYS_FILE, giveaways)
    try:
        await ctx.message.delete()
    except discord.Forbidden:
        pass


@bot.command()
async def gend(ctx, message_id: str):
    """!gend <giveaway message id> - end it right now."""
    if not is_staff(ctx.author):
        return await ctx.send("❌ Only staff can do this.")
    g = giveaways.get(message_id)
    if not g or g.get("ended"):
        return await ctx.send("❌ No running giveaway with that message id.")
    await end_giveaway(message_id)


@bot.command()
async def greroll(ctx, message_id: str):
    """!greroll <giveaway message id> - pick new winner(s) from the entries."""
    if not is_staff(ctx.author):
        return await ctx.send("❌ Only staff can do this.")
    g = giveaways.get(message_id)
    if not g or not g.get("ended"):
        return await ctx.send("❌ That giveaway hasn't ended (or the id is wrong).")
    await end_giveaway(message_id, reroll=True)


@bot.command()
@admin
async def setstoreinfo(ctx, channel: discord.TextChannel):
    """!setstoreinfo #channel - post the store info panel there (it edits itself after every sale)."""
    cfg["store_panel"] = {"channel": channel.id, "message": None}
    save_config()
    await update_store_panel()
    await ctx.send(f"✅ Store info panel posted in {channel.mention}. It will update after every sale.")


@bot.command()
@admin
async def setdealchannel(ctx, channel: discord.TextChannel):
    """!setdealchannel #channel - where "Deal Complete" embeds are posted."""
    cfg["deal_channel"] = channel.id
    save_config()
    await ctx.send(f"✅ Deal complete messages will be posted in {channel.mention}")


@bot.command(name="sales")
async def sales_report(ctx, period: str = "all"):
    """!sales [today|week|month|all] - summarize completed sales."""
    if not isinstance(ctx.author, discord.Member) or not is_staff(ctx.author):
        return await ctx.send("❌ Staff only.")
    period = period.lower()
    now = datetime.datetime.now(TZ)
    today = now.replace(hour=0, minute=0, second=0, microsecond=0)
    starts = {
        "today": today,
        "week": today - datetime.timedelta(days=today.weekday()),
        "month": today.replace(day=1),
        "all": None,
    }
    if period not in starts:
        return await ctx.send("Usage: `!sales [today|week|month|all]`")
    start = starts[period]
    rows = [s for s in sales if not start or int(s.get("ts", 0)) >= int(start.timestamp())]
    totals = sum_by_currency(rows)
    embed = discord.Embed(title=f"📊 {STORE_NAME} Sales • {period.title()}", color=PURPLE)
    embed.add_field(name="Completed orders", value=str(len(rows)), inline=True)
    embed.add_field(name="Revenue", value=money(totals), inline=True)
    ratings = [int(s["rating"]) for s in rows if s.get("rating")]
    embed.add_field(name="Average rating", value=f"{sum(ratings)/len(ratings):.1f}/5" if ratings else "—", inline=True)
    if rows:
        latest = rows[-1]
        embed.add_field(name="Latest sale", value=f"{latest.get('product','—')} • {latest.get('paid','—')}\nCustomer: <@{latest.get('customer')}>\nStaff: <@{latest.get('staff')}>", inline=False)
    await ctx.send(embed=embed)


# ----------------------------------------------------------------------------
# HELP + ERRORS
# ----------------------------------------------------------------------------
@bot.command(name="help")
async def help_cmd(ctx):
    embed = discord.Embed(title="Store Bot Commands", color=discord.Color.blurple())
    embed.add_field(name="Setup", value=(
        "`!ticketpanel` `!verifypanel`\n"
        "`!setverifyrole @role` `!setstaffrole @role`\n"
        "`!setticketcategory <id>` `!setwelcome #channel`\n"
        "`!setvouch #vouches` `!setdealchannel #channel`\n"
        "`!settranscript #channel` (ticket transcripts)\n"
        "`!setstoreinfo #channel` (auto-updating sales panel)"
    ), inline=False)
    embed.add_field(name="Payments & Moderation", value=(
        "`!setqr <upi id>` `!delqr <upi id>` `!qrlist`\n"
        "`!qr 140rs` → QR with the amount filled in\n"
        "`!payment` → show payment controls in a purchase ticket\n"
        "`!bl <user id>` → ban a user"
    ), inline=False)
    embed.add_field(name="Sales", value="`!sales` `!sales today` `!sales week` `!sales month` `!sales all`", inline=False)
    embed.add_field(name="Giveaways", value=(
        "`!gw <prize> <winners> <time>` e.g. `!gw Nitro 2 1d`\n"
        "`!gend <msg id>` `!greroll <msg id>`"
    ), inline=False)
    embed.add_field(name="Products", value=(
        "`!restockc <channel id>`\n"
        "`!restock <product name> <quantity> <price> [image]`\n"
        "`!addimage <product name> <link>`\n"
        '`!showcase "<title>" "line1" "line2" ... [image]`\n'
        "`!setlogo` (attach your logo)\n"
        "`!productpanel` → Restock / Showcase buttons with forms\n"
        "`!setcustomerrole @role` → role given after delivery is confirmed\n"
        "`!catalogadd <name> <emoji>` → add a product to the customer menu\n"
        "`!cataloghere` → post the customer product menu\n"
        "`!catalogremove <name>`"
    ), inline=False)
    embed.add_field(name="In tickets (staff)", value=(
        "`@bot done` → bot scans the whole ticket and fills product / quantity / paid\n"
        "fix manually: `@bot done Product | Quantity | Paid`"
    ), inline=False)
    await ctx.send(embed=embed)


@bot.event
async def on_command_error(ctx, error):
    if isinstance(error, commands.MissingPermissions):
        needed = ", ".join(p.replace("_", " ").title() for p in error.missing_permissions)
        await ctx.send(f"❌ You need **{needed}** permission to use this.")
    elif isinstance(error, (commands.MissingRequiredArgument, commands.BadArgument)):
        await ctx.send(f"❌ Wrong usage. Type `{PREFIX}help` to see the commands.")
    elif isinstance(error, commands.CommandNotFound):
        pass
    else:
        raise error


if __name__ == "__main__":
    if not TOKEN:
        raise SystemExit("Set DISCORD_TOKEN in your .env file")
    bot.run(TOKEN)
