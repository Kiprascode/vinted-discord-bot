import os
import asyncio
import json
from dataclasses import dataclass
from typing import Optional, List, Dict, Any
from datetime import datetime, timezone

import aiohttp
import aiosqlite
import discord
from discord import app_commands
from dotenv import load_dotenv

load_dotenv()

DISCORD_TOKEN = os.getenv("DISCORD_TOKEN", "")
APIFY_TOKEN = os.getenv("APIFY_TOKEN", "")
ALERT_CHANNEL_ID = int(os.getenv("ALERT_CHANNEL_ID", "0"))
POLL_SECONDS = int(os.getenv("POLL_SECONDS", "60"))

if not DISCORD_TOKEN:
    raise RuntimeError("Missing DISCORD_TOKEN in .env")
if not APIFY_TOKEN:
    raise RuntimeError("Missing APIFY_TOKEN in .env")
if not ALERT_CHANNEL_ID:
    raise RuntimeError("Missing ALERT_CHANNEL_ID in .env")

DB_PATH = "vinted_watch.db"

# Minimalus kategorijų sąrašas (pradžiai).
# Jei norėsi – išplėsim iki pilno katalogo + autocomplete.
CATEGORIES = {
    "Vyriški drabužiai": 5,
    "Moteriški drabužiai": 1904,
    "Avalynė": 1231,
    "Aksesuarai": 1910,
    "Elektronika": 1918,
    "Namai": 1916,
}

@dataclass
class Watch:
    id: int
    user_id: int
    region: str            # pvz. "LT", "PL", "FI" (arba kelių regionų strategiją darysim vėliau)
    category_id: int
    max_price: float
    keywords: str          # paprastas tekstas
    is_enabled: bool

async def init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
        CREATE TABLE IF NOT EXISTS watches (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            region TEXT NOT NULL,
            category_id INTEGER NOT NULL,
            max_price REAL NOT NULL,
            keywords TEXT NOT NULL,
            is_enabled INTEGER NOT NULL DEFAULT 1
        );
        """)
        await db.execute("""
        CREATE TABLE IF NOT EXISTS seen_items (
            watch_id INTEGER NOT NULL,
            item_id TEXT NOT NULL,
            seen_at TEXT NOT NULL,
            PRIMARY KEY (watch_id, item_id)
        );
        """)
        await db.commit()

async def add_watch(user_id: int, region: str, category_id: int, max_price: float, keywords: str) -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "INSERT INTO watches(user_id, region, category_id, max_price, keywords, is_enabled) VALUES (?, ?, ?, ?, ?, 1)",
            (user_id, region, category_id, max_price, keywords.strip()),
        )
        await db.commit()
        return cur.lastrowid

async def list_watches(user_id: int) -> List[Watch]:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "SELECT id, user_id, region, category_id, max_price, keywords, is_enabled FROM watches WHERE user_id=? ORDER BY id DESC",
            (user_id,),
        )
        rows = await cur.fetchall()
    return [Watch(*r[:6], bool(r[6])) for r in rows]

async def set_watch_enabled(watch_id: int, user_id: int, enabled: bool) -> bool:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "UPDATE watches SET is_enabled=? WHERE id=? AND user_id=?",
            (1 if enabled else 0, watch_id, user_id),
        )
        await db.commit()
        return cur.rowcount > 0

async def delete_watch(watch_id: int, user_id: int) -> bool:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("DELETE FROM watches WHERE id=? AND user_id=?", (watch_id, user_id))
        await db.execute("DELETE FROM seen_items WHERE watch_id=?", (watch_id,))
        await db.commit()
        return cur.rowcount > 0

async def mark_seen(watch_id: int, item_id: str) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT OR IGNORE INTO seen_items(watch_id, item_id, seen_at) VALUES (?, ?, ?)",
            (watch_id, item_id, datetime.now(timezone.utc).isoformat()),
        )
        await db.commit()

async def is_seen(watch_id: int, item_id: str) -> bool:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "SELECT 1 FROM seen_items WHERE watch_id=? AND item_id=? LIMIT 1",
            (watch_id, item_id),
        )
        row = await cur.fetchone()
    return row is not None

# ----------------------------
# Apify fetch (Vinted Search Scraper)
# ----------------------------
# Pastaba: Apify aktoriaus input schema gali kisti. Jei paleidus grąžina klaidą, atsiųsk klaidą – pritaikysiu input.
# Idėja: paleidžiam Actor run -> paimam dataset items -> grąžinam top naujus.
APIFY_ACTOR = "stealth_mode/vinted-product-search-scraper"

async def apify_run_search(session: aiohttp.ClientSession, watch: Watch) -> List[Dict[str, Any]]:
    """
    Grąžina sąrašą item'ų (dict). Kiekvienas item turėtų turėt: id, title, price, currency, url, image.
    """
    # Minimalus input (dažnai pakanka): keyword + category + price cap.
    # Regioną čia paliekam kaip papildomą filtrą (jei aktorius palaiko).
    actor_input = {
        "search": watch.keywords,
        "categoryId": watch.category_id,
        "maxPrice": watch.max_price,
        "limit": 20,
        "country": watch.region,  # jei aktorius nepalaiko - išmes klaidą, tada nuimsim.
        "sort": "newest",
    }

    run_url = f"https://api.apify.com/v2/acts/{APIFY_ACTOR}/runs?token={APIFY_TOKEN}"
    async with session.post(run_url, json=actor_input, timeout=60) as resp:
        if resp.status >= 400:
            txt = await resp.text()
            raise RuntimeError(f"Apify run failed ({resp.status}): {txt}")
        run_data = await resp.json()

    run_id = run_data["data"]["id"]

    # Palaukiam, kol run baigsis (poll)
    status_url = f"https://api.apify.com/v2/actor-runs/{run_id}?token={APIFY_TOKEN}"
    for _ in range(30):
        await asyncio.sleep(2)
        async with session.get(status_url, timeout=60) as resp:
            sd = await resp.json()
            status = sd["data"]["status"]
            if status in ("SUCCEEDED", "FAILED", "ABORTED", "TIMED-OUT"):
                if status != "SUCCEEDED":
                    raise RuntimeError(f"Apify run ended with status={status}")
                dataset_id = sd["data"]["defaultDatasetId"]
                break
    else:
        raise RuntimeError("Apify run timeout waiting for completion")

    items_url = f"https://api.apify.com/v2/datasets/{dataset_id}/items?clean=true&token={APIFY_TOKEN}"
    async with session.get(items_url, timeout=60) as resp:
        if resp.status >= 400:
            txt = await resp.text()
            raise RuntimeError(f"Apify dataset fetch failed ({resp.status}): {txt}")
        items = await resp.json()

    # Normalizacija (kad vėliau būtų stabilu)
    norm = []
    for it in items:
        item_id = str(it.get("id") or it.get("itemId") or it.get("listingId") or "")
        if not item_id:
            continue
        url = it.get("url") or it.get("link") or ""
        title = it.get("title") or it.get("name") or "Vinted item"
        price = it.get("price")
        currency = it.get("currency") or "EUR"
        image = it.get("image") or it.get("imageUrl") or it.get("photo") or None
        # Jei price ateina kaip string, pabandom paverst
        try:
            price_val = float(price)
        except Exception:
            price_val = None

        norm.append({
            "id": item_id,
            "url": url,
            "title": title,
            "price": price_val,
            "currency": currency,
            "image": image,
            "raw": it,
        })

    # Filtruojam pagal max kainą (jei aktorius nepadarė)
    out = []
    for it in norm:
        if it["price"] is None:
            continue
        if it["price"] <= watch.max_price:
            out.append(it)

    return out

# ----------------------------
# Discord UI
# ----------------------------
class RegionSelect(discord.ui.Select):
    def __init__(self):
        options = [
            discord.SelectOption(label="Lietuva (LT)", value="LT"),
            discord.SelectOption(label="Lenkija (PL)", value="PL"),
            discord.SelectOption(label="Suomija (FI)", value="FI"),
        ]
        super().__init__(placeholder="Pasirink regioną", min_values=1, max_values=1, options=options)

    async def callback(self, interaction: discord.Interaction):
        view: CreateWatchView = self.view  # type: ignore
        view.region = self.values[0]
        await interaction.response.defer()
        await view.refresh(interaction)

class CategorySelect(discord.ui.Select):
    def __init__(self):
        options = [discord.SelectOption(label=k, value=str(v)) for k, v in CATEGORIES.items()]
        super().__init__(placeholder="Pasirink kategoriją", min_values=1, max_values=1, options=options)

    async def callback(self, interaction: discord.Interaction):
        view: CreateWatchView = self.view  # type: ignore
        view.category_id = int(self.values[0])
        await interaction.response.defer()
        await view.refresh(interaction)

class WatchModal(discord.ui.Modal, title="Filtro nustatymai"):
    max_price = discord.ui.TextInput(label="Max kaina (EUR)", placeholder="pvz. 20", required=True, max_length=10)
    keywords = discord.ui.TextInput(label="Keyword'ai", placeholder="pvz. nike air force", required=True, max_length=80)

    def __init__(self, view_ref: "CreateWatchView"):
        super().__init__()
        self.view_ref = view_ref

    async def on_submit(self, interaction: discord.Interaction):
        try:
            price = float(str(self.max_price.value).replace(",", "."))
        except Exception:
            await interaction.response.send_message("Max kaina turi būti skaičius.", ephemeral=True)
            return

        self.view_ref.max_price = price
        self.view_ref.keywords = str(self.keywords.value).strip()
        await interaction.response.defer()
        await self.view_ref.refresh(interaction)

class CreateWatchView(discord.ui.View):
    def __init__(self, author_id: int):
        super().__init__(timeout=300)
        self.author_id = author_id
        self.region: Optional[str] = None
        self.category_id: Optional[int] = None
        self.max_price: Optional[float] = None
        self.keywords: Optional[str] = None

        self.add_item(RegionSelect())
        self.add_item(CategorySelect())

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return interaction.user.id == self.author_id

    def summary_text(self) -> str:
        return (
            f"Regionas: **{self.region or '—'}**\n"
            f"Kategorija ID: **{self.category_id or '—'}**\n"
            f"Max kaina: **{self.max_price if self.max_price is not None else '—'}**\n"
            f"Keyword'ai: **{self.keywords or '—'}**\n"
        )

    async def refresh(self, interaction: discord.Interaction):
        content = "Sukuriam watch:\n\n" + self.summary_text()
        await interaction.edit_original_response(content=content, view=self)

    @discord.ui.button(label="Įvesti kainą + keyword", style=discord.ButtonStyle.primary)
    async def open_modal(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.send_modal(WatchModal(self))

    @discord.ui.button(label="Išsaugot", style=discord.ButtonStyle.success)
    async def save(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not (self.region and self.category_id and self.max_price is not None and self.keywords):
            await interaction.response.send_message("Trūksta nustatymų. Susipildyk viską.", ephemeral=True)
            return
        wid = await add_watch(interaction.user.id, self.region, self.category_id, self.max_price, self.keywords)
        await interaction.response.send_message(f"OK, išsaugota. Watch ID: **{wid}**", ephemeral=True)
        self.stop()

    @discord.ui.button(label="Atšaukt", style=discord.ButtonStyle.secondary)
    async def cancel(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.send_message("Atšaukta.", ephemeral=True)
        self.stop()

class ListingView(discord.ui.View):
    def __init__(self, url: str):
        super().__init__(timeout=None)
        self.add_item(discord.ui.Button(label="Open/Buy", url=url, style=discord.ButtonStyle.link))

# ----------------------------
# Discord bot
# ----------------------------
intents = discord.Intents.default()
client = discord.Client(intents=intents)
tree = app_commands.CommandTree(client)

@tree.command(name="watch_create", description="Sukurt naują Vinted watch per botą")
async def watch_create(interaction: discord.Interaction):
    view = CreateWatchView(author_id=interaction.user.id)
    await interaction.response.send_message("Start:", view=view, ephemeral=True)

@tree.command(name="watch_list", description="Parodo tavo watch'us")
async def watch_list(interaction: discord.Interaction):
    watches = await list_watches(interaction.user.id)
    if not watches:
        await interaction.response.send_message("Neturi watch'ų.", ephemeral=True)
        return
    lines = []
    for w in watches:
        lines.append(
            f"**{w.id}** | {w.region} | cat:{w.category_id} | <= {w.max_price}€ | `{w.keywords}` | "
            f"{'ON' if w.is_enabled else 'OFF'}"
        )
    await interaction.response.send_message("\n".join(lines), ephemeral=True)

@tree.command(name="watch_pause", description="Išjungia watch (ID)")
@app_commands.describe(watch_id="Watch ID")
async def watch_pause(interaction: discord.Interaction, watch_id: int):
    ok = await set_watch_enabled(watch_id, interaction.user.id, False)
    await interaction.response.send_message("OK." if ok else "Neradau tokio watch ID.", ephemeral=True)

@tree.command(name="watch_resume", description="Įjungia watch (ID)")
@app_commands.describe(watch_id="Watch ID")
async def watch_resume(interaction: discord.Interaction, watch_id: int):
    ok = await set_watch_enabled(watch_id, interaction.user.id, True)
    await interaction.response.send_message("OK." if ok else "Neradau tokio watch ID.", ephemeral=True)

@tree.command(name="watch_delete", description="Ištrina watch (ID)")
@app_commands.describe(watch_id="Watch ID")
async def watch_delete_cmd(interaction: discord.Interaction, watch_id: int):
    ok = await delete_watch(watch_id, interaction.user.id)
    await interaction.response.send_message("OK." if ok else "Neradau tokio watch ID.", ephemeral=True)

@tree.command(name="categories", description="Parodo pradines kategorijas")
async def categories(interaction: discord.Interaction):
    txt = "\n".join([f"- {k}: `{v}`" for k, v in CATEGORIES.items()])
    await interaction.response.send_message(txt, ephemeral=True)

async def poll_loop():
    await client.wait_until_ready()
    channel = client.get_channel(ALERT_CHANNEL_ID)
    if channel is None:
        # pabandom fetch'int
        channel = await client.fetch_channel(ALERT_CHANNEL_ID)

    async with aiohttp.ClientSession() as session:
        while not client.is_closed():
            try:
                # paimam visus enabled watch'us
                async with aiosqlite.connect(DB_PATH) as db:
                    cur = await db.execute(
                        "SELECT id, user_id, region, category_id, max_price, keywords, is_enabled FROM watches WHERE is_enabled=1"
                    )
                    rows = await cur.fetchall()
                watches = [Watch(*r[:6], bool(r[6])) for r in rows]

                for w in watches:
                    items = await apify_run_search(session, w)
                    # siųst tik naujus
                    # (čia darom newest->oldest, todėl reverse kad senesni pirmi)
                    for it in reversed(items):
                        if await is_seen(w.id, it["id"]):
                            continue
                        await mark_seen(w.id, it["id"])

                        embed = discord.Embed(
                            title=it["title"],
                            description=f"**{it['price']} {it['currency']}** | region: {w.region} | watch: {w.id}",
                        )
                        if it.get("url"):
                            embed.url = it["url"]
                        if it.get("image"):
                            embed.set_thumbnail(url=it["image"])

                        view = ListingView(url=it["url"] or "https://www.vinted.com")
                        await channel.send(embed=embed, view=view)

            except Exception as e:
                # nenumušt loop'o dėl vienos klaidos
                try:
                    await channel.send(f"Poll error: `{type(e).__name__}: {e}`")
                except Exception:
                    pass

            await asyncio.sleep(POLL_SECONDS)

@client.event
async def on_ready():
    await init_db()
    await tree.sync()
    print(f"Logged in as {client.user} (guilds={len(client.guilds)})")
    client.loop.create_task(poll_loop())

client.run(DISCORD_TOKEN)
