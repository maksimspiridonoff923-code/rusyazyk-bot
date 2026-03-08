import logging
import asyncio
import time
import re
import requests
import urllib3
import urllib.parse
import os as _os
import json as _json
import atexit as _atexit
import collections as _collections
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    Application, CommandHandler, MessageHandler,
    CallbackQueryHandler, ContextTypes, filters
)

urllib3.disable_warnings()

try:
    from crawler import search_db, format_search_results, db_stats, DB_PATH
    _DB_AVAILABLE = _os.path.exists(DB_PATH)
except ImportError:
    _DB_AVAILABLE = False
    def search_db(q, **kw): return []
    def format_search_results(r, **kw): return ""
    def db_stats(**kw): return "Модуль crawler.py не найден рядом с ботом."

def _rag_local(query: str, topic: str = None, limit: int = 4) -> str:
    if not _DB_AVAILABLE:
        return ""
    results = search_db(query, topic=topic, limit=limit)
    return format_search_results(results, max_chars_per=500)

TELEGRAM_TOKEN = ""
GROQ_API_KEY   = ""
GROQ_MODEL     = "meta-llama/llama-4-maverick-17b-128e-instruct"
GROQ_URL       = "https://api.groq.com/openai/v1/chat/completions"

import hashlib, sqlite3 as _sqlite3, threading as _threading

_CACHE_DB   = _os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "cache.db")
_CACHE_TTL  = 60 * 60 * 24 * 30
_CACHE_MAX  = 10_000
_cache_lock = _threading.Lock()

def _init_cache_db():
    conn = _sqlite3.connect(_CACHE_DB, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS cache (
            key        TEXT PRIMARY KEY,
            mode       TEXT,
            query      TEXT,
            answer     TEXT,
            hits       INTEGER DEFAULT 1,
            created_at REAL,
            used_at    REAL
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_used ON cache(used_at)")
    conn.commit()
    return conn

_CACHE_CONN = _init_cache_db()

def _cache_key(mode: str, text: str) -> str:
    return hashlib.md5(f"{mode}:{text.strip().lower()}".encode()).hexdigest()

def _cache_get(mode: str, text: str):
    key = _cache_key(mode, text)
    with _cache_lock:
        row = _CACHE_CONN.execute(
            "SELECT answer, created_at FROM cache WHERE key=?", (key,)
        ).fetchone()
        if row:
            answer, created = row
            if time.time() - created < _CACHE_TTL:
                _CACHE_CONN.execute(
                    "UPDATE cache SET used_at=?, hits=hits+1 WHERE key=?",
                    (time.time(), key)
                )
                _CACHE_CONN.commit()
                return answer
            else:
                _CACHE_CONN.execute("DELETE FROM cache WHERE key=?", (key,))
                _CACHE_CONN.commit()
    return None

def _cache_set(mode: str, text: str, answer: str):
    key = _cache_key(mode, text)
    now = time.time()
    with _cache_lock:
        _CACHE_CONN.execute("""
            INSERT OR REPLACE INTO cache(key, mode, query, answer, hits, created_at, used_at)
            VALUES (?, ?, ?, ?, 1, ?, ?)
        """, (key, mode, text.strip()[:200], answer, now, now))
        _CACHE_CONN.commit()
        count = _CACHE_CONN.execute("SELECT COUNT(*) FROM cache").fetchone()[0]
        if count > _CACHE_MAX:
            _CACHE_CONN.execute("""
                DELETE FROM cache WHERE key IN (
                    SELECT key FROM cache ORDER BY used_at ASC LIMIT ?
                )
            """, (count - _CACHE_MAX + 100,))
            _CACHE_CONN.commit()

def _cache_stats() -> dict:
    with _cache_lock:
        total  = _CACHE_CONN.execute("SELECT COUNT(*) FROM cache").fetchone()[0]
        hits   = _CACHE_CONN.execute("SELECT SUM(hits)-COUNT(*) FROM cache").fetchone()[0] or 0
        top    = _CACHE_CONN.execute(
            "SELECT mode, COUNT(*) c FROM cache GROUP BY mode ORDER BY c DESC LIMIT 5"
        ).fetchall()
    return {"total": total, "hits": int(hits), "by_mode": top}

def _on_exit():
    try: _CACHE_CONN.close()
    except Exception: pass
_atexit.register(_on_exit)

_RATE_WINDOW = 60
_RATE_LIMIT  = 20
_rate_data: dict = {}
_rate_lock = _threading.Lock()

def _check_rate(user_id: int) -> tuple:
    now = time.time()
    uid = str(user_id)
    with _rate_lock:
        if uid not in _rate_data:
            _rate_data[uid] = _collections.deque()
        dq = _rate_data[uid]
        while dq and now - dq[0] > _RATE_WINDOW:
            dq.popleft()
        if len(dq) >= _RATE_LIMIT:
            return False, 0
        dq.append(now)
        return True, _RATE_LIMIT - len(dq)

_STATS_FILE = _os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "stats.json")

def _load_stats() -> dict:
    try:
        if _os.path.exists(_STATS_FILE):
            with open(_STATS_FILE, encoding="utf-8") as f:
                return _json.load(f)
    except Exception as e:
        logging.warning(f"Не удалось загрузить stats.json: {e}")
    return {"total": 0, "users": [], "modes": {}, "cache_hits": 0, "today": {}, "since": time.strftime("%d.%m.%Y")}

def _save_stats_file(stats: dict):
    try:
        with open(_STATS_FILE, "w", encoding="utf-8") as f:
            _json.dump(stats, f, ensure_ascii=False, indent=2)
    except Exception as e:
        logging.warning(f"Не удалось сохранить stats.json: {e}")

def _track(user_id: int, mode: str, text: str, from_cache: bool = False):
    s = _load_stats()
    s["total"] += 1
    today = time.strftime("%Y-%m-%d")
    if s.get("today", {}).get("date") != today:
        s["today"] = {"date": today, "count": 0}
    s["today"]["count"] = s["today"].get("count", 0) + 1
    uid = str(user_id)
    if uid not in s["users"]:
        s["users"].append(uid)
    s["modes"][mode] = s["modes"].get(mode, 0) + 1
    if from_cache:
        s["cache_hits"] = s.get("cache_hits", 0) + 1
    _save_stats_file(s)

def _validate_and_fix(answer: str, original_question: str, system: str) -> str:
    q = original_question.lower()

    hallucination_markers = [
        "как языковая модель", "как ИИ", "я не могу", "не имею возможности",
        "согласно моим данным обучения", "на момент моего обучения",
    ]
    for marker in hallucination_markers:
        if marker.lower() in answer.lower():
            return "⚠️ Не удалось получить точный ответ. Попробуй переформулировать."

    if len(answer.strip().splitlines()) < 2:
        return "⚠️ Ответ получился слишком коротким. Попробуй ещё раз."

    alternation_roots = ["зар","гор","рост","лаг","лож","бер","раст","скак","мак","равн","клон","твор","плав","кас","мир"]
    if any(kw in q for kw in alternation_roots) and "исключ" not in answer.lower():
        hint = _get_rule_hint(original_question)
        if hint:
            answer += "\n\n" + hint.split(":", 1)[-1].strip()

    if ("н/нн" in q or "н и нн" in q or "нн" in q) and "пример" not in answer.lower():
        hint = _get_rule_hint(original_question)
        if hint:
            answer += "\n\n📌 Примеры из базы:" + hint.split("Примеры:", 1)[-1] if "Примеры:" in hint else ""

    if ("пре/" in q or "при/" in q or "пре-при" in q) and "значени" not in answer.lower():
        hint = _get_rule_hint(original_question)
        if hint:
            answer += "\n" + hint.split(":", 1)[-1].strip()[:300]

    return answer

async def ask_ai(system: str, user: str, history: list = None,
                validate: bool = True, temperature: float = 0.2, max_tokens: int = 1024) -> str:
    messages = [{"role": "system", "content": system}]
    if history:
        messages.extend(history)
    messages.append({"role": "user", "content": user})

    for attempt in range(3):
        try:
            resp = await asyncio.to_thread(
                lambda: requests.post(
                    GROQ_URL,
                    headers={
                        "Authorization": f"Bearer {GROQ_API_KEY}",
                        "Content-Type": "application/json"
                    },
                    json={
                        "model": GROQ_MODEL,
                        "messages": messages,
                        "temperature": temperature,
                        "max_tokens": max_tokens,
                    },
                    timeout=35
                )
            )
            if resp.status_code == 429:
                wait = 3 * (attempt + 1)
                await asyncio.sleep(wait)
                continue

            data = resp.json()

            if "error" in data:
                err = data["error"].get("message", "неизвестная ошибка")
                if "rate_limit" in err.lower() or "429" in err:
                    await asyncio.sleep(3 * (attempt + 1))
                    continue
                return f"⚠️ Ошибка API: {err}"

            choices = data.get("choices", [])
            if not choices:
                return "⚠️ Пустой ответ от API. Попробуй ещё раз."

            answer = choices[0]["message"]["content"].strip()
            if not answer:
                return "⚠️ Пустой ответ. Переформулируй вопрос."

            if validate:
                answer = _validate_and_fix(answer, user, system)
            return answer

        except requests.exceptions.Timeout:
            if attempt < 2:
                await asyncio.sleep(2)
                continue
            return "⚠️ Groq не отвечает. Попробуй через минуту."
        except Exception as e:
            if attempt < 2:
                await asyncio.sleep(1)
                continue
            return f"⚠️ Ошибка соединения: {type(e).__name__}"

    return "⚠️ Groq недоступен после 3 попыток. Попробуй позже."

HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}

def _clean_html(html: str, max_len: int = 500) -> str:
    text = re.sub(r'<script[^>]*>.*?</script>', '', html, flags=re.DOTALL)
    text = re.sub(r'<style[^>]*>.*?</style>', '', text, flags=re.DOTALL)
    text = re.sub(r'<[^>]+>', ' ', text)
    text = re.sub(r'&[a-z]+;', ' ', text)
    text = re.sub(r'\s+', ' ', text).strip()
    return text[:max_len] if text else ""

def _fetch(url: str, timeout: int = 6) -> str:
    try:
        r = requests.get(url, timeout=timeout, headers=HEADERS)
        r.encoding = r.apparent_encoding
        return r.text
    except Exception:
        return ""

def _scrape(url: str, label: str, min_len: int = 40, max_p: int = 3, max_chars: int = 500) -> str:
    try:
        html = _fetch(url)
        paras = re.findall(r'<p[^>]*>(.*?)</p>', html, re.DOTALL)
        chunks = [_clean_html(p, 200) for p in paras[:10] if len(_clean_html(p)) > min_len]
        text = " ".join(chunks[:max_p])[:max_chars]
        return f"[{label}]: {text}" if text else ""
    except Exception:
        return ""

def _scrape_gramota_orfo(word: str) -> str:
    html = _fetch(f"https://gramota.ru/poisk?query={urllib.parse.quote(word)}&mode=orfo")
    match = re.search(r'<div[^>]*class="[^"]*result[^"]*"[^>]*>(.*?)</div>', html, re.DOTALL)
    text = _clean_html(match.group(1), 400) if match else ""
    if not text:
        paras = re.findall(r'<p[^>]*>(.*?)</p>', html, re.DOTALL)
        text = " | ".join(_clean_html(p, 200) for p in paras if len(_clean_html(p)) > 40)[:400]
    return f"[gramota.ru]: {text}" if text else ""

def _scrape_ushakov(word: str) -> str:
    html = _fetch(f"https://ushakovdictionary.ru/word.php?wordid={urllib.parse.quote(word)}")
    match = re.search(r'<div[^>]*class="[^"]*definition[^"]*"[^>]*>(.*?)</div>', html, re.DOTALL)
    text = _clean_html(match.group(1), 400) if match else ""
    if not text:
        paras = re.findall(r'<p[^>]*>(.*?)</p>', html, re.DOTALL)
        text = " ".join(_clean_html(p, 200) for p in paras[:5] if len(_clean_html(p)) > 30)[:400]
    return f"[Ушаков]: {text}" if text else ""

def _scrape_morpheme(word: str) -> str:
    html = _fetch(f"https://morphemeonline.ru/{urllib.parse.quote(word.lower())}/")
    match = re.search(r'<div[^>]*id="word_morpheme"[^>]*>(.*?)</div>', html, re.DOTALL)
    text = _clean_html(match.group(1), 300) if match else ""
    if not text:
        paras = re.findall(r'<p[^>]*>(.*?)</p>', html, re.DOTALL)
        text = " ".join(_clean_html(p, 150) for p in paras[:4] if len(_clean_html(p)) > 20)[:300]
    return f"[morphemeonline.ru]: {text}" if text else ""

def _rag_spell(word: str) -> str:
    q = urllib.parse.quote(word)
    parts = [
        _rag_local(word, topic="орфография"),
        _scrape_gramota_orfo(word),
        _scrape(f"https://rus-orfografia.ru/?s={q}", "rus-orfografia.ru"),
    ]
    return "\n".join(p for p in parts if p)

def _rag_word(word: str) -> str:
    q = urllib.parse.quote(word)
    parts = [
        _rag_local(word, topic="словарь"),
        _scrape(f"https://gramota.ru/poisk?query={q}&mode=all", "gramota.ru", min_len=30),
        _scrape_ushakov(word),
        _scrape(f"https://slovarozhegova.ru/word.php?wordid={q}", "Ожегов", min_len=30, max_chars=400),
    ]
    return "\n".join(p for p in parts if p)

def _rag_rule(query: str) -> str:
    q = urllib.parse.quote(query)
    parts = [
        _rag_local(query, topic="правила", limit=5),
        _scrape(f"https://gramota.ru/spravka/rules/?query={q}", "gramota.ru", max_p=4, max_chars=600),
        _scrape(f"https://rus-orfografia.ru/?s={q}", "rus-orfografia.ru"),
    ]
    return "\n".join(p for p in parts if p)

def _rag_morpheme(word: str) -> str:
    parts = [
        _rag_local(word, topic="морфемный"),
        _scrape_morpheme(word),
    ]
    return "\n".join(p for p in parts if p)

def _rag_exam(query: str) -> str:
    q = urllib.parse.quote(query)
    parts = [
        _rag_local(query, limit=4),
        _scrape(f"https://gramota.ru/spravka/rules/?query={q}", "gramota.ru", max_p=4, max_chars=600),
        _scrape_sdamgia(query),
        _smart_search(f"русский язык ОГЭ ЕГЭ {query} разбор правило школьник", max_sites=2),
    ]
    return "\n\n".join(p for p in parts if p)

def _rag_internet(query: str) -> str:
    parts = [_rag_local(query, limit=3)]
    parts.append(_smart_search(query, max_sites=3))
    if any(w in query.lower() for w in ["слово", "правил", "орфо", "граммат", "русск"]):
        q = urllib.parse.quote(query)
        parts.append(_scrape(f"https://gramota.ru/spravka/rules/?query={q}", "gramota.ru"))
    return "\n\n".join(p for p in parts if p)

def _duckduckgo_links(query: str, max_results: int = 4) -> list:
    try:
        url = f"https://html.duckduckgo.com/html/?q={urllib.parse.quote(query)}"
        html = _fetch(url)
        raw_links = re.findall(r'href="//duckduckgo\.com/l/\?uddg=([^"&]+)', html)
        links = []
        for raw in raw_links:
            try:
                decoded = urllib.parse.unquote(raw)
                if decoded.startswith("http") and not any(skip in decoded for skip in [
                    "duckduckgo.com", "google.com", "youtube.com",
                    "facebook.com", "twitter.com", "instagram.com"
                ]):
                    links.append(decoded)
            except Exception:
                continue
        return links[:max_results]
    except Exception:
        return []

def _fetch_page_text(url: str, max_chars: int = 1500) -> str:
    try:
        html = _fetch(url, timeout=7)
        if not html:
            return ""
        html = re.sub(r'<script[^>]*>.*?</script>', '', html, flags=re.DOTALL)
        html = re.sub(r'<style[^>]*>.*?</style>', '', html, flags=re.DOTALL)
        for tag in ['article', 'main', 'div[^>]*content', 'div[^>]*text', 'div[^>]*body']:
            match = re.search(f'<{tag}[^>]*>(.*?)</{tag.split("[")[0]}>', html, re.DOTALL)
            if match:
                text = _clean_html(match.group(1), max_chars)
                if len(text) > 200:
                    return text
        paras = re.findall(r'<p[^>]*>(.*?)</p>', html, re.DOTALL)
        result = []
        total = 0
        for p in paras:
            clean = _clean_html(p, 300)
            if len(clean) > 40:
                result.append(clean)
                total += len(clean)
                if total >= max_chars:
                    break
        return " ".join(result)[:max_chars] if result else ""
    except Exception:
        return ""

def _smart_search(query: str, max_sites: int = 3) -> str:
    links = _duckduckgo_links(query, max_results=max_sites + 2)
    if not links:
        return ""

    collected = []
    fetched = 0
    for url in links:
        if fetched >= max_sites:
            break
        text = _fetch_page_text(url)
        if text and len(text) > 100:
            domain = re.search(r'https?://([^/]+)', url)
            source = domain.group(1) if domain else url
            collected.append(f"[{source}]:\n{text}")
            fetched += 1

    return "\n\n---\n\n".join(collected) if collected else ""

def _scrape_sdamgia(query: str) -> str:
    try:
        url = f"https://rus-oge.sdamgia.ru/search?search={urllib.parse.quote(query)}"
        html = _fetch(url)
        tasks = re.findall(r'<div[^>]*class="[^"]*task[^"]*"[^>]*>(.*?)</div>', html, re.DOTALL)
        texts = [_clean_html(t, 300) for t in tasks[:3] if len(_clean_html(t)) > 30]
        if texts:
            return "[sdamgia.ru]: " + " | ".join(texts[:2])
        paras = re.findall(r'<p[^>]*>(.*?)</p>', html, re.DOTALL)
        chunks = [_clean_html(p, 200) for p in paras[:6] if len(_clean_html(p)) > 40]
        return "[sdamgia.ru]: " + " ".join(chunks[:3]) if chunks else ""
    except Exception:
        return ""

MAIN_KEYBOARD = InlineKeyboardMarkup([
    [InlineKeyboardButton("✏️ Орфография",        callback_data="menu_spell"),
     InlineKeyboardButton("📖 Значение слова",    callback_data="menu_word")],
    [InlineKeyboardButton("🔍 Части речи",        callback_data="menu_pos"),
     InlineKeyboardButton("✍️ Сочинение",         callback_data="menu_essay")],
    [InlineKeyboardButton("📊 Склонение",         callback_data="menu_cases"),
     InlineKeyboardButton("🧩 Морфемный разбор",  callback_data="menu_morpheme")],
    [InlineKeyboardButton("🤔 Объяснить правило", callback_data="menu_rule")],
    [InlineKeyboardButton("─ ─ ─ ─ ─ ─ ─ ─ ─ ─", callback_data="noop")],
    [InlineKeyboardButton("📝 Разбор задания ОГЭ", callback_data="menu_oge"),
     InlineKeyboardButton("🏆 Разбор задания ЕГЭ", callback_data="menu_ege")],
    [InlineKeyboardButton("📊 Статистика", callback_data="menu_stats")],
])

def back_btn(callback: str, label: str = "🔄 Ещё раз") -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([[
        InlineKeyboardButton("🏠 Меню",  callback_data="menu_main"),
        InlineKeyboardButton(label, callback_data=callback),
    ]])

def _load_rules():
    path = _os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "rules.json")
    try:
        with open(path, encoding="utf-8") as f:
            data = _json.load(f)
        return data.get("rules", [])
    except Exception:
        return []

_RULES = _load_rules()

def _get_rule_hint(query: str) -> str:
    query_lower = query.lower()
    matched = []
    for rule in _RULES:
        keywords = rule.get("keywords", [])
        for kw in keywords:
            kw_l = kw.lower()
            if kw_l == query_lower or (len(kw_l) >= 4 and kw_l in query_lower):
                matched.append((len(kw_l), rule))
                break
    if not matched:
        return ""
    matched.sort(key=lambda x: -x[0])
    r = matched[0][1]
    hint = f"\n\n📌 Найдено правило в базе — ОБЯЗАТЕЛЬНО используй его полностью:\n"
    hint += f"Тема: {r['title']}\n"
    hint += f"Правило: {r['rule']}\n"
    if r.get("exceptions"):
        hint += f"Исключения (перечисли ВСЕ): {', '.join(r['exceptions'])}\n"
    if r.get("examples"):
        hint += f"Примеры: {'; '.join(r['examples'][:4])}\n"
    if r.get("memory_tip"):
        hint += f"Подсказка для запоминания: {r['memory_tip']}"
    return hint

def _get_rules_for_topic(topic_query: str) -> str:
    topic_lower = topic_query.lower()
    matched = []
    for rule in _RULES:
        keywords = rule.get("keywords", [])
        title_lower = rule.get("title", "").lower()
        topic_field = rule.get("topic", "").lower()
        if (any(kw.lower() in topic_lower for kw in keywords) or
            any(word in title_lower for word in topic_lower.split()) or
            topic_field in topic_lower):
            matched.append(rule)
    if not matched:
        return ""
    parts = []
    for r in matched[:3]:
        part = f"📚 {r['title']}:\n{r['rule']}"
        if r.get("exceptions"):
            part += f"\nИсключения: {', '.join(r['exceptions'])}"
        if r.get("memory_tip"):
            part += f"\nКак запомнить: {r['memory_tip']}"
        parts.append(part)
    return "\n\n".join(parts)

SYSTEM = """Ты — точный помощник по русскому языку для школьника 5–9 класса.

ОБЯЗАТЕЛЬНЫЕ правила:
- Отвечай ТОЧНО по теме, без воды и лирики
- Структура и пункты с новой строки — всегда
- НЕ повторяй вопрос. НЕ пиши "Конечно!", "Отлично!", "Безусловно"
- Если в запросе есть данные из справочников — используй их ДОСЛОВНО
- Исключения из правил — перечислять ПОЛНОСТЬЮ. Неполный список = ошибка
- Примеры ОБЯЗАТЕЛЬНЫ в каждом ответе про правила
- Если не знаешь точно — пиши "Уточни запрос", не выдумывай"""

def _build_stats_text(s: dict) -> str:
    total = s.get("total", 0)
    users = len(s.get("users", []))
    hits  = s.get("cache_hits", 0)
    pct   = round(hits / total * 100) if total > 0 else 0
    since = s.get("since", "—")
    today_count = s.get("today", {}).get("count", 0) if s.get("today", {}).get("date") == time.strftime("%Y-%m-%d") else 0

    mode_names = {
        "spell": "✏️ Орфография", "word": "📖 Значение слова",
        "pos":   "🔍 Части речи",  "cases": "📊 Склонение",
        "morpheme": "🧩 Морфемный", "rule": "🤔 Правило",
        "oge":   "📝 ОГЭ",          "ege":  "🏆 ЕГЭ",
        "essay": "✍️ Сочинение",    "search": "🔎 Поиск",
    }
    modes_txt = ""
    for m, cnt in sorted(s.get("modes", {}).items(), key=lambda x: -x[1])[:6]:
        share = int(cnt / max(total, 1) * 10)
        bar = "▰" * max(1, share) + "▱" * (10 - max(1, share))
        modes_txt += f"  {mode_names.get(m, m)}: {cnt}  {bar}\n"

    avg = round(total / max(1, len(set(s.get("users", []))))) if total else 0

    try:
        cs     = _cache_stats()
        c_size = _os.path.getsize(_CACHE_DB) / 1024 if _os.path.exists(_CACHE_DB) else 0
        cache_txt = (
            f"\n💾 *Кэш (SQLite):*\n"
            f"  Записей: *{cs['total']:,}*  |  Попаданий: *{cs['hits']:,}*\n"
            f"  Размер: *{c_size:.0f} КБ*\n"
        )
    except Exception:
        cache_txt = ""

    return (
        f"📊 *Статистика РусЯзык*\n"
        f"━━━━━━━━━━━━━━━━━\n"
        f"📅 Работает с: {since}\n"
        f"👥 Пользователей: *{users}*\n"
        f"📨 Всего запросов: *{total}*\n"
        f"📆 Сегодня: *{today_count}*\n"
        f"⚡ Из кэша: *{hits}* ({pct}%)\n"
        f"📈 Среднее на юзера: *{avg}*\n"
        f"{cache_txt}"
        f"\n🏆 *Топ функций:*\n{modes_txt}"
    )

async def cmd_help(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "🇷🇺 *РусЯзык — справка*\n"
        "━━━━━━━━━━━━━━━━━━━━━\n\n"
        "📌 *Команды:*\n"
        "/start — главное меню\n"
        "/help  — эта справка\n"
        "/stats — статистика бота\n"
        "/db    — статистика базы знаний\n\n"
        "📌 *Как пользоваться:*\n"
        "1️⃣ Выбери раздел в меню\n"
        "2️⃣ Напиши слово, предложение или вопрос\n"
        "3️⃣ Получи ответ с объяснением и правилом\n\n"
        "📌 *Что умею:*\n"
        "✏️ Проверяю орфографию и указываю правило ошибки\n"
        "📖 Объясняю значение и происхождение слов\n"
        "🔍 Разбираю предложение по частям речи\n"
        "📊 Склоняю слова по всем 6 падежам\n"
        "🧩 Делаю морфемный разбор (корень/суффикс/...)\n"
        "🤔 Объясняю любое правило с примерами и исключениями\n"
        "📝 Разбираю задания ОГЭ и ЕГЭ пошагово\n"
        "✍️ Помогаю с сочинением (план + аргументы)\n\n"
        "💡 *Совет:* чем точнее вопрос — тем точнее ответ!",
        reply_markup=MAIN_KEYBOARD,
        parse_mode="Markdown"
    )

async def cmd_stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    s = _load_stats()
    await update.message.reply_text(_build_stats_text(s), parse_mode="Markdown")

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data.clear()
    name = update.effective_user.first_name or "друг"
    await update.message.reply_text(
        f"🇷🇺 *РусЯзык* — умный помощник по русскому\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"👋 Привет, *{name}*!\n\n"
        f"Я помогу тебе с:\n"
        f"✏️ Орфографией и пунктуацией\n"
        f"📖 Значением и происхождением слов\n"
        f"🔍 Разбором частей речи\n"
        f"📊 Склонением по падежам\n"
        f"🧩 Морфемным разбором слова\n"
        f"🤔 Объяснением любого правила\n"
        f"📝 Подготовкой к ОГЭ и ЕГЭ\n\n"
        f"━━━━━━━━━━━━━━━━━━━━━\n"
        f"Выбери раздел 👇",
        reply_markup=MAIN_KEYBOARD,
        parse_mode="Markdown"
    )

async def button_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    data = query.data

    prompts = {
        "menu_spell":    ("✏️ *Проверка орфографии*\n\n"
                          "Напиши слово или предложение — найду каждую ошибку и объясню правило:", "spell"),
        "menu_word":     ("📖 *Значение слова*\n\n"
                          "Напиши слово — расскажу значение, происхождение и синонимы:", "word"),
        "menu_pos":      ("🔍 *Разбор по частям речи*\n\n"
                          "Напиши предложение — разберу каждое слово:", "pos"),
        "menu_essay":    ("✍️ *Помощь с сочинением*\n\n"
                          "Напиши тему — помогу с планом, аргументами и выводом:", "essay"),
        "menu_cases":    ("📊 *Склонение по падежам*\n\n"
                          "Напиши слово — просклоняю по всем 6 падежам:", "cases"),
        "menu_morpheme": ("🧩 *Морфемный разбор*\n\n"
                          "Напиши слово — разберу на приставку, корень, суффикс, окончание:", "morpheme"),
        "menu_rule":     ("🤔 *Объяснить правило*\n\n"
                          "Напиши тему — например: «-тся и -ться», «зар/зор», «н и нн»:", "rule"),
        "menu_oge":      ("📝 *Разбор задания ОГЭ*\n\n"
                          "Вставь задание или напиши номер — например: «задание 5» или текст задания:", "oge"),
        "menu_ege":      ("🏆 *Разбор задания ЕГЭ*\n\n"
                          "Вставь задание или напиши номер — например: «задание 9» или текст задания:", "ege"),
        "menu_search":   ("🔎 *Поиск по русскому языку*\n\n"
                          "Напиши любой вопрос — найду ответ в интернете:", "search"),
    }

    if data == "noop":
        return

    if data == "menu_stats":
        try:
            await query.edit_message_text(
                _build_stats_text(_load_stats()),
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("🏠 Меню", callback_data="menu_main")
                ]]),
                parse_mode="Markdown"
            )
        except Exception as e:
            logging.warning(f"Не удалось отправить меню: {e}")
        return

    if data in prompts:
        text, mode = prompts[data]
        old_mode = context.user_data.get("mode")
        if old_mode != mode:
            context.user_data["history"] = []
        context.user_data["mode"] = mode
        try:
            await query.edit_message_text(text, parse_mode="Markdown")
        except Exception as e:
            logging.debug(f"edit_message_text failed: {e}")

    elif data == "menu_main":
        context.user_data.clear()
        try:
            await query.edit_message_text(
                "Выбери что хочешь сделать:",
                reply_markup=MAIN_KEYBOARD
            )
        except Exception as e:
            logging.warning(f"Не удалось вернуть главное меню: {e}")

def _get_history(context) -> list:
    return context.user_data.get("history", [])[-6:]

def _save_history(context, user_text: str, bot_reply: str):
    history = context.user_data.get("history", [])
    history.append({"role": "user",      "content": user_text[:200]})
    history.append({"role": "assistant", "content": bot_reply[:400]})
    context.user_data["history"] = history[-12:]

def _save_result(context, user_id: int, mode: str, text: str, reply: str):
    if reply and not reply.startswith("⚠️"):
        _cache_set(mode, text, reply)
        _track(user_id, mode, text)
    _save_history(context, text, reply)

MODES: dict = {
    "spell": {
        "label":    "✏️ Проверяю орфографию",
        "callback": "menu_spell",
        "temperature": 0.1,
        "max_tokens": 900,
        "rag_fn":   lambda t: _rag_spell(t.split()[0] if t else t),
        "rag_pfx":  "Данные из справочников",
        "prompt":   (
            "Ты строгий корректор. Проверь орфографию текста: «{text}»{rag}\n\n"
            "ВАЖНО: найди и укажи КАЖДУЮ ошибку. Не пропускай ни одной.\n"
            "Проверяй каждое слово по буквам.\n\n"
            "Ответ строго по схеме:\n"
            "✅ Правильно: [исправленный вариант текста целиком]\n"
            "❌ Ошибки: [каждое неправильное слово → правильный вариант, по одному на строку]\n"
            "   Если ошибок нет — напиши «Ошибок не найдено ✓»\n"
            "📚 Правило: [для каждой ошибки — одно предложение объяснения]\n\n"
            "Лови: лишние/пропущенные буквы, неверные гласные в корне, "
            "слитное/раздельное написание, мягкий знак."
        ),
    },
    "word": {
        "label":    "📖 Ищу в словарях",
        "callback": "menu_word",
        "temperature": 0.2,
        "max_tokens": 700,
        "rag_fn":   _rag_word,
        "rag_pfx":  "Из словарей",
        "prompt":   (
            "Объясни слово «{text}» для школьника.{rag}\n\n"
            "Схема:\n"
            "📖 Значение: [1–2 предложения]\n"
            "🌍 Происхождение: [1 предложение]\n"
            "💬 Пример: [одно предложение]\n"
            "🔁 Синонимы: [2–3 слова]"
        ),
    },
    "pos": {
        "label":    "🔍 Разбираю части речи",
        "callback": "menu_pos",
        "temperature": 0.1,
        "max_tokens": 700,
        "prompt":   (
            "Разбери предложение по частям речи: «{text}»\n\n"
            "Для каждого слова: слово — часть речи — роль в предложении.\n"
            "Максимум 8 строк. Только суть, без лишних слов."
        ),
    },
    "essay": {
        "label":    "✍️ Помогаю с сочинением",
        "callback": "menu_essay",
        "temperature": 0.5,
        "max_tokens": 1000,
        "prompt":   (
            "Помоги написать сочинение на тему: «{text}»\n\n"
            "Дай:\n"
            "📋 План: вступление / главная часть / заключение (по 1 фразе)\n"
            "💡 2 аргумента с примерами\n"
            "✍️ Первое предложение вступления (готовый текст)\n"
            "Кратко! Максимум 15 строк."
        ),
    },
    "cases": {
        "label":    "📊 Склоняю слово",
        "callback": "menu_cases",
        "temperature": 0.1,
        "max_tokens": 600,
        "prompt":   (
            "Просклоняй слово «{text}» по падежам.\n\n"
            "Формат (строго):\n"
            "И. (кто? что?) — ...\n"
            "Р. (кого? чего?) — ...\n"
            "Д. (кому? чему?) — ...\n"
            "В. (кого? что?) — ...\n"
            "Т. (кем? чем?) — ...\n"
            "П. (о ком? о чём?) — ...\n"
            "Склонение: [1/2/3 или разносклоняемое]"
        ),
    },
    "morpheme": {
        "label":    "🧩 Делаю морфемный разбор",
        "callback": "menu_morpheme",
        "temperature": 0.1,
        "max_tokens": 600,
        "rag_fn":   _rag_morpheme,
        "rag_pfx":  "Данные",
        "prompt":   (
            "Морфемный разбор слова «{text}».{rag}\n\n"
            "Схема:\n"
            "Приставка: [или «нет»]\n"
            "Корень: [...]\n"
            "Суффикс: [или «нет»]\n"
            "Окончание: [...]\n"
            "Основа: [...]\n"
            "Однокоренные слова: [3 примера]\n"
            "Только факты, без лишнего."
        ),
    },
    "rule": {
        "label":    "🤔 Ищу правило",
        "callback": "menu_rule",
        "temperature": 0.15,
        "max_tokens": 1400,
        "rag_fn":   _rag_rule,
        "rag_pfx":  "Из справочников",
        "prompt":   (
            "Объясни правило: «{text}»{rag}{local}\n\n"
            "Схема — отвечай СТРОГО по этим пунктам:\n"
            "📚 Правило: [чётко, 1–3 предложения]\n"
            "✅ Примеры: [минимум 4 примера с пояснением]\n"
            "⚠️ Исключения: [ОБЯЗАТЕЛЬНО перечисли ВСЕ исключения]\n"
            "🧠 Как запомнить: [конкретная подсказка или мнемоника]"
        ),
    },
    "oge": {
        "label":    "📝 Разбираю задание ОГЭ",
        "callback": "menu_oge",
        "temperature": 0.15,
        "max_tokens": 1500,
        "rag_fn":   _rag_exam,
        "rag_pfx":  "Найдено в базах заданий",
        "system":   " Ты эксперт по ОГЭ по русскому языку.",
        "prompt":   (
            "Разбери задание ОГЭ по русскому языку: «{text}»{rag}\n\n"
            "Схема — отвечай СТРОГО:\n"
            "✅ Ответ: [буква или слово — чётко]\n"
            "📚 Почему правильный ответ верный: [с правилом]\n"
            "❌ Почему остальные варианты неверны: [разбери КАЖДЫЙ]\n"
            "⚠️ Исключения и ловушки: [что важно помнить]\n"
            "🧠 Правило одной фразой: [для запоминания]"
        ),
    },
    "ege": {
        "label":    "🏆 Разбираю задание ЕГЭ",
        "callback": "menu_ege",
        "temperature": 0.15,
        "max_tokens": 1800,
        "rag_fn":   _rag_exam,
        "rag_pfx":  "Найдено в базах заданий",
        "system":   " Ты эксперт по ЕГЭ по русскому языку.",
        "prompt":   (
            "Разбери задание ЕГЭ по русскому языку: «{text}»{rag}\n\n"
            "Схема — отвечай СТРОГО:\n"
            "✅ Ответ: [чётко, все правильные варианты]\n"
            "📚 Объяснение: [разбор каждого варианта по шагам]\n"
            "📌 Правило: [полное правило которое проверяет это задание]\n"
            "⚠️ Исключения: [ВСЕ исключения по данной теме]\n"
            "🎯 Ловушки ЕГЭ: [что чаще всего путают]"
        ),
    },
    "search": {
        "label":    "🔎 Ищу в интернете",
        "callback": "menu_search",
        "temperature": 0.3,
        "max_tokens": 1000,
        "rag_fn":   _rag_internet,
        "rag_pfx":  "Результаты поиска",
        "prompt":   (
            "Ответь на вопрос по русскому языку: «{text}»{rag}\n\n"
            "Дай чёткий и понятный ответ для школьника. "
            "Если нашёл конкретную информацию в результатах поиска — используй её."
        ),
    },
}

async def handle_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    mode    = context.user_data.get("mode")
    text    = update.message.text.strip()
    user_id = update.effective_user.id

    allowed, remaining = _check_rate(user_id)
    if not allowed:
        await update.message.reply_text(
            "⏳ *Слишком много запросов!*\n\n"
            "Ты отправил больше 20 сообщений за минуту.\n"
            "Подожди немного и попробуй снова 😊",
            parse_mode="Markdown"
        )
        return
    if remaining <= 3:
        await update.message.reply_text(
            f"⚠️ Осталось {remaining} запросов в этой минуте",
            parse_mode="Markdown"
        )

    if not mode:
        greetings = ["привет", "здравствуй", "добрый", "хай", "hi", "hello", "ку"]
        thanks    = ["спасибо", "благодар", "thanks", "спс", "пасиб"]
        t_lower   = text.lower()
        if any(g in t_lower for g in greetings):
            await update.message.reply_text(
                f"👋 Привет! Выбери раздел — помогу с русским языком 👇",
                reply_markup=MAIN_KEYBOARD
            )
        elif any(t in t_lower for t in thanks):
            await update.message.reply_text(
                "😊 Пожалуйста! Если ещё нужна помощь — выбери раздел 👇",
                reply_markup=MAIN_KEYBOARD
            )
        else:
            await update.message.reply_text(
                "👆 Сначала выбери раздел из меню, потом напиши свой вопрос.",
                reply_markup=MAIN_KEYBOARD
            )
        return

    cfg = MODES.get(mode)
    if not cfg:
        await update.message.reply_text("Неизвестный режим. Выбери из меню 👇", reply_markup=MAIN_KEYBOARD)
        return

    label    = cfg["label"]
    callback = cfg.get("callback", "menu_main")

    cached = _cache_get(mode, text)
    if cached:
        _track(user_id, mode, text, from_cache=True)
        mode_name = label.split(" ", 1)[1] if " " in label else label
        header = f"⚡ *{mode_name}*\n━━━━━━━━━━━━━━━\n\n"
        await update.message.reply_text(header + cached, reply_markup=back_btn(callback), parse_mode="Markdown")
        return

    thinking = await update.message.reply_text(f"{label}...\n▱▱▱▱▱▱▱▱▱▱ 0%")

    async def animate_thinking():
        for pct, bar in [("10%", "▰▱▱▱▱▱▱▱▱▱"), ("30%", "▰▰▰▱▱▱▱▱▱▱"),
                         ("50%", "▰▰▰▰▰▱▱▱▱▱"), ("70%", "▰▰▰▰▰▰▰▱▱▱"),
                         ("90%", "▰▰▰▰▰▰▰▰▰▱")]:
            await asyncio.sleep(0.8)
            try:
                await thinking.edit_text(f"{label}...\n{bar} {pct}")
            except Exception:
                break

    anim_task = asyncio.create_task(animate_thinking())
    history   = _get_history(context)
    reply     = ""

    try:
        rag_raw = ""
        if "rag_fn" in cfg:
            try:
                rag_raw = await asyncio.to_thread(cfg["rag_fn"], text)
            except Exception:
                rag_raw = ""
        rag = f"\n\n{cfg['rag_pfx']}:\n{rag_raw}" if rag_raw and "rag_pfx" in cfg else ""

        rules_hint = ""
        if mode == "rule":
            local_db = _get_rules_for_topic(text) or _get_rule_hint(text)
            rules_hint = f"\n\n📌 Правила из базы (используй ТОЧНО):\n{local_db}" if local_db else ""
        elif mode in ("spell", "oge", "ege", "pos", "morpheme", "word", "cases"):
            local_hint = _get_rule_hint(text)
            rules_hint = local_hint

        inline_rules = rules_hint if mode != "spell" else ""
        try:
            prompt = cfg["prompt"].format(text=text, rag=rag, local=inline_rules)
        except KeyError:
            prompt = cfg["prompt"]
            prompt = prompt.replace("{text}", text)
            prompt = prompt.replace("{rag}", rag)
            prompt = prompt.replace("{local}", inline_rules)
        system = SYSTEM + cfg.get("system", "")

        reply = await ask_ai(
            system, prompt, history=history,
            temperature=cfg.get("temperature", 0.2),
            max_tokens=cfg.get("max_tokens", 1024),
        )

        if mode == "spell" and rules_hint and "Ошибок не найдено" not in reply:
            reply += f"\n{rules_hint.replace('📌 ОБЯЗАТЕЛЬНО включи в ответ это правило:', '📌 Правило:')}"

        _save_result(context, user_id, mode, text, reply)

    except Exception as e:
        reply = f"⚠️ Внутренняя ошибка: {type(e).__name__}. Попробуй ещё раз."

    finally:
        anim_task.cancel()
        try:
            await thinking.edit_text(f"{label}...\n▰▰▰▰▰▰▰▰▰▰ ✅ Готово!")
            await asyncio.sleep(0.3)
            await thinking.delete()
        except Exception:
            pass  

    mode_name = label.split(" ", 1)[1] if " " in label else label
    header    = f"*{mode_name}*\n━━━━━━━━━━━━━━━\n\n"
    full      = header + reply
    MAX_LEN   = 3800

    async def send_safe(text: str, reply_markup=None):
        try:
            await update.message.reply_text(text, reply_markup=reply_markup,
                                            parse_mode="Markdown")
        except Exception:
            plain = text.replace("*", "").replace("_", "").replace("`", "")
            try:
                await update.message.reply_text(plain, reply_markup=reply_markup)
            except Exception as e:
                logging.error(f"Не удалось отправить ответ пользователю: {e}")

    if len(full) > MAX_LEN:
        parts = [full[i:i+MAX_LEN] for i in range(0, len(full), MAX_LEN)]
        for i, part in enumerate(parts):
            kb = back_btn(callback) if i == len(parts) - 1 else None
            await send_safe(part, kb)
    else:
        await send_safe(full, back_btn(callback))

async def error_handler(update, context):
    logging.error(f"Ошибка: {context.error}", exc_info=context.error)
    try:
        if update and update.effective_message:
            await update.effective_message.reply_text(
                "😔 *Что-то пошло не так*\n\n"
                "Попробуй ещё раз или нажми /start",
                reply_markup=MAIN_KEYBOARD,
                parse_mode="Markdown"
            )
    except Exception as e:
        logging.warning(f"error_handler не смог отправить сообщение об ошибке: {e}")

async def cmd_db(update: Update, context: ContextTypes.DEFAULT_TYPE):
    status = "🟢 Подключена" if _DB_AVAILABLE else "🔴 Не найдена (запусти crawler.py)"
    text = db_stats() + f"\n\nСтатус: {status}"
    await update.message.reply_text(text, parse_mode="Markdown")

def main():
    logging.basicConfig(
        format="%(asctime)s %(levelname)s %(message)s",
        level=logging.INFO
    )
    app = (
        Application.builder()
        .token(TELEGRAM_TOKEN)
        .connect_timeout(30.0)
        .read_timeout(30.0)
        .write_timeout(30.0)
        .pool_timeout(30.0)
        .build()
    )
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("menu",  start))
    app.add_handler(CommandHandler("help",  cmd_help))
    app.add_handler(CommandHandler("stats", cmd_stats))
    app.add_handler(CommandHandler("db",    cmd_db))
    app.add_handler(CallbackQueryHandler(button_handler))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_message))
    app.add_error_handler(error_handler)
    print("🤖 Бот запущен! Ctrl+C для остановки.")
    app.run_polling()

if __name__ == "__main__":
    if "СЮДА_ВСТАВЬ" in TELEGRAM_TOKEN or "вставь_сюда" in GROQ_API_KEY:
        print("❌ ОШИБКА: Замени токены в bot.py!")
        print("   TELEGRAM_TOKEN = 'токен от @BotFather'")
        print("   GROQ_API_KEY   = 'ключ с console.groq.com'")
        exit(1)
    main()
