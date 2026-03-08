"""
╔══════════════════════════════════════════════════════════════╗
║   КРАУЛЕР v3 — Selenium + Requests                           ║
║   Selenium  — для сайтов на JavaScript (gramota, therules…)  ║
║   Requests  — для обычного HTML (быстро)                     ║
║                                                              ║
║   Установка:                                                 ║
║     pip install selenium webdriver-manager requests urllib3  ║
║                                                              ║
║   Запуск:   python crawler.py                                ║
║   Статы:    python crawler.py --stats                        ║
║   Поиск:    python crawler.py --search нн суффикс            ║
╚══════════════════════════════════════════════════════════════╝
"""

import sqlite3, requests, re, time, urllib.parse
import hashlib, os, sys, threading, urllib3
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from queue import Queue, Empty

urllib3.disable_warnings()

# ══════════════════════════════════════════════════════
#  НАСТРОЙКИ
# ══════════════════════════════════════════════════════
DB_PATH      = os.path.join(os.path.dirname(os.path.abspath(__file__)), "rusdb.db")
MAX_WORKERS  = 24       # потоков requests (лёгкие)
SELENIUM_W   = 4        # потоков Selenium (тяжёлые, но читают JS)
DELAY        = 0.3      # пауза между запросами к одному домену
TIMEOUT_REQ  = 10       # requests таймаут
TIMEOUT_SEL  = 15       # Selenium таймаут
MAX_PAGES    = 500_000  # цель (меняй на сколько хочешь)
LINKS_PER_PAGE = 80     # ссылок собираем с каждой страницы

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                  "AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/121.0.0.0 Safari/537.36",
    "Accept-Language": "ru-RU,ru;q=0.9,en;q=0.8",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Encoding": "gzip, deflate, br",
    "Connection": "keep-alive",
}

# ── Сайты которые рендерят JavaScript → нужен Selenium ────────
JS_SITES = {
    "gramota.ru",
    "therules.ru",
    "gramma.ru",
    "russkiyyazyk.ru",
    "repetitor.ru",
    "4ege.ru",
    "reshuege.ru",
    "reshuoge.ru",
    "rus-oge.sdamgia.ru",
    "oge.sdamgia.ru",
    "sdamgia.ru",
    "ege100ballov.ru",
    "kartaslov.ru",
    "gufo.me",
    "lexicography.online",
    "rustutors.ru",
    "rosuchebnik.ru",
}

# ══════════════════════════════════════════════════════
#  СТАРТОВЫЕ САЙТЫ — глубина 99 = копать до дна
# ══════════════════════════════════════════════════════
SEEDS = [
    # ─── ПРАВИЛА ──────────────────────────────────────
    ("https://gramota.ru/spravka/rules/",         "gramota.ru",        "правила",     99),
    ("https://gramota.ru/spravka/buro/",          "gramota.ru",        "вопросы",     99),
    ("https://gramota.ru/slovari/",               "gramota.ru",        "словарь",     99),
    ("https://therules.ru/",                      "therules.ru",       "правила",     99),
    ("https://gramma.ru/RUS/",                    "gramma.ru",         "правила",     99),
    ("https://gramma.ru/STL/",                    "gramma.ru",         "стилистика",  99),
    ("https://gramma.ru/EXM/",                    "gramma.ru",         "сочинение",   99),
    ("https://rus-orfografia.ru/",                "rus-orfografia.ru", "орфография",  99),
    ("https://russkiyyazyk.ru/",                  "russkiyyazyk.ru",   "правила",     99),
    ("https://repetitor.ru/",                     "repetitor.ru",      "правила",     99),
    ("https://licey.net/russian/",                "licey.net",         "правила",     99),
    ("https://licey.net/",                        "licey.net",         "учебник",     99),
    ("https://orthographia.ru/",                  "orthographia.ru",   "орфография",  99),
    ("https://russkij-yazyk.ru/",                 "russkij-yazyk.ru",  "правила",     99),
    ("https://poznaemrussian.ru/",                "poznaemrussian.ru", "правила",     99),
    ("https://ruspravopis.ru/",                   "ruspravopis.ru",    "орфография",  99),
    ("https://www.hi-edu.ru/e-books/xbook107/",   "hi-edu.ru",         "учебник",     99),

    # ─── СЛОВАРИ ──────────────────────────────────────
    ("https://ushakovdictionary.ru/",             "Ушаков",            "словарь",     99),
    ("https://slovarozhegova.ru/",                "Ожегов",            "словарь",     99),
    ("https://kartaslov.ru/",                     "kartaslov.ru",      "словарь",     99),
    ("https://slovorod.ru/",                      "slovorod.ru",       "этимология",  99),
    ("https://lexicography.online/",              "lexicography",      "словарь",     99),
    ("https://gufo.me/",                          "gufo.me",           "словарь",     99),
    ("https://frazeologiya.ru/",                  "frazeologiya.ru",   "фразеологизмы",99),
    ("https://slovar.cc/",                        "slovar.cc",         "словарь",     99),
    ("https://dic.academic.ru/",                  "academic.ru",       "словарь",     99),

    # ─── МОРФЕМНЫЙ РАЗБОР ─────────────────────────────
    ("https://morphemeonline.ru/",                "morphemeonline",    "морфемный",   99),
    ("https://morphem.ru/",                       "morphem.ru",        "морфемный",   99),

    # ─── ОГЭ / ЕГЭ ────────────────────────────────────
    ("https://rus-oge.sdamgia.ru/",               "sdamgia.ru",        "ОГЭ",         99),
    ("https://reshuoge.ru/",                      "reshuoge.ru",       "ОГЭ",         99),
    ("https://4ege.ru/",                          "4ege.ru",           "ЕГЭ",         99),
    ("https://4ege.ru/russkiy/",                  "4ege.ru",           "ЕГЭ",         99),
    ("https://4ege.ru/oge-russkiy/",              "4ege.ru",           "ОГЭ",         99),
    ("https://4ege.ru/sochinenie/",               "4ege.ru",           "сочинение",   99),
    ("https://rus.reshuege.ru/",                  "reshuege.ru",       "ЕГЭ",         99),
    ("https://ege100ballov.ru/",                  "ege100ballov.ru",   "ЕГЭ",         99),
    ("https://rustutors.ru/",                     "rustutors.ru",      "сочинение",   99),
    ("https://rosuchebnik.ru/material/",          "rosuchebnik.ru",    "уроки",       99),
]

# ══════════════════════════════════════════════════════
#  БАЗА ДАННЫХ
# ══════════════════════════════════════════════════════
def init_db(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(path, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA cache_size=-256000")   # 256MB cache — используем RAM
    conn.execute("PRAGMA temp_store=MEMORY")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS pages (
            id         INTEGER PRIMARY KEY AUTOINCREMENT,
            url        TEXT UNIQUE NOT NULL,
            url_hash   TEXT UNIQUE NOT NULL,
            source     TEXT,
            title      TEXT,
            content    TEXT,
            topic      TEXT,
            word_count INTEGER DEFAULT 0,
            crawled_at TEXT
        )
    """)
    conn.execute("""
        CREATE VIRTUAL TABLE IF NOT EXISTS pages_fts USING fts5(
            title, content,
            source UNINDEXED, topic UNINDEXED, url UNINDEXED,
            content='pages', content_rowid='id',
            tokenize='unicode61 remove_diacritics 2'
        )
    """)
    conn.execute("""
        CREATE TRIGGER IF NOT EXISTS pages_ai AFTER INSERT ON pages BEGIN
            INSERT INTO pages_fts(rowid,title,content,source,topic,url)
            VALUES (new.id,new.title,new.content,new.source,new.topic,new.url);
        END
    """)
    conn.execute("""
        CREATE TRIGGER IF NOT EXISTS pages_ad AFTER DELETE ON pages BEGIN
            INSERT INTO pages_fts(pages_fts,rowid,title,content,source,topic,url)
            VALUES ('delete',old.id,old.title,old.content,old.source,old.topic,old.url);
        END
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_topic ON pages(topic)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_hash  ON pages(url_hash)")
    conn.commit()
    return conn

def url_hash(url: str) -> str:
    return hashlib.md5(url.encode()).hexdigest()

def save_page(conn, url, source, title, content, topic) -> bool:
    try:
        conn.execute(
            "INSERT OR IGNORE INTO pages(url,url_hash,source,title,content,topic,word_count,crawled_at) "
            "VALUES(?,?,?,?,?,?,?,?)",
            (url, url_hash(url), source, title, content, topic,
             len(content.split()), datetime.now().isoformat())
        )
        conn.commit()
        return conn.execute("SELECT changes()").fetchone()[0] > 0
    except Exception:
        return False

def count_pages(conn) -> int:
    return conn.execute("SELECT COUNT(*) FROM pages").fetchone()[0]

# ══════════════════════════════════════════════════════
#  ПАРСИНГ HTML
# ══════════════════════════════════════════════════════
def clean(html: str) -> str:
    html = re.sub(r'<(script|style|noscript|nav|header|footer|aside|form)[^>]*>.*?</\1>',
                  ' ', html, flags=re.DOTALL | re.IGNORECASE)
    html = re.sub(r'<[^>]+>', ' ', html)
    html = html.replace('&nbsp;', ' ').replace('&amp;', '&')
    html = html.replace('&lt;', '<').replace('&gt;', '>').replace('&quot;', '"')
    html = re.sub(r'&#\d+;', ' ', html)
    html = re.sub(r'\s{2,}', '\n', html)
    return html.strip()

def get_title(html: str) -> str:
    for pat in [r'<title[^>]*>(.*?)</title>', r'<h1[^>]*>(.*?)</h1>']:
        m = re.search(pat, html, re.DOTALL | re.IGNORECASE)
        if m:
            return clean(m.group(1))[:200]
    return ""

def get_content(html: str) -> str:
    for tag in ['script','style','noscript','nav','header','footer','aside','form']:
        html = re.sub(f'<{tag}[^>]*>.*?</{tag}>', ' ', html,
                      flags=re.DOTALL | re.IGNORECASE)
    for pat in [
        r'<article[^>]*>(.*?)</article>',
        r'<main[^>]*>(.*?)</main>',
        r'<div[^>]*class="[^"]*(?:content|article|text|body|main|entry|post|pravilo|rule|spravka)[^"]*"[^>]*>(.*?)</div>',
        r'<div[^>]*id="[^"]*(?:content|article|text|main)[^"]*"[^>]*>(.*?)</div>',
    ]:
        for m in re.finditer(pat, html, re.DOTALL | re.IGNORECASE):
            t = clean(m.group(1))
            if len(t) > 200:
                return t[:12000]
    paras = re.findall(r'<p[^>]*>(.*?)</p>', html, re.DOTALL | re.IGNORECASE)
    texts = [clean(p) for p in paras if len(clean(p)) > 40]
    return "\n".join(texts)[:12000]

def get_links(html: str, base: str, domain: str) -> list:
    links = []
    skip = {'javascript:','mailto:','tel:','#','.pdf','.jpg','.jpeg','.png',
            '.gif','.css','.js','.xml','.zip','.doc','.xls','.mp3','.mp4',
            '.avi','.exe','.dmg','.apk','.svg','.ico','.woff','.ttf'}
    for m in re.finditer(r'href=["\']([^"\']{4,})["\']', html, re.IGNORECASE):
        h = m.group(1).strip()
        if any(h.lower().endswith(s) or s in h.lower() for s in skip):
            continue
        if h.startswith('http'):
            full = h
        elif h.startswith('//'):
            full = 'https:' + h
        elif h.startswith('/'):
            p = urllib.parse.urlparse(base)
            full = f"{p.scheme}://{p.netloc}{h}"
        else:
            full = urllib.parse.urljoin(base, h)
        full = full.split('#')[0].rstrip('/')
        if domain in full and len(full) > 10:
            links.append(full)
    return list(dict.fromkeys(links))

def is_russian(text: str) -> bool:
    if len(text) < 100:
        return False
    ru = sum(1 for c in text[:500] if '\u0400' <= c <= '\u04FF')
    return ru >= 15

# ══════════════════════════════════════════════════════
#  SELENIUM — для JS сайтов
# ══════════════════════════════════════════════════════
def make_driver():
    """Создаёт headless Chrome драйвер"""
    from selenium import webdriver
    from selenium.webdriver.chrome.options import Options
    from selenium.webdriver.chrome.service import Service
    from webdriver_manager.chrome import ChromeDriverManager

    opts = Options()
    opts.add_argument("--headless=new")           # невидимый режим
    opts.add_argument("--no-sandbox")
    opts.add_argument("--disable-dev-shm-usage")
    opts.add_argument("--disable-gpu")
    opts.add_argument("--disable-images")         # не грузить картинки
    opts.add_argument("--disable-javascript-harmony-shipping")
    opts.add_argument("--blink-settings=imagesEnabled=false")
    opts.add_argument("--window-size=1920,1080")
    opts.add_argument(f"--user-agent={HEADERS['User-Agent']}")
    opts.add_argument("--lang=ru-RU")
    # Блокируем ненужные ресурсы
    opts.add_experimental_option("prefs", {
        "profile.managed_default_content_settings.images": 2,
        "profile.managed_default_content_settings.stylesheets": 2,
        "profile.managed_default_content_settings.fonts": 2,
    })
    opts.add_argument("--log-level=3")
    opts.add_experimental_option("excludeSwitches", ["enable-logging"])

    service = Service(ChromeDriverManager().install())
    driver = webdriver.Chrome(service=service, options=opts)
    driver.set_page_load_timeout(TIMEOUT_SEL)
    return driver

def fetch_selenium(driver, url: str) -> str | None:
    """Загружает страницу через Selenium, ждёт JS"""
    from selenium.webdriver.support.ui import WebDriverWait
    from selenium.webdriver.support import expected_conditions as EC
    from selenium.webdriver.common.by import By
    try:
        driver.get(url)
        # Ждём пока появится хоть какой-то текст
        WebDriverWait(driver, 10).until(
            lambda d: len(d.find_element(By.TAG_NAME, "body").text) > 50
        )
        return driver.page_source
    except Exception:
        try:
            return driver.page_source
        except Exception:
            return None

# ══════════════════════════════════════════════════════
#  КРАУЛЕР
# ══════════════════════════════════════════════════════
class Crawler:
    def __init__(self):
        self.conn      = init_db(DB_PATH)
        self.lock      = threading.Lock()
        self.queue_req : Queue = Queue()  # обычные сайты
        self.queue_sel : Queue = Queue()  # JS сайты
        self.domain_ts : dict  = {}
        self.d_lock    = threading.Lock()
        self.saved_set : set   = set()
        self.errors    = 0
        self.no_text   = 0
        self.stop      = threading.Event()

        print("  ⏳ Загружаю список уже скачанных страниц...")
        rows = self.conn.execute("SELECT url_hash FROM pages").fetchall()
        self.saved_set = {r[0] for r in rows}
        print(f"  ✅ В базе: {len(self.saved_set):,} страниц")

    def _known(self, url: str) -> bool:
        return url_hash(url) in self.saved_set

    def _mark(self, url: str):
        self.saved_set.add(url_hash(url))

    def _rate(self, domain: str):
        with self.d_lock:
            wait = DELAY - (time.time() - self.domain_ts.get(domain, 0))
            if wait > 0:
                time.sleep(wait)
            self.domain_ts[domain] = time.time()

    def _is_js_site(self, url: str) -> bool:
        domain = urllib.parse.urlparse(url).netloc
        return any(js in domain for js in JS_SITES)

    def add_url(self, url: str, source: str, topic: str, depth: int):
        """Добавляет URL в нужную очередь"""
        if self._known(url):
            return
        self._mark(url)
        if self._is_js_site(url):
            self.queue_sel.put((url, source, topic, depth))
        else:
            self.queue_req.put((url, source, topic, depth))

    def fetch_requests(self, url: str) -> str | None:
        domain = urllib.parse.urlparse(url).netloc
        self._rate(domain)
        # Пробуем https, потом http
        for try_url in [url, url.replace("https://", "http://", 1) if url.startswith("https://") else None]:
            if not try_url:
                continue
            try:
                r = requests.get(try_url, headers=HEADERS, timeout=TIMEOUT_REQ,
                                 allow_redirects=True, verify=False)
                if r.status_code == 200:
                    enc = r.apparent_encoding or r.encoding or 'utf-8'
                    try:
                        return r.content.decode(enc, errors='replace')
                    except Exception:
                        return r.text
                elif r.status_code == 429:
                    time.sleep(5)
            except requests.exceptions.Timeout:
                time.sleep(1)
            except Exception:
                pass
        with self.lock:
            self.errors += 1
        return None

    def process(self, url: str, source: str, topic: str, depth: int,
                html: str | None = None):
        """Обрабатывает страницу: сохраняет + добавляет ссылки"""
        if html is None:
            html = self.fetch_requests(url)
        if not html:
            return

        title   = get_title(html)
        content = get_content(html)

        if not is_russian(content):
            with self.lock:
                self.no_text += 1
            return

        with self.lock:
            save_page(self.conn, url, source, title, content, topic)

        # Добавляем дочерние ссылки
        if depth > 0 and not self.stop.is_set():
            domain = urllib.parse.urlparse(url).netloc
            links  = get_links(html, url, domain)
            for link in links[:LINKS_PER_PAGE]:
                self.add_url(link, source, topic, depth - 1)

    # ── Воркер requests ───────────────────────────────────────
    def worker_requests(self):
        empty = 0
        while not self.stop.is_set():
            try:
                url, source, topic, depth = self.queue_req.get(timeout=8)
                empty = 0
            except Empty:
                empty += 1
                if empty >= 4:
                    n = self._fill_from_db()
                    if n == 0:
                        break
                    empty = 0
                continue
            self.process(url, source, topic, depth)
            if count_pages(self.conn) >= MAX_PAGES:
                self.stop.set()

    # ── Воркер Selenium ───────────────────────────────────────
    def worker_selenium(self):
        driver = None
        try:
            driver = make_driver()
        except Exception as e:
            print(f"  ⚠️ Selenium не запустился: {e}")
            print(f"  ℹ️ JS сайты будут обрабатываться через requests (медленнее)")
            # Fallback: обрабатываем JS очередь через requests
            while not self.stop.is_set():
                try:
                    url, source, topic, depth = self.queue_sel.get(timeout=8)
                except Empty:
                    break
                self.process(url, source, topic, depth)
            return

        empty = 0
        while not self.stop.is_set():
            try:
                url, source, topic, depth = self.queue_sel.get(timeout=10)
                empty = 0
            except Empty:
                empty += 1
                if empty >= 3:
                    break
                continue

            domain = urllib.parse.urlparse(url).netloc
            self._rate(domain)

            html = fetch_selenium(driver, url)
            if html:
                title   = get_title(html)
                content = get_content(html)
                if is_russian(content):
                    with self.lock:
                        save_page(self.conn, url, source, title, content, topic)
                    if depth > 0:
                        links = get_links(html, url, domain)
                        for link in links[:LINKS_PER_PAGE]:
                            self.add_url(link, source, topic, depth - 1)
                else:
                    with self.lock:
                        self.no_text += 1
            else:
                with self.lock:
                    self.errors += 1

            if count_pages(self.conn) >= MAX_PAGES:
                self.stop.set()

        try:
            driver.quit()
        except Exception:
            pass

    # ── Дозагрузка из базы ────────────────────────────────────
    def _fill_from_db(self, batch: int = 500) -> int:
        rows = self.conn.execute(
            "SELECT url, source, topic FROM pages ORDER BY RANDOM() LIMIT ?", (batch,)
        ).fetchall()
        added = 0
        for url, source, topic in rows:
            if self.stop.is_set():
                break
            html = self.fetch_requests(url)
            if not html:
                continue
            domain = urllib.parse.urlparse(url).netloc
            for link in get_links(html, url, domain)[:LINKS_PER_PAGE]:
                if not self._known(link):
                    self._mark(link)
                    if self._is_js_site(link):
                        self.queue_sel.put((link, source, topic, 5))
                    else:
                        self.queue_req.put((link, source, topic, 5))
                    added += 1
            if added >= 2000:
                break
        return added

    # ── Главный запуск ────────────────────────────────────────
    def run(self):
        total_start = count_pages(self.conn)
        req_q = 0
        sel_q = 0

        print(f"\n🚀 КРАУЛЕР v3 (Selenium + Requests)")
        print(f"📦 Страниц в базе: {total_start:,}")
        print(f"⚙️  Потоков requests: {MAX_WORKERS}  |  Потоков Selenium: {SELENIUM_W}")
        print(f"🎯 Цель: {MAX_PAGES:,} страниц")
        print("─" * 55)

        # Заполняем очередь
        for url, source, topic, depth in SEEDS:
            if not self._known(url):
                self._mark(url)
                if self._is_js_site(url):
                    self.queue_sel.put((url, source, topic, depth))
                    sel_q += 1
                else:
                    self.queue_req.put((url, source, topic, depth))
                    req_q += 1
            else:
                # Переобход для поиска новых ссылок
                if self._is_js_site(url):
                    self.queue_sel.put((url, source, topic, 5))
                else:
                    self.queue_req.put((url, source, topic, 5))

        print(f"  📋 Requests очередь: {self.queue_req.qsize():,}")
        print(f"  🌐 Selenium очередь: {self.queue_sel.qsize():,}")
        print(f"  🔄 Дозагрузка ссылок из базы...")
        added = self._fill_from_db()
        print(f"  ✅ Найдено новых ссылок: {added:,}")
        print("─" * 55)

        # Фоновая дозагрузка каждые 60 сек
        def bg_refill():
            batch_n = 0
            while not self.stop.is_set():
                time.sleep(60)
                total_q = self.queue_req.qsize() + self.queue_sel.qsize()
                if total_q < 300 and not self.stop.is_set():
                    n = self._fill_from_db()
                    if n > 0:
                        batch_n += 1
                        print(f"\n  🔄 Авто-дозагрузка #{batch_n}: +{n:,} новых URL")

        threading.Thread(target=bg_refill, daemon=True).start()

        start = time.time()

        # Запускаем все воркеры
        with ThreadPoolExecutor(max_workers=MAX_WORKERS + SELENIUM_W) as ex:
            # requests воркеры
            req_futures = [ex.submit(self.worker_requests) for _ in range(MAX_WORKERS)]
            # selenium воркеры
            sel_futures = [ex.submit(self.worker_selenium) for _ in range(SELENIUM_W)]
            all_futures = req_futures + sel_futures

            while any(not f.done() for f in all_futures):
                time.sleep(5)
                n       = count_pages(self.conn)
                elapsed = time.time() - start
                speed   = (n - total_start) / max(elapsed, 1) * 60
                rq      = self.queue_req.qsize()
                sq      = self.queue_sel.qsize()
                print(f"  📄 {n:,}  ⚡ {speed:.0f}/мин"
                      f"  📥 Req: {rq:,}  🌐 Sel: {sq:,}"
                      f"  ❌ {self.errors}  ⏱ {elapsed/60:.1f}мин")

        final   = count_pages(self.conn)
        elapsed = time.time() - start
        size_mb = os.path.getsize(DB_PATH) / 1024 / 1024
        print(f"\n✅ ГОТОВО!")
        print(f"📦 Добавлено: {final - total_start:,}  |  Всего: {final:,}")
        print(f"⏱  {elapsed/60:.0f} мин  |  💾 {size_mb:.0f} МБ")
        self.conn.close()

# ══════════════════════════════════════════════════════
#  API ДЛЯ БОТА (search_db, format_search_results, db_stats)
# ══════════════════════════════════════════════════════
def search_db(query: str, db_path: str = DB_PATH,
              limit: int = 5, topic: str = None) -> list:
    if not os.path.exists(db_path):
        return []
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        safe = re.sub(r'[^\w\s]', ' ', query, flags=re.UNICODE).strip()
        fts_q = " OR ".join(safe.split()) if safe else query
        if topic:
            rows = conn.execute("""
                SELECT p.source,p.title,p.content,p.topic,p.url
                FROM pages_fts f JOIN pages p ON p.id=f.rowid
                WHERE pages_fts MATCH ? AND p.topic LIKE ?
                ORDER BY rank LIMIT ?
            """, (fts_q, f"%{topic}%", limit)).fetchall()
        else:
            rows = conn.execute("""
                SELECT p.source,p.title,p.content,p.topic,p.url
                FROM pages_fts f JOIN pages p ON p.id=f.rowid
                WHERE pages_fts MATCH ?
                ORDER BY rank LIMIT ?
            """, (fts_q, limit)).fetchall()
        return [dict(r) for r in rows]
    except Exception:
        try:
            rows = conn.execute("""
                SELECT source,title,content,topic,url FROM pages
                WHERE content LIKE ? OR title LIKE ? LIMIT ?
            """, (f"%{query}%", f"%{query}%", limit)).fetchall()
            return [dict(zip(["source","title","content","topic","url"], r)) for r in rows]
        except Exception:
            return []
    finally:
        conn.close()

def format_search_results(results: list, max_chars: int = 600) -> str:
    if not results:
        return ""
    parts = []
    for r in results:
        text = (r.get("content") or "")[:max_chars]
        src  = r.get("source", "?")
        ttl  = r.get("title", "")
        parts.append(f"[{src}]{' ' + ttl if ttl else ''}:\n{text}")
    return "\n\n---\n\n".join(parts)

def db_stats(db_path: str = DB_PATH) -> str:
    if not os.path.exists(db_path):
        return "База ещё не создана. Запусти: python crawler.py"
    conn = sqlite3.connect(db_path)
    total  = conn.execute("SELECT COUNT(*) FROM pages").fetchone()[0]
    topics = conn.execute(
        "SELECT topic, COUNT(*) c FROM pages GROUP BY topic ORDER BY c DESC LIMIT 8"
    ).fetchall()
    srcs   = conn.execute(
        "SELECT source, COUNT(*) c FROM pages GROUP BY source ORDER BY c DESC LIMIT 6"
    ).fetchall()
    size_mb = os.path.getsize(db_path) / 1024 / 1024
    conn.close()
    lines = ["📚 *База знаний РусЯзык*", "━━━━━━━━━━━━━━━",
             f"📄 Страниц: *{total:,}*", f"💾 Размер: *{size_mb:.0f} МБ*", "",
             "📌 *По темам:*"]
    for t, c in topics:
        lines.append(f"  {t}: {c:,}")
    lines += ["", "🌐 *Топ источников:*"]
    for s, c in srcs:
        lines.append(f"  {s}: {c:,}")
    return "\n".join(lines)

# ══════════════════════════════════════════════════════
#  ТОЧКА ВХОДА
# ══════════════════════════════════════════════════════
if __name__ == "__main__":
    if "--stats" in sys.argv:
        print(db_stats())
    elif "--search" in sys.argv:
        q = " ".join(sys.argv[sys.argv.index("--search") + 1:])
        print(format_search_results(search_db(q, limit=3)))
    else:
        c = Crawler()
        try:
            c.run()
        except KeyboardInterrupt:
            print(f"\n⏹  Остановлено. В базе: {count_pages(c.conn):,} страниц")
            c.conn.close()
