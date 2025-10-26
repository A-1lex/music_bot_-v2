import asyncio
import logging
import os
import re
import shutil
import subprocess
import sqlite3
import sys
import csv
import tempfile
from datetime import datetime, timedelta
from logging.handlers import RotatingFileHandler
from pathlib import Path
from queue import PriorityQueue
from typing import Dict, List, Optional, TypedDict
import psutil
import yt_dlp
from aiogram import Bot, Dispatcher, types
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode, ContentType
from aiogram.exceptions import TelegramAPIError, TelegramBadRequest
from aiogram.filters import Command, BaseFilter
from aiogram.filters.callback_data import CallbackData
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import FSInputFile, Message, CallbackQuery, KeyboardButton
from aiogram.utils.keyboard import InlineKeyboardBuilder, ReplyKeyboardBuilder
from aiogram.exceptions import TelegramNetworkError
from dotenv import load_dotenv
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

# Конфігурація
class Config:
    MAX_SEGMENT_SIZE: int = 50 * 1024 * 1024  # 50 МБ
    MAX_QUERY_LENGTH: int = 200
    MAX_QUEUE_SIZE: int = 50
    MIN_DISK_SPACE_MB: int = 100
    LOG_FILE: str = "logs/bot.log"
    LOG_MAX_BYTES: int = 10 * 1024**2
    LOG_BACKUP_COUNT: int = 10
    AUDIO_BITRATE: str = "192k"
    MAX_CONCURRENT_DOWNLOADS: int = 3
    USERS_DB: str = "users.db"
    SONGS_DB: str = "songs.db"
    SEARCH_RESULTS_DB: str = "search_results.db"
    MAX_SEARCH_RESULTS: int = 100
    MAX_PLAYLIST_RD_ENTRIES: int = 50  # Ліміт для RD плейлистів
    YOUTUBE_URL_PATTERN: str = r"^(https?://)?(www\.)?(youtube\.com|youtu\.be)/.+$"
    SEARCH_QUERY_PATTERN: str = r"^[\w\s\-\+\&\!\'\(\)\[\]\{\}\.\,]*$"
    TABLE_PAGE_SIZE: int = 10
    FILE_CLEANUP_INTERVAL: int = 60

os.makedirs(os.path.dirname(Config.LOG_FILE) or ".", exist_ok=True)

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
file_handler = RotatingFileHandler(Config.LOG_FILE, maxBytes=Config.LOG_MAX_BYTES, backupCount=Config.LOG_BACKUP_COUNT, encoding="utf-8")
file_handler.setFormatter(logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s"))
logger.addHandler(file_handler)
console_handler = logging.StreamHandler()
console_handler.setFormatter(logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s"))
logger.addHandler(console_handler)

load_dotenv()
API_TOKEN: Optional[str] = os.getenv("API_TOKEN")
MUSIC_DIR: str = os.getenv("MUSIC_DIR", "music")
BOT_USERNAME: str = os.getenv("BOT_USERNAME", "@AudioDownloaderBot")
ADMIN_ID: int = int(os.getenv("ADMIN_ID", "0"))

if not API_TOKEN:
    raise ValueError("Відсутній API_TOKEN у змінних середовища")
if not ADMIN_ID:
    logger.warning("ADMIN_ID не вказано, адміністративні команди недоступні")

os.makedirs(MUSIC_DIR, exist_ok=True)

bot = Bot(token=API_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
storage = MemoryStorage()
dp = Dispatcher(bot=bot, storage=storage)

# Налаштування баз даних
def init_databases():
    with sqlite3.connect(Config.USERS_DB) as conn:
        conn.execute('''
            CREATE TABLE IF NOT EXISTS users (
                id INTEGER PRIMARY KEY,
                username TEXT,
                phone TEXT,
                location TEXT
            )
        ''')

    with sqlite3.connect(Config.SONGS_DB) as conn:
        conn.execute('''
            CREATE TABLE IF NOT EXISTS downloads (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                video_id TEXT,
                title TEXT,
                file_path TEXT,
                file_id TEXT,
                sent_date TEXT
            )
        ''')
        try:
            conn.execute("ALTER TABLE downloads ADD COLUMN file_id TEXT")
            logger.info("Додано стовпець file_id до таблиці downloads")
        except sqlite3.OperationalError:
            logger.info("Стовпець file_id уже існує в таблиці downloads")

    with sqlite3.connect(Config.SEARCH_RESULTS_DB) as conn:
        conn.execute('''
            CREATE TABLE IF NOT EXISTS search_results (
                user_id INTEGER,
                query TEXT,
                results TEXT,
                page INTEGER,
                message_id INTEGER,
                timestamp DATETIME,
                PRIMARY KEY (user_id, query)
            )
        ''')
        conn.execute('''
            CREATE TABLE IF NOT EXISTS table_pagination (
                user_id INTEGER,
                table_name TEXT,
                page INTEGER,
                message_id INTEGER,
                timestamp DATETIME,
                PRIMARY KEY (user_id, table_name)
            )
        ''')

init_databases()

# Очищення локальних файлів
async def cleanup_local_files():
    while True:
        try:
            with sqlite3.connect(Config.SONGS_DB) as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT file_path, sent_date FROM downloads WHERE file_path IS NOT NULL")
                rows = cursor.fetchall()
                current_time = datetime.now()
                for file_path, sent_date in rows:
                    sent_datetime = datetime.fromisoformat(sent_date)
                    if (current_time - sent_datetime).total_seconds() > Config.FILE_CLEANUP_INTERVAL:
                        if os.path.exists(file_path):
                            os.remove(file_path)
                            logger.info(f"Видалено локальний файл {file_path} після {Config.FILE_CLEANUP_INTERVAL} секунд")
                        conn.execute("UPDATE downloads SET file_path = NULL WHERE file_path = ?", (file_path,))
                conn.commit()
        except Exception as e:
            logger.error(f"Помилка очищення локальних файлів: {str(e)}")
        await asyncio.sleep(Config.FILE_CLEANUP_INTERVAL)

# Збереження/завантаження результатів пошуку
def save_search_results(user_id: int, query: str, results: List[Dict], page: int, message_id: Optional[int]) -> None:
    try:
        with sqlite3.connect(Config.SEARCH_RESULTS_DB) as conn:
            conn.execute(
                "INSERT OR REPLACE INTO search_results (user_id, query, results, page, message_id, timestamp) VALUES (?, ?, ?, ?, ?, ?)",
                (user_id, query, str(results), page, message_id, datetime.now())
            )
        logger.info(f"Збережено результати пошуку для user_id={user_id}, query={query}")
    except Exception as e:
        logger.error(f"Помилка збереження результатів пошуку для user_id={user_id}: {str(e)}")

def load_search_results(user_id: int, query: str) -> Optional[Dict]:
    try:
        with sqlite3.connect(Config.SEARCH_RESULTS_DB) as conn:
            cursor = conn.cursor()
            cursor.execute(
                "SELECT results, page, message_id FROM search_results WHERE user_id = ? AND query = ?",
                (user_id, query)
            )
            result = cursor.fetchone()
            if result:
                logger.info(f"Завантажено результати пошуку для user_id={user_id}, query={query}")
                return {
                    "results": eval(result[0]),
                    "page": result[1],
                    "message_id": result[2]
                }
        logger.warning(f"Результати пошуку для user_id={user_id}, query={query} не знайдено")
        return None
    except Exception as e:
        logger.error(f"Помилка завантаження результатів пошуку для user_id={user_id}: {str(e)}")
        return None

# Збереження/завантаження пагінації таблиць
def save_table_pagination(user_id: int, table_name: str, page: int, message_id: Optional[int]) -> None:
    try:
        with sqlite3.connect(Config.SEARCH_RESULTS_DB) as conn:
            conn.execute(
                "INSERT OR REPLACE INTO table_pagination (user_id, table_name, page, message_id, timestamp) VALUES (?, ?, ?, ?, ?)",
                (user_id, table_name, page, message_id, datetime.now())
            )
        logger.info(f"Збережено пагінацію таблиці {table_name} для user_id={user_id}, page={page}")
    except Exception as e:
        logger.error(f"Помилка збереження пагінації таблиці {table_name} для user_id={user_id}: {str(e)}")

def load_table_pagination(user_id: int, table_name: str) -> Optional[Dict]:
    try:
        with sqlite3.connect(Config.SEARCH_RESULTS_DB) as conn:
            cursor = conn.cursor()
            cursor.execute(
                "SELECT page, message_id FROM table_pagination WHERE user_id = ? AND table_name = ?",
                (user_id, table_name)
            )
            result = cursor.fetchone()
            if result:
                logger.info(f"Завантажено пагінацію таблиці {table_name} для user_id={user_id}")
                return {"page": result[0], "message_id": result[1]}
        logger.warning(f"Пагінація таблиці {table_name} для user_id={user_id} не знайдена")
        return None
    except Exception as e:
        logger.error(f"Помилка завантаження пагінації таблиці {table_name} для user_id={user_id}: {str(e)}")
        return None

# Колбеки
class AudioCallbackData(CallbackData, prefix="aud"):
    video_id: str

class PaginationCallbackData(CallbackData, prefix="page"):
    action: str
    user_id: int
    query: str

class DownloadAllCallbackData(CallbackData, prefix="download_all"):
    user_id: int
    query: str

class TablePaginationCallbackData(CallbackData, prefix="table_page"):
    action: str
    user_id: int
    table_name: str

class DeleteFileCallbackData(CallbackData, prefix="delete_file"):
    index: str

class TableSelectCallbackData(CallbackData, prefix="table_select"):
    table_name: str

# Типи
class DownloadTask(TypedDict):
    video_id: str
    chat_id: int
    priority: int
    user_id: int

download_queues: Dict[int, PriorityQueue] = {}
download_queues_lock = asyncio.Lock()
active_downloads: Dict[int, int] = {}
active_downloads_lock = asyncio.Lock()
current_files: Dict[int, List[str]] = {}

def sanitize_filename(name: str) -> str:
    invalid_chars = r'[<>:"/\\|?*\x00-\x1F]'
    clean_name = re.sub(invalid_chars, "_", name).strip().rstrip(".")
    return clean_name[:100]

def escape_html(text: str) -> str:
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")

@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    retry=retry_if_exception_type((TelegramAPIError, FileNotFoundError))
)
async def re_convert_file(file_path: str) -> str:
    new_file_path = f"{file_path}_converted.mp3"
    ffmpeg_cmd = ["ffmpeg", "-y", "-i", file_path, "-b:a", "32k", "-ac", "1", new_file_path]
    try:
        subprocess.run(ffmpeg_cmd, check=True, capture_output=True, text=True)
        logger.info(f"Успішно перетворено файл {new_file_path}, розмір: {os.path.getsize(new_file_path)} байт")
        return new_file_path
    except (subprocess.CalledProcessError, FileNotFoundError) as e:
        logger.error(f"Помилка перетворення файлу {file_path}: {str(e)}")
        return file_path

@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    retry=retry_if_exception_type(TelegramAPIError)
)
async def process_media_segment(bot: Bot, chat_id: int, file_path: str, caption: Optional[str], user_id: int, video_id: str, title: str) -> Message:
    if not os.path.exists(file_path):
        base, _ = os.path.splitext(file_path)
        alt_path = f"{base}.mp3"
        if os.path.exists(alt_path):
            file_path = alt_path
        else:
            logger.error(f"Файл {file_path} не знайдено")
            raise FileNotFoundError(f"Файл {file_path} не знайдено")

    current_size = os.path.getsize(file_path)
    new_file_path = file_path
    converted = False
    while current_size > Config.MAX_SEGMENT_SIZE:
        logger.warning(f"Файл {new_file_path} ({current_size} байт) перевищує {Config.MAX_SEGMENT_SIZE} байт")
        new_file_path = await re_convert_file(new_file_path)
        current_size = os.path.getsize(new_file_path)
        converted = True

    msg = await bot.send_audio(chat_id, FSInputFile(new_file_path), caption=caption)
    
    try:
        with sqlite3.connect(Config.SONGS_DB) as conn:
            conn.execute(
                "INSERT INTO downloads (user_id, video_id, title, file_path, file_id, sent_date) VALUES (?, ?, ?, ?, ?, ?)",
                (user_id, video_id, title, new_file_path, msg.audio.file_id, datetime.now().isoformat())
            )
        logger.info(f"Збережено запис про завантаження для user_id={user_id}, video_id={video_id}, file_id={msg.audio.file_id}")
    except Exception as e:
        logger.error(f"Помилка збереження запису про завантаження для user_id={user_id}: {str(e)}")
    
    if converted and new_file_path != file_path:
        try:
            os.remove(file_path)
            os.rename(new_file_path, file_path)
            logger.info(f"Замінено оригінальний файл {file_path} на перетворений")
        except OSError as e:
            logger.error(f"Помилка заміни файлу {file_path}: {str(e)}")
    
    return msg

def check_ffmpeg() -> bool:
    try:
        subprocess.run(["ffmpeg", "-version"], capture_output=True, check=True)
        logger.info("FFmpeg успішно перевірено")
        return True
    except (subprocess.CalledProcessError, FileNotFoundError) as e:
        logger.error(f"Помилка перевірки FFmpeg: {str(e)}")
        return False

def check_disk_space(path: str) -> bool:
    try:
        _, _, free = shutil.disk_usage(path)
        free_mb = free / (1024**2)
        if free_mb < Config.MIN_DISK_SPACE_MB:
            logger.error(f"Недостатньо місця на диску: {free_mb:.2f} МБ")
            return False
        logger.info(f"Перевірено місце на диску: {free_mb:.2f} МБ доступно")
        return True
    except Exception as e:
        logger.error(f"Помилка перевірки місця на диску {path}: {str(e)}")
        return False

@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    retry=retry_if_exception_type(yt_dlp.DownloadError)
)
async def search_youtube(query: str) -> List[Dict[str, str]]:
    ydl_opts = {
        "quiet": True,
        "extract_flat": True,
        "force_generic_extractor": True,
        "http_headers": {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36"
        },
    }
    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            search_results = ydl.extract_info(f"ytsearch{Config.MAX_SEARCH_RESULTS}:{query}", download=False)
            if not search_results or "entries" not in search_results:
                logger.warning(f"Не знайдено результатів пошуку для запиту: {query}")
                return []
            results = [
                {"id": entry["id"], "title": entry.get("title", "Невідомо"), "duration": entry.get("duration")}
                for entry in search_results["entries"] if entry.get("id")
            ]
            logger.info(f"Знайдено {len(results)} результатів для запиту: {query}")
            return results
    except yt_dlp.DownloadError as e:
        logger.error(f"Помилка пошуку через yt-dlp для запиту {query}: {str(e)}")
        raise
    except Exception as e:
        logger.error(f"Помилка пошуку для запиту {query}: {str(e)}")
        return []

@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    retry=retry_if_exception_type(yt_dlp.DownloadError)
)
async def get_rd_playlist(video_id: str, max_entries: int = 50) -> List[Dict[str, str]]:
    """Спеціальний метод для RD плейлистів"""
    ydl_opts = {
        "quiet": True,
        "extract_flat": False,
        "playlistend": max_entries,
        "noplaylist": False,
        "http_headers": {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        },
    }
    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            url = f"https://www.youtube.com/watch?v={video_id}&list=RD{video_id}"
            playlist_info = ydl.extract_info(url, download=False)
            
            if not playlist_info or "entries" not in playlist_info:
                # FALLBACK: Беремо тільки перше відео
                single_info = ydl.extract_info(f"https://www.youtube.com/watch?v={video_id}", download=False)
                return [{"id": video_id, "title": single_info.get("title", "Невідомо"), "duration": single_info.get("duration")}]
            
            results = [
                {"id": entry["id"], "title": entry.get("title", "Невідомо"), "duration": entry.get("duration")}
                for entry in playlist_info["entries"][:max_entries] if entry.get("id")
            ]
            
            if not results:
                # FALLBACK якщо плейлист порожній
                single_info = ydl.extract_info(f"https://www.youtube.com/watch?v={video_id}", download=False)
                results = [{"id": video_id, "title": single_info.get("title", "Невідомо"), "duration": single_info.get("duration")}]
            
            logger.info(f"✅ Знайдено {len(results)} записів RD плейлиста для video_id={video_id}")
            return results
    except Exception as e:
        logger.warning(f"Fallback для RD: тільки перше відео {video_id}")
        # ULTIMATE FALLBACK
        ydl_opts_single = {"quiet": True}
        with yt_dlp.YoutubeDL(ydl_opts_single) as ydl:
            info = ydl.extract_info(f"https://www.youtube.com/watch?v={video_id}", download=False)
            return [{"id": video_id, "title": info.get("title", "Radio Mix Трек"), "duration": info.get("duration", 180)}]

@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    retry=retry_if_exception_type(yt_dlp.DownloadError)
)
async def get_playlist_metadata(playlist_id: str, max_entries: Optional[int] = None) -> List[Dict[str, str]]:
    # НЕ RD плейлисти
    if not playlist_id.startswith("RD"):
        ydl_opts = {
            "quiet": True,
            "extract_flat": "in_playlist",
            "playlistend": max_entries or Config.MAX_SEARCH_RESULTS,
            "http_headers": {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
            },
        }
        try:
            with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                playlist_info = ydl.extract_info(f"https://www.youtube.com/playlist?list={playlist_id}", download=False)
                if not playlist_info or "entries" not in playlist_info:
                    return []
                results = [
                    {"id": entry["id"], "title": entry.get("title", "Невідомо"), "duration": entry.get("duration")}
                    for entry in playlist_info["entries"] if entry.get("id")
                ]
                logger.info(f"Знайдено {len(results)} записів плейлиста: {playlist_id}")
                return results
        except Exception as e:
            logger.error(f"Помилка плейлиста {playlist_id}: {str(e)}")
            return []
    
    # RD плейлисти - ПОВЕРТАЄМО ПУСТИЙ СПИСОК (обробка в handle_message)
    return []

@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    retry=retry_if_exception_type((yt_dlp.DownloadError, TelegramAPIError))
)
async def download_audio(task: DownloadTask) -> None:
    video_id = task["video_id"]
    chat_id = task["chat_id"]
    user_id = task["user_id"]
    async with active_downloads_lock:
        active_downloads[chat_id] = active_downloads.get(chat_id, 0) + 1
        logger.info(f"Розпочато завантаження відео {video_id} для чату {chat_id}")

    try:
        # Перевірка наявності file_id у базі
        with sqlite3.connect(Config.SONGS_DB) as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT title, file_path, file_id FROM downloads WHERE video_id = ? LIMIT 1", (video_id,))
            row = cursor.fetchone()
            if row and row[2]:  # Якщо є file_id
                title, file_path, file_id = row
                try:
                    logger.info(f"Спроба надіслати файл з file_id={file_id} для video_id={video_id}")
                    await bot.send_audio(chat_id, file_id, caption=f"{escape_html(title)}\n{BOT_USERNAME}")
                    logger.info(f"Файл з video_id={video_id} надіслано за file_id={file_id}")
                    return
                except TelegramAPIError as e:
                    logger.warning(f"file_id={file_id} неактуальний для video_id={video_id}: {str(e)}")
                    conn.execute("DELETE FROM downloads WHERE video_id = ?", (video_id,))
                    conn.commit()
                    logger.info(f"Видалено неактуальний запис для video_id={video_id}")

        # Перевірка наявності локального файлу
        if row and row[1] and os.path.exists(row[1]):
            title, file_path, _ = row
            logger.info(f"Файл {file_path} уже існує локально, відправляємо")
            msg = await process_media_segment(bot, chat_id, file_path, caption=f"{escape_html(title)}\n{BOT_USERNAME}", user_id=user_id, video_id=video_id, title=title)
            return

        # Завантаження файлу
        if not check_disk_space(MUSIC_DIR):
            logger.error(f"Недостатньо місця на диску для завантаження відео {video_id}")
            await bot.send_message(chat_id, "❌ Недостатньо місця на диску")
            return

        ydl_opts = {
            "quiet": False,
            "format": "bestaudio/best",
            "outtmpl": f"{MUSIC_DIR}/%(title)s.%(ext)s",
            "postprocessors": [{"key": "FFmpegExtractAudio", "preferredcodec": "mp3", "preferredquality": Config.AUDIO_BITRATE}],
            "noplaylist": True,
            "http_headers": {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36"
            },
            "ignoreerrors": False,
            "format_sort": ["ext:mp3", "res:audio", "+size"],
            "verbose": True,
        }
        try:
            with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                info = ydl.extract_info(f"https://www.youtube.com/watch?v={video_id}", download=True)
                title = sanitize_filename(info.get("title", "Невідомо"))
                file_path = f"{MUSIC_DIR}/{title}.mp3"
                if not os.path.exists(file_path):
                    logger.error(f"Файл {file_path} не створено після завантаження")
                    await bot.send_message(chat_id, "❌ Файл не створено")
                    return
                logger.info(f"Успішно завантажено файл {file_path}")

                # Надсилання файлу та збереження file_id
                msg = await process_media_segment(bot, chat_id, file_path, caption=f"{escape_html(title)}\n{BOT_USERNAME}", user_id=user_id, video_id=video_id, title=title)

        except yt_dlp.DownloadError as e:
            logger.error(f"Помилка завантаження через yt-dlp для video_id={video_id}: {str(e)}")
            await bot.send_message(chat_id, f"❌ Помилка завантаження: {str(e)}")
            return

    except (FileNotFoundError, TelegramAPIError) as e:
        logger.error(f"Помилка обробки відео {video_id} для чату {chat_id}: {str(e)}")
        await bot.send_message(chat_id, f"❌ Помилка: {type(e).__name__}")
    finally:
        async with active_downloads_lock:
            active_downloads[chat_id] = active_downloads.get(chat_id, 0) - 1
            logger.info(f"Завершено завдання завантаження для чату {chat_id}, активних: {active_downloads.get(chat_id, 0)}")

async def process_download_queue(user_id: int, chat_id: int) -> None:
    async with download_queues_lock:
        queue = download_queues.get(user_id, PriorityQueue())
    
    while not queue.empty():
        async with active_downloads_lock:
            if active_downloads.get(chat_id, 0) >= Config.MAX_CONCURRENT_DOWNLOADS:
                logger.info(f"Очікування завершення завантажень для чату {chat_id}")
                await asyncio.sleep(1)
                continue
        priority, task = queue.get()
        await download_audio(task)
        queue.task_done()
        logger.info(f"Завдання з черги для user_id={user_id} виконано")

def extract_video_and_playlist_id(url: str) -> tuple[Optional[str], Optional[str]]:
    try:
        video_pattern = r"(?:v=|youtu\.be/|youtube\.com/shorts/|youtube\.com/watch\?v=)([a-zA-Z0-9_-]{11})"
        playlist_pattern = r"list=([a-zA-Z0-9_-]+)"
        video_match = re.search(video_pattern, url)
        playlist_match = re.search(playlist_pattern, url)
        video_id = video_match.group(1) if video_match else None
        playlist_id = playlist_match.group(1) if playlist_match else None
        logger.info(f"Витягнуто video_id={video_id}, playlist_id={playlist_id} з URL: {url}")
        return video_id, playlist_id
    except Exception as e:
        logger.error(f"Помилка витягнення ID з URL {url}: {str(e)}")
        return None, None

async def watchdog(dp: Dispatcher, bot: Bot, interval: int = 60):
    while True:
        try:
            await bot.get_me()
            logger.debug("Watchdog: Бот активний")
        except TelegramAPIError as e:
            logger.error(f"Watchdog: Бот не відповідає: {str(e)}")
            base_dir = Path(__file__).resolve().parent
            restart_script = base_dir / "restart_bot.py"
            if restart_script.exists():
                logger.info("Запуск скрипта перезапуску бота")
                subprocess.run([sys.executable, str(restart_script)], check=True)
                sys.exit(0)
            else:
                logger.error(f"Скрипт перезапуску {restart_script} не знайдено")
        await asyncio.sleep(interval)

@dp.message(Command("start"))
async def start(message: Message) -> None:
    try:
        user_id = message.from_user.id
        with sqlite3.connect(Config.USERS_DB) as conn:
            conn.execute("INSERT OR IGNORE INTO users (id, username) VALUES (?, ?)", (user_id, message.from_user.username))
        logger.info(f"Користувач {user_id} виконав команду /start")

        builder = ReplyKeyboardBuilder()
        builder.button(text="Поділитися номером телефону", request_contact=True)
        builder.button(text="Поділитися місцем розташування", request_location=True)
        if user_id == ADMIN_ID:
            builder.button(text="Перезапустити бота")
            builder.button(text="Видалити файл")
            builder.button(text="Показати таблиці")
        builder.adjust(1)

        welcome_message = (
            f"👋 Вітаю! Я {BOT_USERNAME} — бот для завантаження аудіо з YouTube.\n\n"
            "📌 <b>Функціонал:</b>\n"
            "• Введіть URL відео, шортсів, <b>плейлистів та Radio Mix</b> YouTube.\n"
            "• Введіть текст для пошуку пісень чи виконавців.\n"
            "• <b>Radio Mix показує список до 50 відео</b>.\n"
            "• <code>/delete</code> — видалити файл (адмін).\n"
            "• <code>/cancel</code> — скасувати всі завантаження.\n"
            "• <code>/restart</code> — перезапустити бота (адмін).\n"
            "• <code>/show_tables</code> — показати вміст таблиць (адмін).\n\n"
            "🔐 Поділіться контактом і локацією для повної функціональності."
        )
        await message.answer(welcome_message, reply_markup=builder.as_markup(resize_keyboard=True, one_time_keyboard=False))
    except TelegramAPIError as e:
        logger.error(f"Помилка виконання команди /start для user_id={message.from_user.id}: {str(e)}")
        await message.answer("❌ Помилка команди /start")

# Команда перезапуску
@dp.message(Command("restart"))
async def restart(message: Message) -> None:
    try:
        user_id = message.from_user.id
        if user_id != ADMIN_ID:
            logger.warning(f"Невдала спроба перезапуску від неадміна {user_id}")
            await message.answer("❌ Доступ заборонено. Тільки адмін може використовувати цю команду.")
            return
        logger.info(f"Отримано команду /restart від адміна {user_id}")
        await message.answer("🔄 Перезапуск бота...")
        await bot.session.close()
        logger.info("Сесію бота закрито, ініціюється перезапуск")
        base_dir = Path(__file__).resolve().parent
        restart_script = base_dir / "restart_bot.py"
        if not restart_script.exists():
            logger.error(f"Скрипт перезапуску {restart_script} не знайдено")
            await message.answer("❌ Помилка: Скрипт перезапуску не знайдено")
            return
        python = sys.executable
        subprocess.Popen([python, str(restart_script)])
        logger.info(f"Запущено скрипт перезапуску {restart_script}")
        sys.exit(0)
    except Exception as e:
        logger.error(f"Помилка перезапуску бота для користувача {message.from_user.id}: {str(e)}")
        await message.answer("❌ Помилка перезапуску")

@dp.message(Command("cancel"))
async def cancel_downloads(message: Message) -> None:
    user_id = message.from_user.id
    async with download_queues_lock:
        if user_id in download_queues:
            queue = download_queues[user_id]
            queue_size = queue.qsize()
            while not queue.empty():
                queue.get()
                queue.task_done()
            del download_queues[user_id]
            logger.info(f"Скасовано {queue_size} завдань для user_id={user_id}")
            await message.answer(f"✅ Скасовано {queue_size} завдань")
        else:
            logger.info(f"Немає активних завантажень для user_id={user_id}")
            await message.answer("ℹ️ Немає активних завантажень")

@dp.message(Command("show_tables"))
async def show_tables(message: Message) -> None:
    if message.from_user.id != ADMIN_ID:
        logger.warning(f"Невдала спроба перегляду таблиць від user_id={message.from_user.id}")
        await message.answer("❌ Доступ заборонено")
        return
    logger.info(f"Адмін {message.from_user.id} запросив перегляд таблиць")
    builder = InlineKeyboardBuilder()
    for table_name in ["users", "downloads", "search_results"]:
        builder.button(
            text=f"Таблиця {table_name}",
            callback_data=TableSelectCallbackData(table_name=table_name).pack()
        )
    builder.adjust(1)
    await message.answer("Оберіть таблицю для перегляду:", reply_markup=builder.as_markup())

@dp.callback_query(TableSelectCallbackData.filter())
async def handle_table_select(callback: CallbackQuery, callback_data: TableSelectCallbackData) -> None:
    if not isinstance(callback.message, Message):
        logger.error("Некоректне повідомлення для вибору таблиці")
        await callback.answer("Некоректне повідомлення")
        return
    if callback.from_user.id != ADMIN_ID:
        logger.warning(f"Невдала спроба вибору таблиці від user_id={callback.from_user.id}")
        await callback.answer("❌ Доступ заборонено")
        return
    table_name = callback_data.table_name
    logger.info(f"Адмін {callback.from_user.id} обрав таблицю {table_name}")
    await show_table_csv(callback.message, callback.from_user.id, table_name)
    await callback.answer()

async def show_table_csv(message: Message, user_id: int, table_name: str) -> None:
    try:
        if table_name == "users":
            with sqlite3.connect(Config.USERS_DB) as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT * FROM users")
                rows = cursor.fetchall()
                headers = ["id", "username", "phone", "location"]
                formatter = lambda row: [str(row[0]), row[1] or "N/A", row[2] or "N/A", row[3] or "N/A"]
        elif table_name == "downloads":
            with sqlite3.connect(Config.SONGS_DB) as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT * FROM downloads")
                rows = cursor.fetchall()
                headers = ["id", "user_id", "video_id", "title", "file_path", "file_id", "sent_date"]
                formatter = lambda row: [str(row[0]), str(row[1]), row[2], row[3], row[4] or "N/A", row[5] or "N/A", row[6]]
        elif table_name == "search_results":
            with sqlite3.connect(Config.SEARCH_RESULTS_DB) as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT user_id, query, page, message_id, timestamp FROM search_results")
                rows = cursor.fetchall()
                headers = ["user_id", "query", "page", "message_id", "timestamp"]
                formatter = lambda row: [str(row[0]), row[1], str(row[2]), str(row[3] or "N/A"), row[4]]
        else:
            logger.error(f"Некоректна таблиця {table_name} для user_id={user_id}")
            await message.answer("❌ Некоректна таблиця")
            return

        with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix=".csv", encoding="utf-8", newline="") as temp_file:
            writer = csv.writer(temp_file)
            writer.writerow(headers)
            for row in rows:
                writer.writerow(formatter(row))
            temp_file_path = temp_file.name

        await message.answer_document(
            FSInputFile(temp_file_path, f"{table_name}.csv"),
            caption=f"Вміст таблиці <b>{table_name}</b>"
        )
        logger.info(f"Надіслано CSV-файл для таблиці {table_name} користувачу {user_id}")
        os.remove(temp_file_path)
    except Exception as e:
        logger.error(f"Помилка створення CSV для таблиці {table_name} для user_id={user_id}: {str(e)}")
        await message.answer(f"❌ Помилка створення файлу для таблиці {table_name}")

@dp.message(Command("delete"))
async def delete_file(message: Message) -> None:
    if message.from_user.id != ADMIN_ID:
        logger.warning(f"Невдала спроба видалення файлу від user_id={message.from_user.id}")
        await message.answer("❌ Доступ заборонено")
        return
    logger.info(f"Адмін {message.from_user.id} запросив список файлів для видалення")
    await show_files_page(message, message.from_user.id, 0)

async def show_files_page(message: Message, user_id: int, page: int) -> None:
    try:
        files = [f for f in os.listdir(MUSIC_DIR) if f.endswith(".mp3")]
        total_pages = (len(files) + Config.TABLE_PAGE_SIZE - 1) // Config.TABLE_PAGE_SIZE
        start = page * Config.TABLE_PAGE_SIZE
        end = min(start + Config.TABLE_PAGE_SIZE, len(files))
        page_files = files[start:end]

        current_files[user_id] = files

        message_text = f"<b>Список файлів для видалення (Сторінка {page + 1}/{total_pages})</b>\n\n"
        if not page_files:
            message_text += "Немає файлів для видалення"

        keyboard = InlineKeyboardBuilder()
        for idx, file_name in enumerate(page_files, start=1):
            global_idx = start + idx - 1
            keyboard.row(
                types.InlineKeyboardButton(
                    text=f"{idx}. {escape_html(file_name)}",
                    callback_data=DeleteFileCallbackData(index=str(global_idx)).pack()
                )
            )

        nav_row = []
        if page > 0:
            nav_row.append(types.InlineKeyboardButton(
                text="⬅️ Попередня",
                callback_data=TablePaginationCallbackData(action="prev", user_id=user_id, table_name="files").pack()
            ))
        if end < len(files):
            nav_row.append(types.InlineKeyboardButton(
                text="➡️ Наступна",
                callback_data=TablePaginationCallbackData(action="next", user_id=user_id, table_name="files").pack()
            ))
        if nav_row:
            keyboard.row(*nav_row)

        pagination_data = load_table_pagination(user_id, "files")
        message_id = pagination_data.get("message_id") if pagination_data else None
        try:
            if message_id:
                await bot.edit_message_text(
                    chat_id=message.chat.id,
                    message_id=message_id,
                    text=message_text,
                    reply_markup=keyboard.as_markup(),
                    parse_mode=ParseMode.HTML
                )
            else:
                msg = await bot.send_message(
                    message.chat.id,
                    message_text,
                    reply_markup=keyboard.as_markup(),
                    parse_mode=ParseMode.HTML
                )
                save_table_pagination(user_id, "files", page, msg.message_id)
        except TelegramBadRequest as e:
            if "message to edit not found" in str(e) or "message can't be edited" in str(e):
                msg = await bot.send_message(
                    message.chat.id,
                    message_text,
                    reply_markup=keyboard.as_markup(),
                    parse_mode=ParseMode.HTML
                )
                save_table_pagination(user_id, "files", page, msg.message_id)
            else:
                logger.error(f"Помилка редагування повідомлення для списку файлів: {str(e)}")
                raise
    except Exception as e:
        logger.error(f"Помилка відображення списку файлів для user_id={user_id}: {str(e)}")
        await message.answer("❌ Помилка відображення списку файлів")

@dp.callback_query(TablePaginationCallbackData.filter())
async def handle_table_pagination(callback: CallbackQuery, callback_data: TablePaginationCallbackData) -> None:
    if not isinstance(callback.message, Message):
        logger.error("Некоректне повідомлення для пагінації")
        await callback.answer("Некоректне повідомлення")
        return

    pagination_data = load_table_pagination(callback_data.user_id, callback_data.table_name)
    if not pagination_data:
        logger.warning(f"Пагінація для таблиці {callback_data.table_name} не знайдена для user_id={callback_data.user_id}")
        await callback.answer("❌ Немає даних для пагінації")
        return

    page = pagination_data["page"]
    if callback_data.table_name == "files":
        files = [f for f in os.listdir(MUSIC_DIR) if f.endswith(".mp3")]
        total_rows = len(files)
    else:
        with sqlite3.connect(
            Config.USERS_DB if callback_data.table_name == "users" else
            Config.SONGS_DB if callback_data.table_name == "downloads" else
            Config.SEARCH_RESULTS_DB
        ) as conn:
            cursor = conn.cursor()
            cursor.execute(f"SELECT COUNT(*) FROM {callback_data.table_name}")
            total_rows = cursor.fetchone()[0]

    if callback_data.action == "prev" and page > 0:
        page -= 1
    elif callback_data.action == "next" and (page + 1) * Config.TABLE_PAGE_SIZE < total_rows:
        page += 1
    else:
        await callback.answer()
        return

    save_table_pagination(callback_data.user_id, callback_data.table_name, page, pagination_data["message_id"])
    if callback_data.table_name == "files":
        await show_files_page(callback.message, callback_data.user_id, page)
    else:
        await show_table_csv(callback.message, callback_data.user_id, callback_data.table_name)
    await callback.answer()
    logger.info(f"Виконано пагінацію для таблиці {callback_data.table_name}, сторінка {page} для user_id={callback_data.user_id}")

@dp.callback_query(DeleteFileCallbackData.filter())
async def handle_delete_file(callback: CallbackQuery, callback_data: DeleteFileCallbackData) -> None:
    if not isinstance(callback.message, Message):
        logger.error("Некоректне повідомлення для видалення файлу")
        await callback.answer("Некоректне повідомлення")
        return
    if callback.from_user.id != ADMIN_ID:
        logger.warning(f"Невдала спроба видалення файлу від user_id={callback.from_user.id}")
        await callback.answer("❌ Доступ заборонено")
        return

    try:
        file_list = current_files.get(callback.from_user.id, [])
        index = int(callback_data.index)
        if 0 <= index < len(file_list):
            file_name = file_list[index]
            file_path = os.path.join(MUSIC_DIR, file_name)
            if os.path.exists(file_path):
                os.remove(file_path)
                with sqlite3.connect(Config.SONGS_DB) as conn:
                    conn.execute("UPDATE downloads SET file_path = NULL WHERE file_path = ?", (file_path,))
                logger.info(f"Файл {file_name} успішно видалено адміном {callback.from_user.id}, оновлено базу")
                await callback.message.answer(f"✅ Файл {escape_html(file_name)} видалено")
                await show_files_page(callback.message, callback.from_user.id, load_table_pagination(callback.from_user.id, "files")["page"])
            else:
                logger.warning(f"Файл {file_name} не знайдено для видалення")
                await callback.message.answer(f"❌ Файл {escape_html(file_name)} не знайдено")
        else:
            logger.warning(f"Невірний індекс для видалення файлу")
            await callback.answer("❌ Невірний вибір файлу")
    except ValueError:
        logger.error("Невірний індекс callback_data")
        await callback.answer("❌ Помилка вибору файлу")
    await callback.answer()

class ContactFilter(BaseFilter):
    async def __call__(self, message: Message) -> bool:
        return message.content_type == ContentType.CONTACT

class LocationFilter(BaseFilter):
    async def __call__(self, message: Message) -> bool:
        return message.content_type == ContentType.LOCATION

class TextFilter(BaseFilter):
    async def __call__(self, message: Message) -> bool:
        return message.content_type == ContentType.TEXT and message.text not in [
            "Поділитися номером телефону", "Поділитися місцем розташування",
            "Перезапустити бота"
        ]

@dp.message(ContactFilter())
async def handle_contact(message: Message) -> None:
    try:
        with sqlite3.connect(Config.USERS_DB) as conn:
            conn.execute("UPDATE users SET phone = ? WHERE id = ?", (message.contact.phone_number, message.from_user.id))
        logger.info(f"Оновлено номер телефону для user_id={message.from_user.id}")
        await message.answer("Дякую за надання номеру телефону.")
    except Exception as e:
        logger.error(f"Помилка обробки контакту для user_id={message.from_user.id}: {str(e)}")
        await message.answer("❌ Помилка обробки контакту")

@dp.message(LocationFilter())
async def handle_location(message: Message) -> None:
    try:
        location_str = f"{message.location.latitude},{message.location.longitude}"
        with sqlite3.connect(Config.USERS_DB) as conn:
            conn.execute("UPDATE users SET location = ? WHERE id = ?", (location_str, message.from_user.id))
        logger.info(f"Оновлено локацію для user_id={message.from_user.id}")
        await message.answer("Дякую за надання місця розташування.")
    except Exception as e:
        logger.error(f"Помилка обробки локації для user_id={message.from_user.id}: {str(e)}")
        await message.answer("❌ Помилка обробки локації")

@dp.message(TextFilter())
async def handle_message(message: Message) -> None:
    user_id = message.from_user.id
    try:
        with sqlite3.connect(Config.USERS_DB) as conn:
            conn.execute("INSERT OR IGNORE INTO users (id, username) VALUES (?, ?)", (user_id, message.from_user.username))
        logger.info(f"Оновлено дані користувача user_id={user_id}")

        query = message.text.strip()
        if query in ["Видалити файл", "Показати таблиці", "Перезапустити бота"] and user_id == ADMIN_ID:
            if query == "Видалити файл":
                await delete_file(message)
            elif query == "Показати таблиці":
                await show_tables(message)
            else:
                await restart(message)
            return

        if len(query) > Config.MAX_QUERY_LENGTH:
            logger.warning(f"Запит занадто довгий від user_id={user_id}: {query}")
            await message.answer("❌ Запит занадто довгий")
            return

        is_url = bool(re.match(Config.YOUTUBE_URL_PATTERN, query))
        if is_url:
            video_id, list_id = extract_video_and_playlist_id(query)
            
            # RD ПЛЕЙЛИСТИ - НОВИЙ МЕТОД
            if list_id and list_id.startswith("RD") and video_id:
                await message.answer("⏳ Обробка Radio Mix...")
                entries = await get_rd_playlist(video_id, max_entries=Config.MAX_PLAYLIST_RD_ENTRIES)
                if entries:
                    playlist_title = f"🎵 Radio Mix ({len(entries)} треків)"
                    save_search_results(user_id, playlist_title, entries, 0, None)
                    await show_results_page(message, user_id, playlist_title)
                    logger.info(f"✅ RD плейлист: {len(entries)} треків для user_id={user_id}")
                else:
                    await message.answer("❌ Не вдалося отримати Radio Mix")
                    
            # ЗВИЧАЙНІ ПЛЕЙЛИСТИ
            elif list_id:
                await message.answer("⏳ Обробка плейлиста...")
                entries = await get_playlist_metadata(list_id)
                if entries:
                    playlist_title = f"📂 Плейлист ({len(entries)} відео)"
                    save_search_results(user_id, playlist_title, entries, 0, None)
                    await show_results_page(message, user_id, playlist_title)
                else:
                    await message.answer("❌ Не вдалося отримати плейлист")
                    
            # ОДИНОЧНЕ ВІДЕО
            elif video_id:
                if await add_to_queue(user_id, video_id, message.chat.id):
                    logger.info(f"Додано відео {video_id} до черги для user_id={user_id}")
                    await message.answer("⏳ Хвилинка")
                else:
                    logger.warning(f"Черга повна для user_id={user_id}")
                    await message.answer("❌ Черга повна")
            else:
                logger.warning(f"Некоректний URL від user_id={user_id}: {query}")
                await message.answer("❌ Некоректний URL")
        else:
            if not re.match(Config.SEARCH_QUERY_PATTERN, query):
                logger.warning(f"Некоректний пошуковий запит від user_id={user_id}: {query}")
                await message.answer("❌ Некоректний пошуковий запит")
                return
            entries = await search_youtube(query)
            if entries:
                save_search_results(user_id, query, entries, 0, None)
                await show_results_page(message, user_id, query)
            else:
                logger.warning(f"Не знайдено результатів для запиту {query} від user_id={user_id}")
                await message.answer("❌ Не вдалося знайти результати")
    except Exception as e:
        logger.error(f"Помилка обробки повідомлення від user_id={user_id}: {str(e)}")
        await message.answer("❌ Помилка обробки запиту")

async def add_to_queue(user_id: int, video_id: str, chat_id: int) -> bool:
    async with download_queues_lock:
        queue = download_queues.setdefault(user_id, PriorityQueue())
        if queue.qsize() >= Config.MAX_QUEUE_SIZE:
            logger.warning(f"Черга завантажень повна для user_id={user_id}")
            return False
        task = DownloadTask(video_id=video_id, chat_id=chat_id, priority=1, user_id=user_id)
        queue.put((1, task))
        asyncio.create_task(process_download_queue(user_id, chat_id))
        logger.info(f"Додано завдання до черги для user_id={user_id}, video_id={video_id}")
    return True

async def show_results_page(message: Message, user_id: int, query: str) -> None:
    data = load_search_results(user_id, query)
    if not data:
        logger.warning(f"Немає даних для відображення результатів пошуку для user_id={user_id}, query={query}")
        await message.answer("❌ Немає даних для відображення")
        return

    page = data["page"]
    results = data.get("results", [])
    total_pages = (len(results) + 9) // 10
    start = page * 10
    end = min(start + 10, len(results))
    entries = results[start:end]

    message_text = f"<b>{escape_html(query)} (Сторінка {page + 1}/{total_pages})</b>\n\n"
    keyboard = InlineKeyboardBuilder()
    for idx, entry in enumerate(entries, start=start + 1):
        title = entry.get("title", "Невідомо")[:100]
        duration = entry.get("duration")
        duration_str = f"{int(duration // 60)}:{int(duration % 60):02d}" if duration else "?:??"
        keyboard.row(
            types.InlineKeyboardButton(
                text=f"{idx}. {escape_html(title[:50])} | {duration_str}",
                callback_data=AudioCallbackData(video_id=entry["id"]).pack()
            )
        )

    nav_row = []
    if page > 0:
        nav_row.append(types.InlineKeyboardButton(
            text="⬅️", callback_data=PaginationCallbackData(action="prev", user_id=user_id, query=query).pack()
        ))
    nav_row.append(types.InlineKeyboardButton(
        text="⏬ Завантажити все", callback_data=DownloadAllCallbackData(user_id=user_id, query=query).pack()
    ))
    if end < len(results):
        nav_row.append(types.InlineKeyboardButton(
            text="➡️", callback_data=PaginationCallbackData(action="next", user_id=user_id, query=query).pack()
        ))
    if nav_row:
        keyboard.row(*nav_row)

    message_id = data.get("message_id")
    try:
        if message_id:
            await bot.edit_message_text(
                chat_id=message.chat.id,
                message_id=message_id,
                text=message_text,
                reply_markup=keyboard.as_markup(),
                parse_mode=ParseMode.HTML
            )
        else:
            msg = await bot.send_message(message.chat.id, message_text, reply_markup=keyboard.as_markup(), parse_mode=ParseMode.HTML)
            save_search_results(user_id, query, results, page, msg.message_id)
    except TelegramBadRequest as e:
        if "message to edit not found" in str(e) or "message can't be edited" in str(e):
            msg = await bot.send_message(message.chat.id, message_text, reply_markup=keyboard.as_markup(), parse_mode=ParseMode.HTML)
            save_search_results(user_id, query, results, page, msg.message_id)
        else:
            logger.error(f"Помилка редагування результатів пошуку для user_id={user_id}: {str(e)}")
            await message.answer("❌ Помилка обробки запиту")

@dp.callback_query(PaginationCallbackData.filter())
async def handle_pagination(callback: CallbackQuery, callback_data: PaginationCallbackData) -> None:
    if not isinstance(callback.message, Message):
        logger.error("Некоректне повідомлення для пагінації пошуку")
        await callback.answer("Некоректне повідомлення")
        return

    data = load_search_results(callback_data.user_id, callback_data.query)
    if not data:
        logger.warning(f"Немає даних для пагінації пошуку для user_id={callback_data.user_id}, query={callback_data.query}")
        await callback.answer("❌ Немає даних для пагінації")
        return

    if callback_data.action == "prev" and data["page"] > 0:
        data["page"] -= 1
    elif callback_data.action == "next" and (data["page"] + 1) * 10 < len(data["results"]):
        data["page"] += 1
    else:
        await callback.answer()
        return

    save_search_results(callback_data.user_id, callback_data.query, data["results"], data["page"], data["message_id"])
    await show_results_page(callback.message, callback_data.user_id, callback_data.query)
    await callback.answer()
    logger.info(f"Виконано пагінацію пошуку для user_id={callback_data.user_id}, query={callback_data.query}, сторінка={data['page']}")

@dp.callback_query(DownloadAllCallbackData.filter())
async def download_all_callback(callback: CallbackQuery, callback_data: DownloadAllCallbackData) -> None:
    if not isinstance(callback.message, Message):
        logger.error("Некоректне повідомлення для масового завантаження")
        await callback.answer("Некоректне повідомлення")
        return

    data = load_search_results(callback_data.user_id, callback_data.query)
    if not data:
        logger.warning(f"Немає даних для масового завантаження для user_id={callback_data.user_id}")
        await callback.message.answer("❌ Немає даних для завантаження")
        return

    if not check_disk_space(MUSIC_DIR):
        logger.error(f"Недостатньо місця на диску для масового завантаження для user_id={callback_data.user_id}")
        await callback.message.answer("❌ Недостатньо місця на диску")
        return

    page = data["page"]
    results = data.get("results", [])
    start = page * 10
    end = min(start + 10, len(results))
    entries = results[start:end]

    async with download_queues_lock:
        queue = download_queues.setdefault(callback_data.user_id, PriorityQueue())
        if queue.qsize() >= Config.MAX_QUEUE_SIZE:
            logger.warning(f"Черга повна для масового завантаження для user_id={callback_data.user_id}")
            await callback.message.answer("❌ Черга повна")
            return
        added_tasks = 0
        for idx, entry in enumerate(entries, start=1):
            if entry.get("id"):
                task = DownloadTask(video_id=entry["id"], chat_id=callback.message.chat.id, priority=idx + 1, user_id=callback_data.user_id)
                queue.put((idx + 1, task))
                added_tasks += 1
        if added_tasks:
            asyncio.create_task(process_download_queue(callback_data.user_id, callback.message.chat.id))
            logger.info(f"Додано {added_tasks} файлів до черги для user_id={callback_data.user_id}")
            await callback.message.answer(f"✅ Додано {added_tasks} файлів до черги")
        else:
            logger.warning(f"Немає файлів для додавання до черги для user_id={callback_data.user_id}")
            await callback.message.answer("⚠️ Немає файлів для додавання")
    await callback.answer()

@dp.callback_query(AudioCallbackData.filter())
async def download_selected_audio(callback: CallbackQuery, callback_data: AudioCallbackData) -> None:
    if not isinstance(callback.message, Message):
        logger.error("Некоректне повідомлення для завантаження аудіо")
        await callback.answer("Некоректне повідомлення")
        return
    if await add_to_queue(callback.from_user.id, callback_data.video_id, callback.message.chat.id):
        logger.info(f"Додано аудіо {callback_data.video_id} до черги для user_id={callback.from_user.id}")
        await callback.message.answer("⏳ Хвилинка")
    else:
        logger.warning(f"Черга повна для user_id={callback.from_user.id}")
        await callback.message.answer("❌ Черга повна")
    await callback.answer()

@dp.startup()
async def on_startup() -> None:
    try:
        if not check_ffmpeg():
            raise RuntimeError("FFmpeg необхідний")
        asyncio.create_task(cleanup_local_files())
        logger.info("✅ Бот запущено з підтримкою RD плейлистів")
    except RuntimeError as e:
        logger.error(f"Помилка запуску: FFmpeg відсутній: {str(e)}")
        raise
    except Exception as e:
        logger.error(f"Несподівана помилка запуску бота: {str(e)}")
        raise

@dp.shutdown()
async def on_shutdown() -> None:
    try:
        await bot.session.close()
        logger.info("Роботу бота завершено")
    except SystemExit:
        logger.info("Завершення бота через SystemExit (очікувана поведінка при перезапуску)")
    except Exception as e:
        logger.error(f"Помилка завершення бота: {str(e)}")

if __name__ == "__main__":
    try:
        asyncio.run(dp.start_polling(bot))
    except TelegramNetworkError as e:
        logger.error(f"Мережева помилка запуску полінгу бота: {str(e)}")
        raise
    except Exception as e:
        logger.error(f"Помилка запуску полінгу бота: {str(e)}")
        raise