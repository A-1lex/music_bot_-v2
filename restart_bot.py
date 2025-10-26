import subprocess
import sys
import time
import psutil
import os
import logging
from pathlib import Path
from datetime import datetime

# Налаштування логування
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler("logs/restart_bot.log", encoding="utf-8"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

def is_process_running(process_name: str) -> bool:
    """Перевіряє, чи запущений процес із заданою назвою."""
    try:
        for proc in psutil.process_iter(['name']):
            if proc.info['name'].lower() == process_name.lower():
                return True
        return False
    except Exception as e:
        logger.error(f"Помилка перевірки запущених процесів: {str(e)}")
        return False

def terminate_bot_process(process_name: str = "python.exe") -> None:
    """Завершує всі процеси python.exe, які можуть бути ботом."""
    try:
        for proc in psutil.process_iter(['name', 'cmdline']):
            if proc.info['name'].lower() == process_name.lower():
                cmdline = proc.info.get('cmdline', [])
                if any("bot2.py" in arg for arg in cmdline):
                    logger.info(f"Завершення процесу {proc.pid} з командою {cmdline}")
                    proc.terminate()
                    proc.wait(timeout=5)  # Чекаємо до 5 секунд на завершення
    except psutil.NoSuchProcess:
        logger.warning("Процес уже завершено")
    except Exception as e:
        logger.error(f"Помилка завершення процесу {process_name}: {str(e)}")

def main():
    try:
        bot_script = Path(__file__).resolve().parent / "bot2.py"
        if not bot_script.exists():
            logger.error(f"Скрипт бота {bot_script} не знайдено")
            return

        # Перевіряємо, чи запущений попередній процес бота
        if is_process_running("python.exe"):
            logger.info("Виявлено запущений процес python.exe, спроба завершити")
            terminate_bot_process()
            # Додаємо затримку для завершення мережевих операцій
            logger.info("Чекаємо 3 секунди перед перезапуском")
            time.sleep(3)

        # Запускаємо бот
        logger.info(f"Запуск бота: {bot_script}")
        python = sys.executable
        env = os.environ.copy()
        # Переконаємося, що використовується те саме віртуальне середовище
        subprocess.Popen([python, str(bot_script)], env=env, cwd=Path(__file__).resolve().parent)
        logger.info(f"Бот успішно запущено: {bot_script}")
    except Exception as e:
        logger.error(f"Помилка перезапуску бота: {str(e)}")
        sys.exit(1)

if __name__ == "__main__":
    main()