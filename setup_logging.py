import logging
import sys


def setup_logging():
    logger = logging.getLogger("pipeline")
    logger.setLevel(logging.DEBUG)

    formatter = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")

    # Файловый хендлер
    file_handler = logging.FileHandler("pipeline.log", encoding="utf-8")
    file_handler.setFormatter(formatter)

    # Консольный хендлер
    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setFormatter(formatter)

    logger.addHandler(file_handler)
    logger.addHandler(stream_handler)

    return logger


# Создаем экземпляр логгера для импорта в другие модули
logger = setup_logging()