import logging
import sys


def get_logger(name: str, level: int = logging.INFO) -> logging.Logger:
    """Создает и настраивает единый логгер с форматированием времени и уровня."""
    logger = logging.getLogger(name)
    logger.setLevel(level)

    # Защита от дублирования обработчиков при повторном вызове get_logger
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setLevel(level)

        formatter = logging.Formatter(
            fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
        logger.propagate = False

    return logger