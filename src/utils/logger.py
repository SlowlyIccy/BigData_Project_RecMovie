"""
Logger — ระบบ logging สำหรับ pipeline
ใช้ loguru สำหรับ structured logging ที่อ่านง่าย
"""
from loguru import logger
import sys
import os

# ลบ default handler
logger.remove()

# Console handler — สี + format สวยๆ
logger.add(
    sys.stdout,
    format="<green>{time:HH:mm:ss}</green> | <level>{level: <8}</level> | <cyan>{name}</cyan>:<cyan>{function}</cyan> - <level>{message}</level>",
    level="INFO",
    colorize=True,
)

# File handler — เก็บ log ไว้ใน logs/
LOG_DIR = os.path.join(os.path.dirname(__file__), "..", "..", "logs")
os.makedirs(LOG_DIR, exist_ok=True)

logger.add(
    os.path.join(LOG_DIR, "pipeline_{time:YYYY-MM-DD}.log"),
    format="{time:YYYY-MM-DD HH:mm:ss} | {level: <8} | {name}:{function}:{line} - {message}",
    level="DEBUG",
    rotation="10 MB",
    retention="7 days",
    compression="zip",
)


def get_logger(name: str = "pipeline"):
    """ดึง logger พร้อม context name"""
    return logger.bind(name=name)
