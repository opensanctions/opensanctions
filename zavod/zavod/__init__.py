import logging

from zavod import settings
from zavod.context import Context
from zavod.entity import Entity
from zavod.meta import Dataset

__version__ = "0.7.5"
__all__ = [
    "Context",
    "Dataset",
    "Entity",
    "settings",
]

logging.getLogger("urllib3.connectionpool").setLevel(logging.ERROR)
logging.getLogger("pdfminer").setLevel(logging.WARNING)
