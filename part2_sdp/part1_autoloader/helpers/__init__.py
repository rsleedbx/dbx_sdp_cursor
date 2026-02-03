"""
Helper modules for Part 1: Local Autoloader Development

These modules encapsulate reusable logic that can be:
- Tested independently
- Reused in Part 2 (SDP) with minimal changes
- Developed with AI assistance (clear separation of concerns)
"""

from .data_generator import generate_orders
from .autoloader_ingest import create_autoloader_stream, ingest_with_autoloader

__all__ = [
    "generate_orders",
    "create_autoloader_stream",
    "ingest_with_autoloader",
]
