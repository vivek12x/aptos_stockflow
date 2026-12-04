import os
from pathlib import Path

DB = os.environ.get("HARNESS_DB", "postgresql://aptos:aptos@localhost:5433/aptos")
API = os.environ.get("HARNESS_API", "http://localhost:8080")
PAYMENTS = os.environ.get("HARNESS_PAYMENTS", "http://localhost:9001")
OUT = Path(__file__).parent / "out"
OUT.mkdir(exist_ok=True)
