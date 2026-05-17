from pathlib import Path
from typing import Final

BASE_DIR: Final = Path(__file__).resolve().parent

DEFAULT_HOST: Final = "localhost"
DEFAULT_PORT: Final = 6379
DEFAULT_DB_FILENAME: Final = "rdb.hex"

DEFAULT_APPENDONLY: Final = "no"
DEFAULT_APPEND_DIRNAME: Final = "appendonlydir"
DEFAULT_APPEND_FILENAME: Final = "appendonly.aof"
DEFAULT_APPEND_FSYNC: Final = "everysec"

DEFAULT_MASTER_REPL_ID: Final = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb"
INITIAL_REPLICATION_OFFSET: Final = 0

READ_CHUNK_SIZE: Final = 1024
NO_EXPIRY: Final = -1

BLPOP_POLL_INTERVAL_SECONDS: Final = 0.01
XREAD_POLL_INTERVAL_SECONDS: Final = 0.001
WAIT_POLL_INTERVAL_SECONDS: Final = 0.1
WAIT_POLL_INTERVAL_MILLISECONDS: Final = 100
