from pathlib import Path

from loguru import logger

from .commands import COMMANDS, CommandKind, parse_command
from .models import ConfigMeta, ServerMeta
from .resp import RespParser


def _aof_directory(config: ConfigMeta) -> Path:
    return Path(config.db_directory) / config.appenddirname


def _aof_manifest_path(config: ConfigMeta) -> Path:
    return _aof_directory(config) / f"{config.appendfilename}.manifest"


def _incremental_aof_path(config: ConfigMeta) -> Path:
    return _aof_directory(config) / f"{config.appendfilename}.1.incr.aof"


def _ensure_manifest_entry(manifest: Path, aof_file: Path) -> None:
    existing_lines = manifest.read_text().splitlines() if manifest.exists() else []
    if any(f"file {aof_file.name}" in line for line in existing_lines):
        return

    seq = len(existing_lines) + 1
    entry = f"file {aof_file.name} seq {seq} type i"
    with open(manifest, "a") as file:
        if existing_lines:
            file.write("\n")
        file.write(entry)


def setup_aof(config: ConfigMeta) -> ConfigMeta:
    if config.appendonly != "yes":
        return config

    folder = _aof_directory(config)
    folder.mkdir(parents=True, exist_ok=True)

    manifest = _aof_manifest_path(config)
    manifest.touch(exist_ok=True)

    file_path = _incremental_aof_path(config)
    file_path.touch(exist_ok=True)
    _ensure_manifest_entry(manifest, file_path)
    return config


async def write_to_aof(meta: ServerMeta, msg, data: bytes) -> None:
    command = parse_command(msg[0])
    if command is None:
        return

    spec = COMMANDS.get(command)
    if spec is None:
        logger.debug("Skipping AOF write for unsupported command: {}", command)
        return
    if spec.kind != CommandKind.WRITE:
        return
    if meta.config.appendonly == "no":
        return
    if meta.config.appendfsync != "always":
        return

    with open(_incremental_aof_path(meta.config), "ab") as file:
        file.write(data)


async def read_from_aof(meta: ServerMeta) -> list:
    pending_messages = []
    config = meta.config
    if config.appendonly != "yes":
        return pending_messages

    manifest = _aof_manifest_path(config)
    filenames = []
    with open(manifest, "r") as file:
        for line in file:
            line = line.strip()
            if not line:
                continue
            filenames.append(line.split(" ")[1])

    for file_name in filenames:
        file_path = _aof_directory(config) / file_name
        with open(file_path, "rb") as file:
            parser = RespParser()
            parser.feed(file.read())
            pending_messages.extend(parser.parse_all())

    return pending_messages
