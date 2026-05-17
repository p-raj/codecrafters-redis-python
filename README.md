[![progress-banner](https://backend.codecrafters.io/progress/redis/a4135851-6885-4f11-9602-90e6c760c965)](https://app.codecrafters.io/users/codecrafters-bot?r=2qF)

This is a Python implementation of the
["Build Your Own Redis" Challenge](https://codecrafters.io/challenges/redis).

It implements a small Redis-compatible server with RESP parsing, string/list
commands, streams, sorted sets, replication basics, authentication, RDB loading,
and append-only-file replay.

**Note**: If you're viewing this repo on GitHub, head over to
[codecrafters.io](https://codecrafters.io) to try the challenge.

# Running locally

The entry point is `app/main.py`. It intentionally stays small: it configures
logging, parses CLI arguments, and delegates server startup to `app/server.py`.
Ensure you have `uv` installed, then start the server with:

```sh
./your_program.sh
```

Use `redis-cli` in another shell to send commands:

```sh
redis-cli PING
redis-cli SET grape 284
redis-cli GET grape
```

# Project structure

The server is split into small modules with clear responsibilities:

| Module | Responsibility |
| --- | --- |
| `app/main.py` | CLI entry point and backwards-compatible exports for tests |
| `app/server.py` | Async server lifecycle, client connection loop, replica bootstrap |
| `app/handler.py` | RESP command dispatch and response mapping |
| `app/commands.py` | Command enum, command metadata, and dispatch registration |
| `app/models.py` | Server configuration, replication metadata, callbacks, and key locks |
| `app/store.py` | Named store fields, value kinds, and dataclass-backed record factories |
| `app/server_state.py` | Lock-aware registries for replicas and pub/sub subscribers |
| `app/aof.py` | Append-only-file setup, replay, and command writes |
| `app/cmd/` | Individual Redis command implementations |

Shared mutable state is protected at the boundary: key-level operations use
`KeyLocks`, replica state is owned by `SlaveRegistry`, and pub/sub subscribers
are owned by `PubSubRegistry`. Network writes happen outside registry locks so
slow clients do not block unrelated state updates.

# Tests

The test suite uses Python's built-in `unittest` module, so no extra test
dependency is required:

```sh
uv run --quiet python -m unittest discover
```

The current tests focus on regression-prone behavior: AOF replay, authentication
gating, sorted-set ordering, typed store records, pub/sub and replica registries,
and per-key concurrency locking.

# Troubleshooting

## module `socket` has no attribute `create_server`

When running your server locally, you might see an error like this:

```
Traceback (most recent call last):
  File "/.../python3.7/runpy.py", line 193, in _run_module_as_main
    "__main__", mod_spec)
  File "/.../python3.7/runpy.py", line 85, in _run_code
    exec(code, run_globals)
  File "/app/app/main.py", line 11, in <module>
    main()
  File "/app/app/main.py", line 6, in main
    s = socket.create_server(("localhost", 6379), reuse_port=True)
AttributeError: module 'socket' has no attribute 'create_server'
```

This is because `socket.create_server` was introduced in Python 3.8, and you
might be running an older version.

You can fix this by installing Python 3.8 locally and using that.

If you'd like to use a different version of Python, change the `buildpack` value
in `codecrafters.yml`.
