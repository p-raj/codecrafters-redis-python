from app.main import (
    AuthCallbacks,
    BytesCallbacks,
    ChannelCallbacks,
    ConfigMeta,
    HandlerCallbacks,
    MasterReplication,
    RdbCallbacks,
    ReplicationInfo,
    ReplicationMeta,
    Role,
    ServerCallbacks,
    ServerChannelCallbacks,
    ServerMeta,
    SlaveCallbacks,
    SlaveReplication,
    SnapshotCallbacks,
    TransactionCallbacks,
    WatchCallbacks,
)


async def async_noop(*args, **kwargs):
    return None


def make_meta(config: ConfigMeta | None = None) -> ServerMeta:
    return ServerMeta(
        config=config or ConfigMeta(".", "rdb.hex"),
        replication=ReplicationMeta(
            id="test-server",
            role=Role.MASTER,
            info=ReplicationInfo(host="localhost", port=6379),
            master=MasterReplication(master_replid="test-repl-id"),
            slave=SlaveReplication(),
        ),
        acl={
            "loggedin": {},
            "default": {
                "flags": ["nopass"],
                "passwords": [],
            },
        },
    )


def make_callbacks(*, needs_auth=False, has_auth=True) -> HandlerCallbacks:
    async def _needs_auth():
        return needs_auth

    async def _has_auth():
        return has_auth

    return HandlerCallbacks(
        snap=SnapshotCallbacks(
            init=async_noop,
            load=async_noop,
            compare=async_noop,
            update=async_noop,
            flush=async_noop,
            discard=async_noop,
        ),
        multi=TransactionCallbacks(
            init=async_noop,
            load=async_noop,
            iter=async_noop,
            update=async_noop,
            discard=async_noop,
        ),
        watch=WatchCallbacks(
            load=async_noop,
            update=async_noop,
            discard=async_noop,
        ),
        slave=SlaveCallbacks(
            add=async_noop,
            list=async_noop,
            broadcast=async_noop,
            update_bytes=async_noop,
        ),
        rdb=RdbCallbacks(send=async_noop),
        bytes=BytesCallbacks(update_connection=async_noop),
        channel=ChannelCallbacks(
            subscribe=async_noop,
            unsubscribe=async_noop,
            list=async_noop,
            count=async_noop,
            publish=async_noop,
        ),
        auth=AuthCallbacks(
            login=async_noop,
            needs_auth=_needs_auth,
            has_auth=_has_auth,
        ),
    )


def make_server_callbacks() -> ServerCallbacks:
    return ServerCallbacks(
        slave=SlaveCallbacks(
            add=async_noop,
            list=async_noop,
            broadcast=async_noop,
            update_bytes=async_noop,
        ),
        channel=ServerChannelCallbacks(
            subscribe=async_noop,
            unsubscribe=async_noop,
            publish=async_noop,
        ),
    )
