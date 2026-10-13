"""One-shot: print otel-stream state + per-signal consumer pending (disposable)."""
import asyncio

import nats


async def main():
    nc = await nats.connect("nats://127.0.0.1:4222")
    jsm = nc.jsm()
    info = await jsm.stream_info("otel-stream")
    s = info.state
    print(
        f"stream msgs={s.msgs} bytes={s.bytes} "
        f"first_seq={s.first_seq} last_seq={s.last_seq}"
    )
    for consumer in await jsm.consumers_info("otel-stream"):
        c = consumer
        print(
            f"  consumer {c.name}: pending={c.num_pending} "
            f"ack_pending={c.num_ack_pending} redelivered={c.num_redelivered}"
        )
    await nc.drain()


asyncio.run(main())
