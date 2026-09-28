"""Inspect the otel-stream backlog and per-signal consumer state.

Usage (inside the container, where the `nats` package is installed):
    python3 /tmp/inspect_stream.py [nats_url]
"""
import asyncio
import sys

import nats


async def main(url: str) -> None:
    nc = await nats.connect(url)
    js = nc.jetstream()
    si = await js.stream_info("otel-stream")
    st = si.state
    print(
        f"stream: msgs={getattr(st, 'msg_count', '?')} bytes={getattr(st, 'bytes', '?')} "
        f"first_seq={st.first_seq} last_seq={st.last_seq}"
    )
    for durable in ("infino-otel-logs", "infino-otel-metrics", "infino-otel-traces"):
        try:
            ci = await js.consumer_info("otel-stream", durable)
        except Exception as e:
            print(f"{durable}: error: {e}")
            continue
        delivered = ci.delivered.stream_seq if ci.delivered else 0
        print(
            f"{durable}: ack_floor={ci.ack_floor.stream_seq} "
            f"delivered={delivered} num_pending={ci.num_pending} "
            f"num_ack_pending={ci.num_ack_pending} "
            f"max_deliver={ci.config.max_deliver}"
        )
    await nc.close()


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1] if len(sys.argv) > 1 else "nats://localhost:4222"))
