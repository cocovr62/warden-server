#!/usr/bin/env python3
"""Room relay for The Warden, so friends on different networks can play together.

Run:  pip install websockets && python3 relay.py      (listens on $PORT, default 8080)
Put it behind HTTPS and enter wss://your-address in the game's SERVER page.

The first message on a connection is {"op": "create"|"join", "code": "..."}. After that,
binary frames from the host start with the target id, and arrive starting with the sender id.
"""
import asyncio, json, os, re, time

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

HOST, MAX_PLAYERS, MAX_ROOMS, MAX_FRAME, MAX_RATE = 1, 6, 500, 8192, 400
EVERYONE = 255  # target for voice, which goes straight to all other players
rooms = {}      # code -> {player id: connection}
public = set()  # codes of rooms shown in the server list
seen = {}       # game session -> last time it asked for the counter


async def tell(ws, **message):
    try:
        await ws.send(json.dumps(message))
    except ConnectionClosed:
        pass


async def farewell(ws, **message):
    """Send a last message and let the other side hang up, so it is not lost."""
    await tell(ws, **message)
    try:
        await asyncio.wait_for(ws.wait_closed(), 3)
    except asyncio.TimeoutError:
        await ws.close()


async def pass_on(ws, data):
    """Drops the message when that player's connection cannot keep up."""
    if ws.transport and ws.transport.get_write_buffer_size() < 200_000:
        try:
            await ws.send(data)
        except ConnectionClosed:
            pass


async def handle(ws):
    try:
        hello = json.loads(await asyncio.wait_for(ws.recv(), 10))
        op, code = hello["op"], hello["code"]
        assert op in ("create", "join") and re.fullmatch(r"[A-Z0-9]{1,8}", code)
    except (ConnectionClosed, asyncio.TimeoutError, ValueError, KeyError, TypeError, AssertionError):
        return
    room = rooms.get(code)
    if op == "create":
        if room or len(rooms) >= MAX_ROOMS:
            return await farewell(ws, op="error", why="CODE ALREADY IN USE" if room else "SERVER IS FULL")
        room, me = {}, HOST
        rooms[code] = room
        if hello.get("public") is True:
            public.add(code)
    else:
        if not room:
            await asyncio.sleep(1)      # slows down guessing codes
            return await farewell(ws, op="error", why="NO ROOM " + code)
        me = next((i for i in range(2, MAX_PLAYERS + 1) if i not in room), None)
        if me is None:
            return await farewell(ws, op="error", why="ROOM IS FULL")
    room[me] = ws
    try:
        await tell(ws, op="ok", id=me, voice=True)
        if me != HOST:
            await tell(room[HOST], op="joined", id=me)
        window, count = time.monotonic(), 0
        async for frame in ws:
            now = time.monotonic()
            if now - window > 1:
                window, count = now, 0
            count += 1
            if not isinstance(frame, bytes) or len(frame) < 2 or count > MAX_RATE:
                continue
            data = bytes([me]) + frame[1:]
            if frame[0] == EVERYONE:
                for other in [w for player, w in room.items() if player != me]:
                    await pass_on(other, data)
                continue
            target = room.get(frame[0] if me == HOST else HOST)
            if target and target is not ws:
                await pass_on(target, data)
    except ConnectionClosed:
        pass
    finally:
        if me == HOST:
            rooms.pop(code, None)
            public.discard(code)
            guests = [other for player, other in room.items() if player != HOST]
            await asyncio.gather(*(farewell(other, op="closed") for other in guests))
        else:
            room.pop(me, None)
            if HOST in room and rooms.get(code) is room:
                await tell(room[HOST], op="left", id=me)


def web_page(connection, request):
    """The player counter, and a plain page for browsers; the game itself gets a connection."""
    if request.headers.get("Upgrade", "").lower() != "websocket":
        ask = re.fullmatch(r"/(online|status)\?id=([0-9a-f]{12})", request.path)
        if ask:
            now = time.monotonic()
            for session in [s for s, t in seen.items() if now - t > 50]:
                del seen[session]
            if len(seen) < 5000 or ask[2] in seen:
                seen[ask[2]] = now
            text = "ONLINE %d\n" % len(seen)
            if ask[1] == "status":
                free = [(code, len(rooms[code])) for code in public if len(rooms[code]) < MAX_PLAYERS]
                free.sort(key=lambda room: -room[1])
                text += "".join("%s %d\n" % room for room in free[:12])
            return connection.respond(200, text)
        return connection.respond(200, "The Warden server is running.\n")


async def main():
    port = int(os.environ.get("PORT", 8080))
    async with serve(handle, "0.0.0.0", port, process_request=web_page, max_size=MAX_FRAME, ping_interval=10, ping_timeout=15):
        print("relay listening on port", port, flush=True)
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
