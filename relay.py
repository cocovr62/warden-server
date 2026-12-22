import asyncio, json, os, re, time

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

HOST, MAX_PLAYERS, MAX_ROOMS, MAX_FRAME, MAX_RATE = 1, 6, 500, 4096, 400
rooms = {}      # code -> {player id: connection}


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
    else:
        if not room:
            await asyncio.sleep(1)      # slows down guessing codes
            return await farewell(ws, op="error", why="NO ROOM " + code)
        me = next((i for i in range(2, MAX_PLAYERS + 1) if i not in room), None)
        if me is None:
            return await farewell(ws, op="error", why="ROOM IS FULL")
    room[me] = ws
    try:
        await tell(ws, op="ok", id=me)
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
            target = room.get(frame[0] if me == HOST else HOST)
            if target and target is not ws:
                try:
                    await target.send(bytes([me]) + frame[1:])
                except ConnectionClosed:
                    pass
    except ConnectionClosed:
        pass
    finally:
        if me == HOST:
            rooms.pop(code, None)
            guests = [other for player, other in room.items() if player != HOST]
            await asyncio.gather(*(farewell(other, op="closed") for other in guests))
        else:
            room.pop(me, None)
            if HOST in room and rooms.get(code) is room:
                await tell(room[HOST], op="left", id=me)


def web_page(connection, request):
    """Browsers and health checks get a plain page; the game gets a connection."""
    if request.headers.get("Upgrade", "").lower() != "websocket":
        return connection.respond(200, "The Warden server is running.\n")


async def main():
    port = int(os.environ.get("PORT", 8080))
    async with serve(handle, "0.0.0.0", port, process_request=web_page, max_size=MAX_FRAME, ping_interval=10, ping_timeout=15):
        print("relay listening on port", port, flush=True)
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
