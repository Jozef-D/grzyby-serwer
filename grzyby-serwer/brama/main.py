import asyncio, json, os, time
from contextlib import asynccontextmanager
from uuid import uuid4

import redis.asyncio as redis
from fastapi import FastAPI, HTTPException, UploadFile
from fastapi.responses import JSONResponse, Response

STREAM, GROUP = "predict", "workers"
REDIS_URL = os.environ["REDIS_URL"]   # zamiast adresu na sztywno: potrzebne pod hasło / inny host
CZEKAJ_S = 2.5                        # ile brama czeka na wynik, zanim odda 202
MAX_PROB = 3                          # po tylu próbach zadanie -> NIEUDANE
WYGASA_PO_S = 60                      # nikt nie pobrał przez 60 s -> WYGASLE
TTL_S = 900                           # czas życia zdjęcia, wyniku i stanu zadania

async def ensure_group(r):
    try:
        await r.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise


@asynccontextmanager
async def lifespan(app: FastAPI):
    r = redis.from_url(REDIS_URL)
    await ensure_group(r)
    app.state.r = r
    reaper_task = asyncio.create_task(reaper(r))
    yield
    reaper_task.cancel()
    await r.aclose()


app = FastAPI(lifespan=lifespan)


# pomocnicze

async def aktywne_wezly(r):
    return len([k async for k in r.scan_iter("worker:*")])


async def stan_zadania(r, tid):
    """Zwraca (status, wynik_json_bytes | None). Status None = zadanie nieznane / wygasło z Redisa."""
    wynik = await r.get(f"result:{tid}")
    if wynik is not None:
        return "ZAKONCZONE", wynik
    task = await r.hgetall(f"task:{tid}")
    if not task:
        return None, None
    status = task[b"status"].decode()
    if status == "OCZEKUJE" and time.time() - float(task[b"utworzone"]) > WYGASA_PO_S:
        status = "WYGASLE" # leniwe wygaszanie: bez osobnego skanowania kolejki
    return status, None


# API publiczne

@app.post("/api/v1/predictions")
async def predict(file):
    r = app.state.r
    data = await file.read()
    if not data:
        raise HTTPException(400, "Puste zdjęcie")
    if not data.startswith(b"\xff\xd8"): # sygnatura JPEG
        raise HTTPException(415, "Oczekiwano zdjęcia JPEG")

    if not await aktywne_wezly(r):
        return JSONResponse({"error": "brak węzłów"}, status_code=503,
                            headers={"Retry-After": "30"})

    tid = uuid4().hex
    async with r.pipeline(transaction=True) as p:
        p.set(f"img:{tid}", data, ex=TTL_S)
        p.hset(f"task:{tid}", mapping={"status": "OCZEKUJE", "proba": 0,
                                       "utworzone": time.time()})
        p.expire(f"task:{tid}", TTL_S)
        p.xadd(STREAM, {"id": tid}, maxlen=10000, approximate=True)
        await p.execute()

    if await r.blpop([f"done:{tid}"], timeout=CZEKAJ_S) is None:
        return JSONResponse({"task_id": tid, "status": "OCZEKUJE"}, status_code=202)

    status, wynik = await stan_zadania(r, tid)
    if wynik is not None:
        return Response(wynik, media_type="application/json")
    # obudził nas reaper, ale wyniku nie ma -> zadanie NIEUDANE
    return JSONResponse({"task_id": tid, "status": status}, status_code=502)


@app.get("/api/v1/predictions/{tid}")
async def get_prediction(tid):
    status, wynik = await stan_zadania(app.state.r, tid)
    if wynik is not None:
        return Response(wynik, media_type="application/json")
    if status is None:
        return JSONResponse({"task_id": tid, "status": "NIEZNANE"}, status_code=404)
    return JSONResponse({"task_id": tid, "status": status})


# tylko z vpn-a

@app.get("/health")
async def health():
    r = app.state.r
    await r.ping()
    return {"status": "ok", "wezly": await aktywne_wezly(r)}


@app.get("/admin/workers")
async def workers():
    r = app.state.r
    out = []
    async for k in r.scan_iter("worker:*"):
        v = await r.get(k)
        if v:
            out.append({"id": k.decode().split(":", 1)[1], **json.loads(v)})
    return out


# ---------------------------------------------------------------- reaper

async def zwroc_osierocone(r):
    for e in await r.xpending_range(STREAM, GROUP, "-", "+", 100):
        if await r.exists(f"worker:{e['consumer'].decode()}"):
            continue # węzeł żyje
        msg_id = e["message_id"]
        msgs = await r.xrange(STREAM, min=msg_id, max=msg_id)
        if not msgs or not msgs[0][1]:
            await r.xack(STREAM, GROUP, msg_id) # wpis już usunięty: tylko posprzątaj PEL
            continue
        tid = msgs[0][1][b"id"].decode()
        proba = await r.hincrby(f"task:{tid}", "proba", 1)
        async with r.pipeline(transaction=True) as p:
            p.xack(STREAM, GROUP, msg_id)
            p.xdel(STREAM, msg_id)
            p.expire(f"task:{tid}", TTL_S) # hincrby mógł odtworzyć klucz bez TTL
            if proba < MAX_PROB:
                p.hset(f"task:{tid}", "status", "OCZEKUJE")
                p.xadd(STREAM, {"id": tid}, maxlen=10000, approximate=True)
            else:
                p.hset(f"task:{tid}", "status", "NIEUDANE")
                p.lpush(f"done:{tid}", 1) # obudź czekającą bramę
                p.expire(f"done:{tid}", 60)
            await p.execute()
        print(f"[reaper] zadanie {tid}: węzeł {e['consumer'].decode()} nie żyje, próba {proba}",
              flush=True)


async def reaper(r):
    while True:
        await asyncio.sleep(5)
        try:
            await zwroc_osierocone(r)
        except redis.ResponseError as e:
            if "NOGROUP" in str(e): # np. po restarcie Redisa
                await ensure_group(r)
            else:
                print(f"[reaper] błąd: {e!r}", flush=True)
        except Exception as e: # reaper nie może umrzeć po cichu
            print(f"[reaper] błąd: {e!r}", flush=True)
