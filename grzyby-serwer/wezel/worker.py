import os, json, signal, socket, threading, time, redis

STREAM, GROUP = "predict", "workers"
r = redis.Redis.from_url(os.environ["REDIS_URL"])
WID = os.environ.get("WORKER_ID") or socket.gethostname()
stop = threading.Event()
FAKE_DELAY = float(os.environ.get("FAKE_DELAY", "0.3"))

import time

FAKE_MODEL = "duzy-placeholder-0.1"

TOX_ORDER = [
    "smiertelnie_trujacy",
    "trujacy",
    "psychoaktywny",
    "uwaga",
    "nieznany",
    "niejadalny",
    "jadalny",
]

FAKE_TOP3 = [
    {"gbif_key": 1111111, "nazwa_lac": "Boletus edulis",
     "nazwa_pl": "borowik szlachetny", "p": 0.81, "toksycznosc": "jadalny"},
    {"gbif_key": 2222222, "nazwa_lac": "Tylopilus felleus",
     "nazwa_pl": "goryczak żółciowy", "p": 0.12, "toksycznosc": "niejadalny"},
    {"gbif_key": 4444444, "nazwa_lac": "Amanita phalloides",
     "nazwa_pl": "muchomor sromotnikowy", "p": 0.04, "toksycznosc": "smiertelnie_trujacy"},
]


def most_dangerous(codes):
    known = [c for c in codes if c in TOX_ORDER]
    if not known:
        return "nieznany"
    worst = min(known, key=TOX_ORDER.index)
    return None if worst == "jadalny" else worst


def model_predict(img):
    start = time.perf_counter()
    time.sleep(FAKE_DELAY)
    predykcje = sorted(FAKE_TOP3, key=lambda p: p["p"], reverse=True)[:3]
    return {
        "status": "ZAKONCZONE",
        "model": FAKE_MODEL,
        "wezel": WID,
        "czas_ms": int((time.perf_counter() - start) * 1000),
        "predykcje": predykcje,
        "ostrzezenie": most_dangerous([p["toksycznosc"] for p in predykcje]),
    }

def on_term(signum, frame):
    print(f"[{WID}] sygnał {signum}, kończę bieżące zadanie")
    stop.set()

signal.signal(signal.SIGTERM, on_term)
signal.signal(signal.SIGINT, on_term)

def ensure_group():
    try:
        r.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise

def heartbeat():
    while True:
        try:
            r.set(f"worker:{WID}", json.dumps({"model": "atrapa"}), ex=15)
        except redis.RedisError as e:
            print(f"[{WID}] heartbeat nieudany: {e}")
        if stop.wait(5):
            return

print(f"[{WID}] start, REDIS_URL={os.environ['REDIS_URL']}, ping={r.ping()}")
ensure_group()
hb = threading.Thread(target=heartbeat, daemon=True)
hb.start()

start_id = "0"
while not stop.is_set():
    try:
        resp = r.xreadgroup(GROUP, WID, {STREAM: start_id}, count=8, block=2000)
    except redis.ResponseError as e:
        if "NOGROUP" in str(e):
            print(f"[{WID}] brak grupy, tworzę ją")
            ensure_group()
            continue
        raise
    except redis.ConnectionError as e:
        print(f"[{WID}] brak połączenia z Redisem: {e}")
        time.sleep(2)
        continue

    batch = resp[0][1] if resp else []
    if start_id == "0" and not batch:
        start_id = ">"
        continue

    for msg_id, fields in batch:
        if not fields:
            r.xack(STREAM, GROUP, msg_id)
            continue
        tid = fields[b"id"].decode()
        img = r.get(f"img:{tid}")
        if img is None:
            r.xack(STREAM, GROUP, msg_id)
            continue
        wynik = model_predict(img)
        p = r.pipeline()
        p.set(f"result:{tid}", json.dumps(wynik), ex=900)
        p.hset(f"task:{tid}", "status", "ZAKONCZONE")
        p.lpush(f"done:{tid}", 1); p.expire(f"done:{tid}", 60)
        p.xack(STREAM, GROUP, msg_id); p.xdel(STREAM, msg_id)
        p.execute()

hb.join()
r.delete(f"worker:{WID}")
print(f"[{WID}] zamknięty")