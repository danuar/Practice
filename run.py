import multiprocessing
import random
import time
from pipeline import DataPipeline, logger
from fastapi import FastAPI, Response
import uvicorn
import streamlit.web.cli as stcli
import json
import hashlib

# FastAPI Mock
app = FastAPI()
db = [{"id": 1, "val": 10}]
fake_schema = [{"id": 1, "val": 10, "fake": "kljlk"}]

@app.get("/data")
def get_data():
    content = json.dumps(db)
    return Response(content, media_type="application/json", headers={"ETag": hashlib.md5(content.encode()).hexdigest()})

@app.post("/data")
def post_data():
    db.append({"id": len(db) + 1, "val": random.randint(1, 100)})

@app.patch("/data")
def patch_data():
    db[len(db)-random.randint(1, len(db))]["val"] = random.randint(1, 100)

@app.delete("/data")
def delete_data():
    db.pop(len(db)-1)

@app.get("/fake_data")
def get_fake_data():
    content = json.dumps(fake_schema)
    return Response(content, media_type="application/json", headers={"ETag": hashlib.md5(content.encode()).hexdigest()})

# Runners
def run_api():
    host = "0.0.0.0"
    port = 1234
    logger.info(f"Заглушка API запущена на {host}:{port}")
    uvicorn.run(app, host=host, port=port, log_level="warning")

def run_ui():
    import sys
    sys.argv = ["streamlit", "run", "app.py", "--server.port=8096", "--browser.gatherUsageStats=false"]
    logger.info(f"Streamlit запущен с параметрами: {sys.argv}")
    stcli.main()

def run_scheduler():
    pipe = DataPipeline()
    logger.info("Планировщик запущен")
    last_start = 0
    while True:
        try:
            interval = pipe.config.update_interval if pipe.config else 10
            if time.time() - last_start < interval:
                time.sleep(min(1, max(0, interval - (time.time() - last_start))))
                continue
            if pipe.config.use_watchdog and not pipe.config.is_http:
                time.sleep(1)
                continue
            pipe.run_cycle()
            last_start = time.time()
            time.sleep(min(1, max(0, interval)))
        except Exception as e:
            logger.critical(f"Планировщик упал: {e}")
            time.sleep(5)


def run_all():
    """Запуск сразу всего ради удобство (не подходит для отладки)"""
    p_api = multiprocessing.Process(target=run_api, name="API", daemon=True)
    p_ui = multiprocessing.Process(target=run_ui, name="UI", daemon=True)

    p_api.start()
    p_ui.start()

    try:
        run_scheduler()
    except KeyboardInterrupt:
        logger.info("Остановка системы пользователем...")
    finally:
        p_api.terminate()
        p_ui.terminate()
        logger.info("Все процессы завершены.")

if __name__ == "__main__":
    run_all()