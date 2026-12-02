
import csv
import json
import os

from datetime import datetime, timedelta, date
from pathlib import Path
from urllib.request import urlopen
from concurrent.futures import ThreadPoolExecutor

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pymongo import MongoClient
from pymongo.errors import PyMongoError


# ==========================================
# CONFIGURATION
# ==========================================

BASE = Path(__file__).resolve().parent
ROOT = BASE.parent
RESULTATS = ROOT / "resultats"
STATIC = BASE / "static"

app = FastAPI(
    title="TaxiPulse NYC API",
    description="Distributed Taxi Demand Analytics",
    version="1.0.0"
)

client = MongoClient(
    os.getenv("MONGO_URI", "mongodb://127.0.0.1:27017"),
    serverSelectionTimeoutMS=3000,
    connectTimeoutMS=3000,
    socketTimeoutMS=15000
)

db = client["projet"]
collection = db["previsions_taxis"]

MODEL = "rf_v1"
TEST_START = date(2024, 3, 16)
TEST_END = date(2024, 4, 1)

app.mount(
    "/static",
    StaticFiles(directory=str(STATIC)),
    name="static"
)


# ==========================================
# UTILITAIRES
# ==========================================

def read_json(filename):
    path = RESULTATS / filename

    if not path.exists():
        raise HTTPException(
            status_code=503,
            detail=f"Rapport absent : {filename}"
        )

    raw = path.read_bytes()

    encoding = (
        "utf-16"
        if raw.startswith((b"\xff\xfe", b"\xfe\xff"))
        else "utf-8-sig"
    )

    return json.loads(raw.decode(encoding))


def read_csv(filename):
    path = RESULTATS / filename

    if not path.exists():
        raise HTTPException(
            status_code=503,
            detail=f"CSV absent : {filename}"
        )

    with path.open(
        encoding="utf-8-sig",
        newline=""
    ) as f:
        return list(csv.DictReader(f, delimiter=";"))


def load_zones():
    path = ROOT / "donnees" / "taxi_zone_lookup.csv"

    if not path.exists():
        raise HTTPException(
            status_code=503,
            detail="Referentiel des zones absent"
        )

    zones = []

    with path.open(
        encoding="utf-8-sig",
        newline=""
    ) as f:
        for row in csv.DictReader(f):
            zone_id = int(row["LocationID"])

            if 1 <= zone_id <= 263:
                zones.append({
                    "zone_id": zone_id,
                    "borough": row["Borough"],
                    "zone": row["Zone"]
                })

    return zones


def time_range(start, days):
    end = start + timedelta(days=days)

    if start < TEST_START or end > TEST_END:
        raise HTTPException(
            status_code=400,
            detail="Periode disponible : 16 au 31 mars 2024"
        )

    return (
        datetime.combine(start, datetime.min.time()),
        datetime.combine(end, datetime.min.time())
    )


def fetch_json(url):
    from urllib.request import Request

    request = Request(
        url,
        headers={"Accept": "application/json"}
    )

    with urlopen(request, timeout=15) as response:
        return json.loads(
            response.read().decode("utf-8")
        )


def mongo_error(exc):
    raise HTTPException(
        status_code=503,
        detail="MongoDB indisponible ou requete interrompue"
    ) from exc


# ==========================================
# PAGE PRINCIPALE
# ==========================================

@app.get("/")
def home():
    path = STATIC / "index.html"

    if not path.exists():
        return {
            "application": "TaxiPulse NYC",
            "backend": "ready",
            "documentation": "/docs",
            "frontend": "pending"
        }

    return FileResponse(path)


# ==========================================
# OVERVIEW
# ==========================================

@app.get("/api/overview")
def overview():
    quality = read_json("11_controles_qualite.json")
    failure = read_json("10_comparaison_panne.json")
    normal = failure["execution_normale"]

    try:
        documents = collection.count_documents({
            "version_modele": MODEL
        })
    except PyMongoError as exc:
        mongo_error(exc)

    return {
        "dataset": "NYC TLC Yellow Taxi - Q1 2024",
        "clean_trips": quality["trajets_propres"],
        "zones": 263,
        "grid_rows": 574392,
        "zero_demand_cells": quality["cases_demande_zero"],
        "stored_predictions": documents,
        "expected_predictions": quality["nombre_predictions"],
        "mae": normal["mae_test_rf"],
        "stored_mae": quality["mae_predictions_stockees"],
        "quality_passed": quality["controles_reussis"],
        "quality_total": quality["nombre_controles"],
        "model": MODEL,
        "test_start": "2024-03-16",
        "test_end": "2024-03-31",
        "metrics_type": "historical_experiment"
    }


# ==========================================
# REFERENTIEL DES ZONES
# ==========================================

@app.get("/api/zones")
def zones():
    return load_zones()


# ==========================================
# PREDICTIVE INTELLIGENCE
# ==========================================

@app.get("/api/predictions")
def predictions(
    zone_id: int = Query(79, ge=1, le=263),
    start: date = date(2024, 3, 18),
    days: int = Query(2, ge=1, le=16)
):
    begin, end = time_range(start, days)

    query = {
        "zone_id": zone_id,
        "version_modele": MODEL,
        "heure": {
            "$gte": begin,
            "$lt": end
        }
    }

    try:
        rows = list(
            collection.find(
                query,
                {
                    "_id": 0,
                    "zone_id": 1,
                    "heure": 1,
                    "observe": 1,
                    "prevu": 1
                }
            ).sort("heure", 1)
        )
    except PyMongoError as exc:
        mongo_error(exc)

    observed = sum(r["observe"] for r in rows)
    predicted = sum(r["prevu"] for r in rows)

    errors = [
        abs(r["observe"] - r["prevu"])
        for r in rows
    ]

    for row in rows:
        row["absolute_error"] = round(
            abs(row["observe"] - row["prevu"]), 4
        )

    return {
        "zone_id": zone_id,
        "model": MODEL,
        "start": str(start),
        "days": days,
        "count": len(rows),
        "expected_count": days * 24,
        "observed_total": observed,
        "predicted_total": round(predicted, 2),
        "mae": (
            round(sum(errors) / len(errors), 4)
            if errors else None
        ),
        "series": rows
    }


# ==========================================
# NYC DEMAND EXPLORER
# ==========================================

@app.get("/api/demand")
def demand(
    start: date = date(2024, 3, 18),
    days: int = Query(1, ge=1, le=16)
):
    begin, end = time_range(start, days)

    pipeline = [
        {
            "$match": {
                "version_modele": MODEL,
                "heure": {
                    "$gte": begin,
                    "$lt": end
                }
            }
        },
        {
            "$group": {
                "_id": "$zone_id",
                "observed": {"$sum": "$observe"},
                "predicted": {"$sum": "$prevu"},
                "hours": {"$sum": 1},
                "mae": {
                    "$avg": {
                        "$abs": {
                            "$subtract": [
                                "$observe",
                                "$prevu"
                            ]
                        }
                    }
                }
            }
        },
        {"$sort": {"observed": -1}}
    ]

    try:
        rows = list(collection.aggregate(pipeline))
    except PyMongoError as exc:
        mongo_error(exc)

    lookup = {
        z["zone_id"]: z for z in load_zones()
    }

    result = []

    for row in rows:
        zid = row["_id"]

        result.append({
            "zone_id": zid,
            "zone": lookup.get(zid, {}).get("zone", ""),
            "borough": lookup.get(zid, {}).get("borough", ""),
            "observed": row["observed"],
            "predicted": round(row["predicted"], 2),
            "hours": row["hours"],
            "mae": round(row["mae"], 4)
        })

    return {
        "start": str(start),
        "days": days,
        "zones": result,
        "total_observed": sum(r["observed"] for r in result)
    }


# ==========================================
# MODEL PERFORMANCE
# ==========================================

@app.get("/api/models")
def models():
    report = read_json("10_comparaison_panne.json")
    normal = report["execution_normale"]

    rf = normal["mae_test_rf"]
    avg = normal["mae_test_naive_moy"]
    lag = normal["mae_test_naive_24h"]

    return {
        "models": [
            {"name": "Random Forest", "mae": rf},
            {"name": "Historical Average", "mae": avg},
            {"name": "Previous Day", "mae": lag}
        ],
        "gain_vs_average_pct": round(
            100 * (avg - rf) / avg, 2
        ),
        "gain_vs_previous_day_pct": round(
            100 * (lag - rf) / lag, 2
        ),
        "train": normal["train"],
        "validation": normal["validation"],
        "test": normal["test"],
        "validation_mae": normal["mae_validation"],
        "hyperparameters": normal["hyperparametres"],
        "features": normal["features"],
        "fit_seconds": normal["duree_fit_s"]
    }


# ==========================================
# BIG DATA PERFORMANCE
# ==========================================

@app.get("/api/benchmarks")
def benchmarks():
    return {
        "performance": read_csv("08_performances.csv"),
        "storage": read_csv("08_stockage.csv"),
        "methodology": {
            "trials": 3,
            "reference": "median",
            "physical_machines": 1,
            "system_cache_purged": False
        }
    }


# ==========================================
# RELIABILITY LAB
# ==========================================

@app.get("/api/reliability")
def reliability():
    return {
        "quality": read_json("11_controles_qualite.json"),
        "idempotence": read_json("09_idempotence.json"),
        "fault_tolerance": read_json("10_comparaison_panne.json"),
        "automation_demo": read_json("11_demo.json"),
        "automation_validation": read_json(
            "11_validation.json"
        )
    }


# ==========================================
# CLUSTER OBSERVATORY
# ==========================================


def spark_health():
    try:
        data = fetch_json(
            "http://localhost:8080/json/"
        )

        workers = [
            {
                "id": w.get("id"),
                "host": w.get("host"),
                "state": w.get("state"),
                "cores": w.get("cores"),
                "cores_used": w.get("coresused"),
                "cores_free": w.get("coresfree"),
                "memory_mb": w.get("memory"),
                "memory_used_mb": w.get("memoryused"),
                "memory_free_mb": w.get("memoryfree")
            }
            for w in data.get("workers", [])
        ]

        alive = sum(
            w["state"] == "ALIVE"
            for w in workers
        )

        completed = data.get("completedapps", [])
        active = data.get("activeapps", [])

        applications = [
            {
                "id": a.get("id"),
                "name": a.get("name"),
                "state": a.get("state"),
                "cores": a.get("cores"),
                "duration_seconds": round(
                    (a.get("duration") or 0) / 1000, 2
                )
            }
            for a in completed
        ]

        return {
            "status": (
                "healthy"
                if alive == 2
                and data.get("status") == "ALIVE"
                else "degraded"
            ),
            "master": data.get("url"),
            "master_state": data.get("status"),
            "alive_workers": alive,
            "expected_workers": 2,
            "total_cores": data.get("cores"),
            "used_cores": data.get("coresused"),
            "total_memory_mb": data.get("memory"),
            "used_memory_mb": data.get("memoryused"),
            "active_applications": len(active),
            "completed_applications": len(completed),
            "workers": workers,
            "applications": applications
        }

    except Exception as exc:
        print("Spark monitoring error:", repr(exc))

        return {
            "status": "unavailable",
            "error": str(exc)
        }


def hdfs_health():
    try:
        url = (
            "http://127.0.0.1:9870/jmx"
            "?qry=Hadoop:service=NameNode,name=NameNodeInfo"
        )

        data = fetch_json(url)["beans"][0]

        live = data.get("LiveNodes", "{}")
        dead = data.get("DeadNodes", "{}")

        if isinstance(live, str):
            live = json.loads(live)

        if isinstance(dead, str):
            dead = json.loads(dead)

        nodes = []

        for name, info in live.items():
            nodes.append({
                "name": name,
                "status": info.get("adminState"),
                "blocks": info.get("numBlocks", 0),
                "used_bytes": info.get("usedSpace", 0),
                "last_contact": info.get("lastContact")
            })

        missing = data.get("NumberOfMissingBlocks", 0)

        return {
            "status": (
                "healthy"
                if len(live) == 3 and missing == 0
                else "degraded"
            ),
            "version": data.get("SoftwareVersion"),
            "live_datanodes": len(live),
            "dead_datanodes": len(dead),
            "expected_datanodes": 3,
            "total_blocks": data.get("TotalBlocks"),
            "missing_blocks": missing,
            "replicated_block_copies": sum(
                n["blocks"] for n in nodes
            ),
            "capacity_bytes": data.get("Total"),
            "used_bytes": data.get("Used"),
            "remaining_bytes": data.get("Free"),
            "nodes": nodes
        }

    except Exception as exc:
        print("HDFS monitoring error:", repr(exc))

        return {
            "status": "unavailable",
            "error": str(exc)
        }

def mongo_health():
    try:
        client.admin.command("ping")
        shards = client.admin.command("listShards")["shards"]

        return {
            "status": "reachable" if len(shards) == 2 else "degraded",
            "router_reachable": True,
            "registered_shards": len(shards),
            "expected_shards": 2,
            "shards": [
                {
                    "id": s["_id"],
                    "host": s["host"]
                }
                for s in shards
            ]
        }

    except Exception:
        return {"status": "unavailable"}


@app.get("/api/cluster")
def cluster():
    with ThreadPoolExecutor(max_workers=3) as executor:
        spark = executor.submit(spark_health)
        hdfs = executor.submit(hdfs_health)
        mongo = executor.submit(mongo_health)

        return {
            "timestamp": datetime.now().isoformat(),
            "spark": spark.result(),
            "hdfs": hdfs.result(),
            "mongodb": mongo.result()
        }
