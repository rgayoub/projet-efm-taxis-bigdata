import csv
import datetime as dt
import os
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlparse
from pymongo import MongoClient

MONGO_URI = "mongodb://localhost:27017"
CHEMIN_ZONES = os.path.join(os.path.dirname(__file__), "..", "donnees", "taxi_zone_lookup.csv")

client = MongoClient(MONGO_URI)
col = client.projet.previsions_taxis

ZONES = {}
if os.path.exists(CHEMIN_ZONES):
    with open(CHEMIN_ZONES, encoding="utf-8") as f:
        for row in csv.DictReader(f):
            zid = int(row["LocationID"])
            if 1 <= zid <= 263:
                ZONES[zid] = f"{zid} · {row['Zone']} ({row['Borough']})"

ZONES_CLES = [
    (79, "East Village (Meilleur gain)"),
    (249, "West Village"),
    (234, "Union Sq"),
    (132, "JFK Airport (Cas difficile)"),
    (186, "Penn Station"),
]

def generer_svg(heures, obs, prev):
    w, h, pad_l, pad_r, pad_t, pad_b = 920, 340, 56, 24, 34, 46
    pw, ph = w - pad_l - pad_r, h - pad_t - pad_b
    vmax = max(max(obs, default=1), max(prev, default=1), 1) * 1.15
    n = max(len(heures), 2)

    def coord(i, val):
        x = pad_l + (i / (n - 1)) * pw
        y = pad_t + ph - (val / vmax) * ph
        return x, y

    pts_obs = " ".join(f"{coord(i, v)[0]:.1f},{coord(i, v)[1]:.1f}" for i, v in enumerate(obs))
    pts_prev = " ".join(f"{coord(i, v)[0]:.1f},{coord(i, v)[1]:.1f}" for i, v in enumerate(prev))
    base_y = pad_t + ph
    area_obs = f"{pad_l},{base_y} " + pts_obs + f" {pad_l + pw},{base_y}"

    grille = ""
    for k in range(5):
        val = vmax * k / 4
        y = pad_t + ph - (k / 4) * ph
        grille += f'<line x1="{pad_l}" y1="{y:.1f}" x2="{w-pad_r}" y2="{y:.1f}" stroke="#1e293b" stroke-width="1" />'
        grille += f'<text x="{pad_l-10}" y="{y+4:.1f}" text-anchor="end" font-size="11" fill="#94a3b8">{val:.0f}</text>'

    labels_x = ""
    pas = max(1, len(heures) // 8)
    for i in range(0, len(heures), pas):
        x, _ = coord(i, 0)
        lbl = heures[i].strftime("%d/%m %Hh")
        labels_x += f'<text x="{x:.1f}" y="{h-14}" text-anchor="middle" font-size="11" fill="#94a3b8">{lbl}</text>'

    points_svg = ""
    for i, (o, p) in enumerate(zip(obs, prev)):
        xo, yo = coord(i, o)
        xp, yp = coord(i, p)
        points_svg += f'<circle cx="{xo:.1f}" cy="{yo:.1f}" r="2.8" fill="#38bdf8" />'
        points_svg += f'<circle cx="{xp:.1f}" cy="{yp:.1f}" r="2.8" fill="#fbbf24" />'

    return f"""
    <svg viewBox="0 0 {w} {h}" style="width:100%;display:block;background:#0f172a;border-radius:12px;">
      <defs>
        <linearGradient id="gObs" x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stop-color="#38bdf8" stop-opacity="0.28"/>
          <stop offset="100%" stop-color="#38bdf8" stop-opacity="0.01"/>
        </linearGradient>
      </defs>
      {grille}
      {labels_x}
      <polygon fill="url(#gObs)" points="{area_obs}" />
      <polyline fill="none" stroke="#38bdf8" stroke-width="2.6" points="{pts_obs}" />
      <polyline fill="none" stroke="#fbbf24" stroke-width="2.4" stroke-dasharray="6,4" points="{pts_prev}" />
      {points_svg}
      <circle cx="{pad_l+8}" cy="14" r="5" fill="#38bdf8"/><text x="{pad_l+20}" y="18" font-size="12" fill="#e2e8f0">Demande réelle observée</text>
      <circle cx="{pad_l+205}" cy="14" r="5" fill="#fbbf24"/><text x="{pad_l+217}" y="18" font-size="12" fill="#e2e8f0">Prévision Spark MLlib (RandomForest)</text>
    </svg>
    """

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/favicon.ico":
            self.send_response(204)
            self.end_headers()
            return

        q = parse_qs(urlparse(self.path).query)
        zone_id = int(q.get("zone", ["79"])[0])
        date_str = q.get("date", ["2024-03-18"])[0]
        nb_jours = int(q.get("jours", ["2"])[0])

        t0 = dt.datetime.strptime(date_str, "%Y-%m-%d")
        t1 = t0 + dt.timedelta(days=nb_jours)

        ts_start = time.perf_counter()
        docs = list(col.find({"zone_id": zone_id, "heure": {"$gte": t0, "$lt": t1}}).sort("heure", 1))
        latence_ms = (time.perf_counter() - ts_start) * 1000.0

        heures = [d["heure"] for d in docs]
        obs = [d["observe"] for d in docs]
        prev = [d["prevu"] for d in docs]
        mae = sum(abs(o - p) for o, p in zip(obs, prev)) / len(docs) if docs else 0.0
        tot_obs, tot_prev = sum(obs), sum(prev)

        options_zones = "\n".join(
            f'<option value="{zid}" {"selected" if zid == zone_id else ""}>{label}</option>'
            for zid, label in sorted(ZONES.items())
        )
        raccourcis = "".join(
            f'<a class="pill {"active" if zid == zone_id else ""}" href="/?zone={zid}&date={date_str}&jours={nb_jours}">{lbl}</a>'
            for zid, lbl in ZONES_CLES
        )
        lignes_table = "\n".join(
            f"""<tr>
                <td>{d['heure'].strftime('%d/%m/%Y %H:00')}</td>
                <td><strong>{d['observe']}</strong></td>
                <td>{d['prevu']:.1f}</td>
                <td><span class="badge {'ok' if abs(d['observe']-d['prevu']) <= 15 else 'warn'}">{abs(d['observe']-d['prevu']):.1f}</span></td>
            </tr>"""
            for d in docs[:24]
        )

        nom_zone = ZONES.get(zone_id, f"Zone {zone_id}")
        html = f"""<!doctype html><html lang="fr"><head><meta charset="utf-8">
        <title>NYC Taxi Demand · Cluster Monitor</title>
        <style>
          * {{ box-sizing:border-box; }}
          body {{ font-family:'Segoe UI',system-ui,sans-serif; background:#020617; color:#e2e8f0; margin:0; padding:28px 20px; }}
          .wrap {{ max-width:1040px; margin:auto; }}
          .top {{ display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:12px; margin-bottom:18px; }}
          .title h1 {{ margin:0; font-size:22px; font-weight:700; color:#f8fafc; }}
          .title p {{ margin:4px 0 0; font-size:13px; color:#94a3b8; }}
          .status {{ display:flex; gap:8px; flex-wrap:wrap; }}
          .tag {{ background:#0f172a; border:1px solid #1e293b; padding:6px 12px; border-radius:999px; font-size:12px; color:#38bdf8; }}
          .panel {{ background:#0f172a; border:1px solid #1e293b; border-radius:12px; padding:16px; margin-bottom:16px; }}
          form {{ display:flex; gap:10px; flex-wrap:wrap; align-items:center; }}
          select, input {{ background:#020617; color:#f8fafc; border:1px solid #334155; padding:9px 12px; border-radius:8px; font-size:13px; }}
          button {{ background:#2563eb; color:#fff; border:none; padding:9px 18px; border-radius:8px; font-weight:600; cursor:pointer; }}
          button:hover {{ background:#1d4ed8; }}
          .pills {{ display:flex; gap:8px; flex-wrap:wrap; margin-top:12px; }}
          .pill {{ text-decoration:none; font-size:12px; color:#cbd5e1; background:#1e293b; padding:5px 11px; border-radius:999px; }}
          .pill.active, .pill:hover {{ background:#2563eb; color:#fff; }}
          .kpis {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(200px,1fr)); gap:12px; margin-bottom:16px; }}
          .kpi {{ background:#0f172a; border:1px solid #1e293b; border-radius:12px; padding:15px; }}
          .kpi small {{ color:#94a3b8; font-size:12px; display:block; margin-bottom:4px; }}
          .kpi strong {{ font-size:22px; color:#f8fafc; }}
          .kpi span {{ font-size:12px; color:#38bdf8; }}
          table {{ width:100%; border-collapse:collapse; font-size:13px; }}
          th {{ text-align:left; color:#94a3b8; font-weight:600; padding:10px 12px; border-bottom:1px solid #1e293b; }}
          td {{ padding:9px 12px; border-bottom:1px solid #1e293b; }}
          .badge {{ padding:3px 8px; border-radius:6px; font-weight:600; font-size:12px; }}
          .badge.ok {{ background:#064e3b; color:#34d399; }}
          .badge.warn {{ background:#451a03; color:#fbbf24; }}
        </style></head><body><div class="wrap">
        <div class="top">
          <div class="title">
            <h1>NYC Yellow Taxi · Prévision horaire de la demande</h1>
            <p>Pipeline HDFS → Spark MLlib (2 workers) → MongoDB Shardé (2 shards)</p>
          </div>
          <div class="status">
            <span class="tag">MongoDB · Index (zone_id, heure)</span>
            <span class="tag">Modèle · RandomForest v1</span>
          </div>
        </div>
        <div class="panel">
          <form method="get">
            <select name="zone" style="flex:1;min-width:260px;">{options_zones}</select>
            <input type="date" name="date" value="{date_str}" min="2024-03-16" max="2024-03-31">
            <select name="jours">
              <option value="1" {"selected" if nb_jours==1 else ""}>24 heures</option>
              <option value="2" {"selected" if nb_jours==2 else ""}>48 heures</option>
              <option value="4" {"selected" if nb_jours==4 else ""}>96 heures</option>
            </select>
            <button type="submit">Interroger MongoDB</button>
          </form>
          <div class="pills">{raccourcis}</div>
        </div>
        <div class="kpis">
          <div class="kpi"><small>Zone analysée</small><strong>#{zone_id}</strong><span>{nom_zone}</span></div>
          <div class="kpi"><small>Latence MongoDB (IXSCAN)</small><strong>{latence_ms:.2f} ms</strong><span>Requête sur cluster shardé</span></div>
          <div class="kpi"><small>MAE sur la fenêtre</small><strong>{mae:.2f} taxis/h</strong><span>Erreur absolue moyenne</span></div>
          <div class="kpi"><small>Volume total ({len(docs)} h)</small><strong>{tot_obs:,} réels</strong><span>{tot_prev:,.0f} prévus</span></div>
        </div>
        <div class="panel" style="padding:12px;">{generer_svg(heures, obs, prev)}</div>
        <div class="panel">
          <h3 style="margin:0 0 10px;font-size:15px;">Détail horaire (24 premières heures)</h3>
          <table><tr><th>Heure cible</th><th>Départs observés</th><th>Prévision MLlib</th><th>Écart absolu</th></tr>{lignes_table}</table>
        </div>
        </div></body></html>"""

        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.end_headers()
        self.wfile.write(html.encode("utf-8"))

if __name__ == "__main__":
    print("Dashboard lancé sur http://localhost:8500 (Ctrl+C pour arrêter)")
    HTTPServer(("127.0.0.1", 8500), Handler).serve_forever()