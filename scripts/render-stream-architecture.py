"""Render the BankStream local streaming architecture as a static SVG."""
from html import escape
from pathlib import Path

parts = ['''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1200 790" role="img" aria-labelledby="title desc">
<title id="title">BankStream live risk architecture</title>
<desc id="desc">Kafka feeds Spark and a risk worker. The worker stores scores in SQLite. FastAPI serves scores and drift to the dashboard. Airflow, Trino, and MLflow support the lakehouse and training.</desc>
<defs><linearGradient id="bg" x2="0" y2="1"><stop stop-color="#f8fbff"/><stop offset="1" stop-color="#eef3fb"/></linearGradient>
<marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M0 0L10 5L0 10Z" fill="#536b86"/></marker>
<marker id="control" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M0 0L10 5L0 10Z" fill="#8a76b5"/></marker></defs>
<style>.title{font:700 34px Arial,sans-serif;fill:#15243a}.sub{font:16px Arial,sans-serif;fill:#52657c}.section{font:700 14px Arial,sans-serif;letter-spacing:1.4px;fill:#3d5876}.label{font:700 20px Arial,sans-serif;fill:#15243a}.detail{font:14px Arial,sans-serif;fill:#43566e}.edge{fill:none;stroke:#536b86;stroke-width:3;stroke-linejoin:round;marker-end:url(#arrow)}.control{fill:none;stroke:#8a76b5;stroke-width:2.5;stroke-dasharray:7 6;stroke-linejoin:round;marker-end:url(#control)}</style>
<rect width="1200" height="790" rx="25" fill="url(#bg)"/>
<text x="50" y="55" class="title">BankStream AI · Live risk</text>
<text x="50" y="83" class="sub">Local Docker Compose architecture · synthetic transactions</text>
<rect x="42" y="286" width="350" height="420" rx="22" fill="#e3edf8" stroke="#bfd0e3"/>
<rect x="806" y="286" width="350" height="420" rx="22" fill="#eae5f6" stroke="#cdc1e6"/>
<text x="65" y="313" class="section">LAKEHOUSE</text>
<text x="830" y="313" class="section">LIVE SCORING</text>''']

def edge(path, control=False):
    parts.append(f'<path d="{path}" class="{"control" if control else "edge"}"/>')

def node(x, y, w, title, detail, fill, stroke):
    parts.append(f'<rect x="{x}" y="{y}" width="{w}" height="65" rx="13" fill="{fill}" stroke="{stroke}" stroke-width="2"/>'
                 f'<text x="{x+w/2}" y="{y+26}" text-anchor="middle" class="label">{escape(title)}</text>'
                 f'<text x="{x+w/2}" y="{y+48}" text-anchor="middle" class="detail">{escape(detail)}</text>')

edge("M600 157 V184")
edge("M440 218 H216 V331")
edge("M760 218 H980 V331")
edge("M216 396 V421")
edge("M216 486 V511")
edge("M216 576 V601")
edge("M980 396 V421")
edge("M980 486 V511")
edge("M980 576 V601")
edge("M448 420 H400 V453 H351", True)
edge("M351 543 H448", True)
edge("M752 543 H777 V363 H842", True)
node(440, 92, 320, "Transaction generator", "Synthetic events", "#e2edf7", "#7097b7")
node(440, 184, 320, "Apache Kafka", "transactions topic", "#faecd5", "#cb9445")
node(81, 331, 270, "Spark streaming", "Validate → Bronze", "#f9edda", "#c8934a")
node(81, 421, 270, "MinIO + Iceberg", "Bronze · Silver · Gold", "#dfeee6", "#63a080")
node(81, 511, 270, "Trino", "SQL over curated tables", "#e2edf7", "#7097b7")
node(81, 601, 270, "Superset", "Analytics dashboards", "#dfeee6", "#63a080")
node(448, 388, 304, "Airflow", "Schedules Spark batch", "#e2edf7", "#7097b7")
node(448, 511, 304, "ML training + MLflow", "Tracked model artifact", "#eae5f6", "#9e8ac7")
node(845, 331, 270, "Risk worker", "History features + model", "#eae5f6", "#9e8ac7")
node(845, 421, 270, "SQLite", "Durable scores + heartbeat", "#dfeee6", "#63a080")
node(845, 511, 270, "FastAPI", "Scores + drift endpoints", "#eae5f6", "#9e8ac7")
node(845, 601, 270, "Risk console", "Live scores · PSI warnings", "#e2edf7", "#7097b7")
parts.append('<text x="50" y="752" class="sub">Solid arrows · data flow</text><text x="340" y="752" class="sub">Dashed arrows · orchestration / model dependencies</text></svg>')
path = Path(__file__).resolve().parents[1] / "docs/images/live-risk-architecture.svg"
path.write_text("\n".join(parts))
