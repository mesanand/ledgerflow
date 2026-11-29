"""Capture dashboard screenshots for the README (uses the locally installed Edge/Chrome).

streamlit run dashboard/app.py &   # then:
python scripts/capture_screenshots.py --channel msedge
"""

from __future__ import annotations

import argparse
from pathlib import Path

from playwright.sync_api import sync_playwright

VIEWS = ("spending", "anomalies", "recurring", "quality")
OUT = Path(__file__).resolve().parents[1] / "docs" / "img"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://localhost:8501")
    ap.add_argument("--channel", default="msedge", help="msedge | chrome | chromium")
    ap.add_argument("--dbt-lineage", action="store_true", help="only capture the dbt docs DAG")
    args = ap.parse_args()
    if args.dbt_lineage:
        OUT.mkdir(parents=True, exist_ok=True)
        capture_dbt_lineage(args.channel)
        return
    OUT.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch(channel=None if args.channel == "chromium" else args.channel)
        page = browser.new_page(viewport={"width": 1440, "height": 1100}, device_scale_factor=1)
        for view in VIEWS:
            page.goto(f"{args.url}/?view={view}", wait_until="networkidle")
            page.wait_for_selector("[data-testid='stMetricValue']", timeout=60_000)
            # Let Streamlit finish its script run and Plotly draw.
            page.wait_for_function(
                "!document.querySelector('[data-testid=\"stStatusWidget\"]')", timeout=60_000
            )
            page.wait_for_timeout(2500)
            page.screenshot(path=str(OUT / f"dashboard_{view}.png"), full_page=True)
            print("saved", view)
        browser.close()


def capture_dbt_lineage(channel: str = "msedge") -> None:
    """Screenshot the dbt docs lineage graph from the static docs build (dbt docs generate --static)."""
    docs = Path(__file__).resolve().parents[1] / "dbt" / "target" / "static_index.html"
    with sync_playwright() as p:
        browser = p.chromium.launch(channel=channel)
        page = browser.new_page(viewport={"width": 1600, "height": 900})
        page.goto(
            docs.as_uri() + "#!/model/model.ledgerflow.fct_transactions?g_v=1",
            wait_until="domcontentloaded",
            timeout=90_000,
        )
        page.wait_for_timeout(10_000)
        page.screenshot(path=str(OUT / "dbt_lineage.png"))
        browser.close()


if __name__ == "__main__":
    main()
