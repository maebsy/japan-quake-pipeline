"""Chart of earthquakes per JST day from the agg_daily_activity mart (light and dark PNG).

usage: uv run --group viz python scripts/plot_daily.py [DATA_DIR] [OUT_DIR]
"""

from __future__ import annotations

import sys
from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402

THEMES = {
    "light": {
        "surface": "#fcfcfb",
        "bar": "#2a78d6",
        "ink": "#0b0b0b",
        "muted": "#52514e",
        "grid": "#e4e3df",
    },
    "dark": {
        "surface": "#1a1a19",
        "bar": "#3987e5",
        "ink": "#f0efec",
        "muted": "#c3c2b7",
        "grid": "#383835",
    },
}


def load(data_dir: Path):
    mart = (data_dir / "marts" / "agg_daily_activity.parquet").resolve().as_posix()
    rows = duckdb.sql(
        f"""
        SELECT event_date_jst, n_events, max_magnitude
        FROM read_parquet('{mart}')
        WHERE is_complete_day
        ORDER BY event_date_jst
        """
    ).fetchall()
    if not rows:
        raise SystemExit(f"no complete days in {mart}")
    return rows


def plot(rows, theme: dict, target: Path) -> None:
    days = [r[0] for r in rows]
    counts = [r[1] for r in rows]
    fig, ax = plt.subplots(figsize=(10, 3.6), dpi=150)
    fig.patch.set_facecolor(theme["surface"])
    ax.set_facecolor(theme["surface"])
    ax.bar(days, counts, width=0.8, color=theme["bar"], linewidth=0)

    # Label only two days: the busiest one and the one with the largest earthquake.
    busiest = min(rows, key=lambda r: (-r[1], r[0]))
    strongest = min((r for r in rows if r[2] is not None), key=lambda r: (-r[2], r[0]))
    day, count, max_mag = busiest
    ax.annotate(
        f"{day:%b} {day.day}: {count} events (max M{max_mag:.1f})",
        xy=(day, count),
        xytext=(-8, 0),
        textcoords="offset points",
        ha="right",
        va="center",
        fontsize=8.5,
        color=theme["ink"],
    )
    if strongest != busiest:
        # Lifted above the bars with a leader line: the strongest day can be a quiet one.
        day, count, max_mag = strongest
        ax.annotate(
            f"{day:%b} {day.day}: largest earthquake, M{max_mag:.1f} ({count} events that day)",
            xy=(day, count),
            xytext=(day, max(counts) * 0.72),
            ha="right",
            va="bottom",
            fontsize=8.5,
            color=theme["ink"],
            # relpos (1, 0): start the leader at the label's bottom-right corner, which sits
            # straight above the bar, so the line is vertical and crosses no other bars.
            arrowprops={
                "arrowstyle": "-",
                "color": theme["muted"],
                "linewidth": 0.8,
                "relpos": (1, 0),
                "shrinkA": 0,
                "shrinkB": 2,
            },
        )

    ax.set_title(
        f"Earthquakes per day around Japan, {days[0]:%Y-%m-%d} to {days[-1]:%Y-%m-%d} (JST)",
        loc="left",
        fontsize=11,
        color=theme["ink"],
        pad=18,
    )
    ax.text(
        0,
        1.015,
        "USGS catalog, lat 24-46 / lon 122-150; complete JST days only. "
        "Source: USGS (public domain).",
        transform=ax.transAxes,
        fontsize=8,
        color=theme["muted"],
        va="bottom",
    )
    ax.xaxis.set_major_locator(mdates.MonthLocator())
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%b"))
    ax.set_ylabel("events", color=theme["muted"], fontsize=9)
    ax.tick_params(colors=theme["muted"], labelsize=8.5, length=0)
    ax.grid(axis="y", color=theme["grid"], linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(theme["grid"])
    ax.set_xlim(days[0], days[-1])
    ax.margins(x=0.005)
    fig.tight_layout()
    target.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(target, facecolor=theme["surface"], metadata={"Software": None})
    plt.close(fig)


def main() -> None:
    data_dir = Path(sys.argv[1] if len(sys.argv) > 1 else "data")
    out_dir = Path(sys.argv[2] if len(sys.argv) > 2 else "docs/img")
    rows = load(data_dir)
    for name, theme in THEMES.items():
        target = out_dir / f"daily-activity-{name}.png"
        plot(rows, theme, target)
        print(f"wrote {target}")


if __name__ == "__main__":
    main()
