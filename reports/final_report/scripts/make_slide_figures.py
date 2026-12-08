#!/usr/bin/env python3
"""Write every report graph as separate, slide-sized panels, for presentations.

Each panel of the report's figures becomes its own file in figures/separate/, as a vector
PDF and a 300 dpi PNG, with larger fonts and marks and its own title, axis labels and
legend. The drawing code is shared with make_report_assets.py (the draw_* functions), so
the panels show exactly the report's data. Run with the same Python:

    ..\\..\\ai_workflows\\.venv\\Scripts\\python scripts\\make_slide_figures.py

Writes only figures/separate/; tables and numbers.tex are left untouched.
"""
from __future__ import annotations

import matplotlib.pyplot as plt
import pandas as pd

import make_report_assets as r

SEPARATE = r.FIGURES / "separate"
SIZE = (6.4, 3.6)  # inches, 16:9
K = 1.6            # scale of markers, line widths and annotation fonts


def slide_style():
    r.setup_style()
    plt.rcParams.update({
        "font.size": 11, "axes.titlesize": 12, "axes.labelsize": 11,
        "xtick.labelsize": 10, "ytick.labelsize": 10, "legend.fontsize": 9.5,
        "grid.linewidth": 0.7, "axes.linewidth": 0.9, "lines.linewidth": 1.6,
    })


def save(fig, name: str):
    for ext, kw in (("pdf", {}), ("png", {"dpi": 300})):
        fig.savefig(SEPARATE / f"{name}.{ext}", **kw)
    plt.close(fig)
    print("wrote", name)


def main():
    SEPARATE.mkdir(parents=True, exist_ok=True)
    slide_style()
    camp = r.load_runs(r.DATA / "campaign" / "runs.csv")
    t1cache = pd.read_csv(r.DATA / "campaign" / "t1-cache-comparisons.csv")
    sp = r.speedups(camp, t1cache)
    titles = {"T1": "T1 (within cache strata)", "T2": "T2 (paired rounds)"}

    for topology in ("T1", "T2"):
        fig, ax = plt.subplots(figsize=SIZE)
        r.draw_violins(ax, camp, topology, k=K)
        ax.set_title(f"{topology}: makespan distribution, all worker counts and policies")
        fig.tight_layout(pad=0.4)
        save(fig, f"violins_{topology}")

        fig, ax = plt.subplots(figsize=SIZE)
        r.draw_scalability(ax, sp, topology, k=K)
        ax.set_title(f"{titles[topology]}: speedup vs sequential, 95% CIs")
        handles, labels = ax.get_legend_handles_labels()
        fig.legend(handles, labels, ncol=3, frameon=False, loc="lower center", handlelength=2.4)
        fig.tight_layout(pad=0.4, rect=(0, 0.14, 1, 1))
        save(fig, f"scalability_{topology}")

        fig, ax = plt.subplots(figsize=SIZE)
        r.draw_cpu_box(ax, camp, topology, k=K)
        ax.set_title(f"{topology}: when the lexical analysis completes, at $c$=4")
        ax.set_ylabel("lexical analysis done after (s, log)")
        fig.tight_layout(pad=0.4)
        save(fig, f"cpu_box_{topology}")

    series = r.throughput_series(camp)
    for kind, title in (("relative", "Workflow output throughput vs concurrent streams"),
                        ("per_stream", "Generation rate of each stream")):
        fig, ax = plt.subplots(figsize=SIZE)
        r.draw_throughput(ax, series, kind, k=K)
        ax.set_title(title)
        if kind == "relative":
            ax.set_ylabel("output tokens/s (relative to 1 stream)", fontsize=10)
        ax.legend(frameon=False, loc="upper left" if kind == "relative" else "lower left", ncol=2)
        fig.tight_layout(pad=0.4)
        save(fig, f"throughput_{kind}")


if __name__ == "__main__":
    main()
