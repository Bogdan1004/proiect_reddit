"""
Scenariul A - vizualizarea rezultatelor interogărilor Hive (results/scenario_a/*.csv).

Produce graficele a1-a7 și key_findings.json (cifrele citate în README).
Rulează în containerul spark-master (are pandas + matplotlib):
    docker compose exec spark-master python3 /opt/project/o3_scenariu_a/plots.py     (sau: make scenario-a)
"""
import json
import os

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.colors import TwoSlopeNorm
from matplotlib.ticker import FuncFormatter, PercentFormatter

import plot_style as ps

DIR = "/opt/project/results/scenario_a"
DAYS = ["Lu", "Ma", "Mi", "Jo", "Vi", "Sâ", "Du"]
thousands = FuncFormatter(lambda v, _: f"{v:,.0f}".replace(",", "."))


def load(name):
    return pd.read_csv(os.path.join(DIR, name + ".csv"))


def out(name):
    return os.path.join(DIR, name + ".png")


# ----------------------------------------------------------------------------- A1
def plot_years(findings):
    df = load("q01_evolutie_ani")
    fig, axes = plt.subplots(1, 3, figsize=(13, 3.6))
    axes[0].bar(df.year, df.n_posts, color=ps.SERIES[0], width=0.6)
    axes[0].set_yscale("log")
    axes[0].yaxis.set_major_formatter(thousands)
    axes[0].set_title("Postări de top pe an (scară log)")
    axes[1].plot(df.year, df.median_score, color=ps.SERIES[0], marker="o", markersize=6)
    axes[1].set_title("Scorul median")
    axes[1].set_ylim(bottom=0)
    axes[2].plot(df.year, df.pct_self, color=ps.SERIES[0], marker="o", markersize=6)
    axes[2].yaxis.set_major_formatter(PercentFormatter(decimals=0))
    axes[2].set_title("Postări de tip text (self)")
    axes[2].set_ylim(bottom=0)
    for ax in axes:
        ax.set_xticks(df.year)
        ax.tick_params(axis="x", labelrotation=45)
    fig.suptitle("Evoluția postărilor de top 2006-2013", x=0.01, ha="left", fontsize=12)
    fig.tight_layout()
    ps.save(fig, out("a1_evolutie_ani"))
    recent = df[df.year >= 2012].n_posts.sum() / df.n_posts.sum()
    findings["share_posts_2012_2013_pct"] = round(100 * recent, 1)
    by_year = df.set_index("year").median_score
    findings["median_score_2008_vs_2013"] = [int(by_year[2008]), int(by_year[2013])]


# ----------------------------------------------------------------------------- A2
def plot_day_hour(findings):
    df = load("q02_zi_ora")
    share = df.pivot(index="day_of_week", columns="hour_utc", values="n_posts")
    share = 100 * share / share.values.sum()
    rank = df.pivot(index="day_of_week", columns="hour_utc", values="avg_rank_pct")

    fig, axes = plt.subplots(2, 1, figsize=(12, 6.2))
    im0 = axes[0].imshow(share.values, cmap=ps.SEQUENTIAL, aspect="auto")
    axes[0].set_title("Câte postări de top s-au publicat în fiecare oră (% din total)")
    fig.colorbar(im0, ax=axes[0], format=PercentFormatter(decimals=1), pad=0.01)

    dev = float(np.nanmax(np.abs(rank.values - 0.5)))
    im1 = axes[1].imshow(rank.values, cmap=ps.DIVERGING, aspect="auto",
                         norm=TwoSlopeNorm(vcenter=0.5, vmin=0.5 - dev, vmax=0.5 + dev))
    axes[1].set_title("Clasarea medie în subreddit (0.5 = media; albastru = mai sus, roșu = mai jos)")
    fig.colorbar(im1, ax=axes[1], pad=0.01)
    for ax in axes:
        ax.set_yticks(range(7), DAYS)
        ax.set_xticks(range(24), [f"{h:02d}" for h in range(24)])
        ax.set_xlabel("Ora publicării (UTC)")
        ax.grid(False)
    fig.tight_layout()
    ps.save(fig, out("a2_zi_ora"))

    big = df[df.n_posts >= 2000]
    best, worst = big.loc[big.avg_rank_pct.idxmax()], big.loc[big.avg_rank_pct.idxmin()]
    hourly = df.groupby("hour_utc").n_posts.sum()
    findings["peak_posting_hour_utc"] = int(hourly.idxmax())
    findings["quietest_posting_hour_utc"] = int(hourly.idxmin())
    findings["best_slot"] = {"day": DAYS[int(best.day_of_week) - 1], "hour_utc": int(best.hour_utc),
                             "avg_rank_pct": float(best.avg_rank_pct)}
    findings["worst_slot"] = {"day": DAYS[int(worst.day_of_week) - 1], "hour_utc": int(worst.hour_utc),
                              "avg_rank_pct": float(worst.avg_rank_pct)}


# ----------------------------------------------------------------------------- A3
def plot_post_type(findings):
    df = load("q03_tip_postare")
    types = ["link", "text (self)"]
    fig, axes = plt.subplots(1, 2, figsize=(11, 3.8))
    width = 0.36
    x = np.arange(len(types))
    for i, content in enumerate(["SFW", "NSFW"]):
        sub = df[df.content == content].set_index("post_type").reindex(types)
        for ax, col, fmt in [(axes[0], "median_score", "%.0f"), (axes[1], "comments_per_point", "%.2f")]:
            bars = ax.bar(x + (i - 0.5) * width, sub[col], width=width - 0.03, color=ps.SERIES[i], label=content)
            ax.bar_label(bars, fmt=fmt, padding=2, fontsize=9)
    axes[0].set_title("Scorul median")
    axes[1].set_title("Comentarii la fiecare punct de scor")
    for ax in axes:
        ax.set_xticks(x, ["link (imagine, video, articol)", "text (self)"])
        ax.grid(axis="x", visible=False)
        ax.margins(y=0.15)
    axes[0].legend(loc="upper right")
    fig.suptitle("Link-urile adună voturi, postările text adună discuții", x=0.01, ha="left", fontsize=12)
    fig.tight_layout()
    ps.save(fig, out("a3_tip_postare"))
    sfw = df[df.content == "SFW"].set_index("post_type")
    findings["median_score_link_vs_self"] = [int(sfw.loc["link", "median_score"]), int(sfw.loc["text (self)", "median_score"])]
    findings["comments_per_point_link_vs_self"] = [float(sfw.loc["link", "comments_per_point"]),
                                                   float(sfw.loc["text (self)", "comments_per_point"])]


# ----------------------------------------------------------------------------- A4
def plot_domains(findings):
    df = load("q04_domenii").head(15).iloc[::-1]
    fig, axes = plt.subplots(1, 2, figsize=(12, 5.2), sharey=True)
    bars = axes[0].barh(df.domain_group, df.pct_posts, color=ps.SERIES[0], height=0.65)
    axes[0].bar_label(bars, fmt="%.1f%%", padding=3, fontsize=9)
    axes[0].set_title("Ponderea în postările de top")
    axes[0].xaxis.set_major_formatter(PercentFormatter(decimals=0))
    axes[0].margins(x=0.15)
    dev = df.avg_rank_pct - 0.5
    axes[1].barh(df.domain_group, dev, color=[ps.POSITIVE if d >= 0 else ps.NEGATIVE for d in dev], height=0.65)
    axes[1].axvline(0, color=ps.AXIS, linewidth=1)
    axes[1].set_title("Clasarea medie față de 0.5 (peste / sub medie)")
    axes[1].xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:+.3f}"))
    for ax in axes:
        ax.grid(axis="y", visible=False)
    fig.suptitle("Top 15 surse de conținut", x=0.01, ha="left", fontsize=12)
    fig.tight_layout()
    ps.save(fig, out("a4_domenii"))
    top = load("q04_domenii").head(3)
    findings["top3_sources_pct"] = dict(zip(top.domain_group, top.pct_posts.astype(float)))


# ----------------------------------------------------------------------------- A5
def plot_titles(findings):
    df = load("q05_titlu")
    buckets = sorted(df.title_words_bucket.unique())
    fig, ax = plt.subplots(figsize=(9, 4.2))
    for i, kind in enumerate(["afirmație", "întrebare"]):
        sub = df[df.title_kind == kind].set_index("title_words_bucket").reindex(buckets)
        ax.plot(buckets, sub.pct_top25, color=ps.SERIES[i], marker="o", markersize=6, label=kind)
        ax.annotate(kind, (len(buckets) - 1, sub.pct_top25.iloc[-1]), xytext=(8, 0),
                    textcoords="offset points", va="center", color=ps.INK)
    ax.axhline(25, color=ps.INK2, linewidth=1, linestyle="--")
    ax.annotate("25% = ce s-ar obține la întâmplare", (2.5, 25), xytext=(0, -14), textcoords="offset points",
                color=ps.INK2, fontsize=9, ha="center")
    ax.yaxis.set_major_formatter(PercentFormatter(decimals=0))
    ax.set_xlabel("Numărul de cuvinte din titlu")
    ax.set_title("Ce procent din postări ajung în primele 25% din subreddit-ul lor")
    ax.set_xlim(-0.3, len(buckets) - 0.1)   # seriile sunt etichetate direct la capăt -> fără legendă
    fig.tight_layout()
    ps.save(fig, out("a5_titlu"))
    w = df.assign(top=df.pct_top25 * df.n_posts).groupby("title_kind")[["top", "n_posts"]].sum()
    findings["pct_top25_statement_vs_question"] = [round(float(w.loc["afirmație", "top"] / w.loc["afirmație", "n_posts"]), 1),
                                                   round(float(w.loc["întrebare", "top"] / w.loc["întrebare", "n_posts"]), 1)]


# ----------------------------------------------------------------------------- A6
def plot_subreddits(findings):
    df = load("q06_subreddit")
    df = df[(df.n_posts >= 100) & (df.median_score > 0)]

    fig, ax = plt.subplots(figsize=(9, 5.5))
    sc = ax.scatter(df.subscribers, df.median_score, c=df.self_ratio, cmap=ps.SEQUENTIAL_MARKS, s=14,
                    edgecolors="white", linewidths=0.4, vmin=0, vmax=1)
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.xaxis.set_major_formatter(thousands)
    ax.yaxis.set_major_formatter(thousands)
    ax.set_xlabel("Abonați (august 2013, scară log)")
    ax.set_ylabel("Scorul median al postărilor de top (scară log)")
    cb = fig.colorbar(sc, ax=ax, pad=0.01)
    cb.set_label("Ponderea postărilor text (self)")
    labels = {"funny": (-120, 2), "gaming": (-150, -16), "AskReddit": (-125, -36), "blog": (-95, -56)}
    for _, r in df[df.subreddit.isin(list(labels))].iterrows():
        ax.annotate(r.subreddit, (r.subscribers, r.median_score), xytext=labels[r.subreddit],
                    textcoords="offset points", fontsize=8.5, color=ps.INK,
                    arrowprops={"arrowstyle": "-", "color": ps.INK2, "linewidth": 0.7})
    rho = df[["subscribers", "median_score"]].rank().corr().iloc[0, 1]   # corelația Spearman
    ax.set_title(f"Subreddit-uri mai mari, postări mai populare (Spearman ρ = {rho:.2f})")
    fig.tight_layout()
    ps.save(fig, out("a6_subreddit_marime"))
    findings["spearman_subscribers_vs_median_score"] = round(float(rho), 3)

    big = df[df.n_posts >= 900]
    talk = big.nlargest(12, "comments_per_point").iloc[::-1]
    look = big.nsmallest(12, "comments_per_point").iloc[::-1]
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.8))
    for ax, part, color, title in [(axes[0], talk, ps.SERIES[1], "Cele mai multe comentarii per punct (discuție)"),
                                   (axes[1], look, ps.SERIES[0], "Cele mai puține comentarii per punct (conținut)")]:
        bars = ax.barh(part.subreddit, part.comments_per_point, color=color, height=0.65)
        ax.bar_label(bars, fmt="%.2f" if part is talk else "%.3f", padding=3, fontsize=9)
        ax.set_title(title)
        ax.grid(axis="y", visible=False)
        ax.margins(x=0.18)
    fig.suptitle("Subreddit-uri de discuție vs subreddit-uri de conținut (minim 900 de postări)",
                 x=0.01, ha="left", fontsize=12)
    fig.tight_layout()
    ps.save(fig, out("a6_discutie_vs_continut"))
    findings["most_discussion_subreddits"] = list(talk.subreddit[::-1][:5])
    findings["most_content_subreddits"] = list(look.subreddit[::-1][:5])


# ----------------------------------------------------------------------------- A7
def plot_sources_over_time(findings):
    df = load("q07_surse_in_timp")
    wide = df.pivot(index="year", columns="source", values="n_posts").fillna(0)
    share = 100 * wide.div(wide.sum(axis=1), axis=0)
    order = [c for c in wide.sum().sort_values(ascending=False).index if c != "altele"] + ["altele"]
    share = share[order]
    colors = ps.SERIES[: len(order) - 1] + [ps.OTHER]

    fig, ax = plt.subplots(figsize=(10, 5))
    ax.stackplot(share.index, share.T.values, labels=order, colors=colors, edgecolor="white", linewidth=1.5)
    ax.set_xlim(share.index.min(), share.index.max())
    ax.set_ylim(0, 100)
    ax.yaxis.set_major_formatter(PercentFormatter(decimals=0))
    ax.set_xticks(share.index)
    ax.set_title("Din ce surse provin postările de top, pe an")
    ax.legend(loc="center left", bbox_to_anchor=(1.01, 0.5))
    ax.grid(False)
    fig.tight_layout()
    ps.save(fig, out("a7_surse_in_timp"))
    if "imgur.com" in share:
        findings["imgur_share_pct_2009_vs_2013"] = [round(float(share.loc[2009, "imgur.com"]), 1),
                                                    round(float(share.loc[2013, "imgur.com"]), 1)]


def main():
    ps.apply()
    findings = {}
    for fn in [plot_years, plot_day_hour, plot_post_type, plot_domains, plot_titles, plot_subreddits,
               plot_sources_over_time]:
        fn(findings)
    path = os.path.join(DIR, "key_findings.json")
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(findings, fh, indent=2, ensure_ascii=False)
    print(json.dumps(findings, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
