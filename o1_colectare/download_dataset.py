#!/usr/bin/env python3
"""
O1 (pasul 1) - Achiziția datelor: descarcă setul "Reddit Top 2.5 Million" de pe GitHub.

Sursa: https://github.com/umbrae/reddit-top-2.5-million
       (top 1000 de postări din fiecare din cele mai mari 2500 de subreddit-uri, august 2013)

Ce face scriptul:
  1. află commit-ul curent al depozitului și îl "fixează" -> descărcarea este reproductibilă;
  2. citește lista de fișiere printr-un singur apel GitHub API (nume, dimensiune, hash git);
  3. descarcă în paralel fișierele CSV (ThreadPoolExecutor), cu reîncercări și backoff exponențial;
  4. verifică integritatea fiecărui fișier: hash-ul SHA-1 "git blob" trebuie să fie identic cu cel din API;
  5. este reluabil: fișierele deja descărcate și valide sunt sărite;
  6. transformă manifestul (subreddit + număr de abonați) în subreddits.csv (dimensiune pentru analiză).

Folosește doar biblioteca standard Python -> rulează pe orice mașină, fără pip install.

Exemple:
  python3 o1_colectare/download_dataset.py                 # tot setul (~1.3 GB, 2499 fișiere)
  python3 o1_colectare/download_dataset.py --top 200       # doar cele mai mari 200 subreddit-uri (test rapid)
"""
import argparse
import csv
import gzip
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed

REPO = "umbrae/reddit-top-2.5-million"
API = "https://api.github.com/repos/" + REPO
RAW = "https://raw.githubusercontent.com/" + REPO + "/{ref}/{path}"
USER_AGENT = "tbd-reddit-ingest/1.0 (student project)"


# --------------------------------------------------------------------------- HTTP

def http_get(url, timeout=120):
    """GET simplu; cere conținut comprimat gzip ca să reducă traficul (CSV-urile se comprimă ~4x)."""
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept-Encoding": "gzip"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        data = resp.read()
        if resp.headers.get("Content-Encoding") == "gzip":
            data = gzip.decompress(data)
        return data


def with_retries(fn, attempts=5, base_delay=1.0):
    """Reîncearcă erorile tranzitorii (rețea, 5xx, 429) cu backoff exponențial: 1s, 2s, 4s, 8s."""
    for i in range(attempts):
        try:
            return fn()
        except urllib.error.HTTPError as e:
            if e.code not in (429, 500, 502, 503, 504) or i == attempts - 1:
                raise
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            if i == attempts - 1:
                raise
        time.sleep(base_delay * 2 ** i)


def git_blob_sha1(data):
    """Hash-ul pe care Git îl calculează pentru un fișier: sha1("blob <dimensiune>\\0" + conținut)."""
    h = hashlib.sha1()
    h.update(b"blob %d\0" % len(data))
    h.update(data)
    return h.hexdigest()


# --------------------------------------------------------------------------- etape

def resolve_commit():
    info = json.loads(with_retries(lambda: http_get(API + "/commits/master")))
    return info["sha"]


def list_data_files(commit):
    tree = json.loads(with_retries(lambda: http_get(f"{API}/git/trees/{commit}?recursive=1")))
    if tree.get("truncated"):
        sys.exit("Lista de fișiere de la GitHub este trunchiată; nu pot garanta descărcarea completă.")
    return [
        {"path": t["path"], "name": os.path.basename(t["path"]), "size": t["size"], "sha": t["sha"]}
        for t in tree["tree"]
        if t["type"] == "blob" and t["path"].startswith("data/") and t["path"].endswith(".csv")
    ]


def build_subreddits(manifest):
    """Manifestul are forma [{"uri": "http://www.reddit.com/r/funny/", "subscribers": ..., "name": ...}]."""
    rows = []
    for item in manifest:
        sub = item["uri"].rstrip("/").split("/r/")[-1]
        rows.append({"subreddit": sub, "subscribers": int(item["subscribers"]), "uri": item["uri"],
                     "title": item["name"].split(": ", 1)[-1]})
    rows.sort(key=lambda r: r["subscribers"], reverse=True)
    for rank, r in enumerate(rows, start=1):
        r["subscriber_rank"] = rank
    return rows


def download_one(f, commit, dest_dir):
    """Descarcă un fișier dacă lipsește sau e corupt. Întoarce (nume, bytes, stare)."""
    dest = os.path.join(dest_dir, f["name"])
    if os.path.exists(dest) and os.path.getsize(dest) == f["size"]:
        with open(dest, "rb") as fh:
            if git_blob_sha1(fh.read()) == f["sha"]:
                return f["name"], f["size"], "skipped"

    url = RAW.format(ref=commit, path=urllib.parse.quote(f["path"]))
    data = with_retries(lambda: http_get(url))
    if git_blob_sha1(data) != f["sha"]:
        raise ValueError(f"hash invalid pentru {f['name']}")
    tmp = dest + ".part"
    with open(tmp, "wb") as fh:
        fh.write(data)
    os.replace(tmp, dest)               # scriere atomică: nu rămân fișiere pe jumătate
    return f["name"], len(data), "downloaded"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default="data/raw", help="directorul local de destinație (implicit: data/raw)")
    ap.add_argument("--top", type=int, default=0,
                    help="descarcă doar cele mai mari N subreddit-uri după abonați (0 = toate)")
    ap.add_argument("--workers", type=int, default=16, help="descărcări paralele (implicit: 16)")
    args = ap.parse_args()

    posts_dir = os.path.join(args.out, "posts")
    os.makedirs(posts_dir, exist_ok=True)
    t0 = time.time()

    commit = resolve_commit()
    print(f"[1/4] Depozit {REPO} @ commit {commit[:10]}")

    manifest = json.loads(with_retries(lambda: http_get(RAW.format(ref=commit, path="manifest.json"))))
    subreddits = build_subreddits(manifest)
    with open(os.path.join(args.out, "manifest.json"), "w", encoding="utf-8") as fh:
        json.dump(manifest, fh)
    with open(os.path.join(args.out, "subreddits.csv"), "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=["subreddit", "title", "subscribers", "subscriber_rank", "uri"])
        w.writeheader()
        w.writerows(subreddits)
    print(f"[2/4] Manifest: {len(subreddits)} subreddit-uri -> {args.out}/subreddits.csv")

    files = list_data_files(commit)
    if args.top:
        wanted = {r["subreddit"].lower() for r in subreddits[: args.top]}
        files = [f for f in files if f["name"][:-4].lower() in wanted]
    total_mb = sum(f["size"] for f in files) / 1e6
    print(f"[3/4] De descărcat: {len(files)} fișiere CSV ({total_mb:,.0f} MB), {args.workers} fire de execuție")

    done, failed, stats = 0, [], {"downloaded": 0, "skipped": 0}
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(download_one, f, commit, posts_dir): f for f in files}
        for fut in as_completed(futures):
            try:
                _, _, state = fut.result()
                stats[state] += 1
            except Exception as e:      # noqa: BLE001 - raportăm orice eșec, nu oprim restul descărcărilor
                failed.append({"file": futures[fut]["name"], "error": str(e)})
            done += 1
            if done % 250 == 0 or done == len(files):
                print(f"      {done}/{len(files)} fișiere procesate")

    report = {
        "source": f"https://github.com/{REPO}",
        "commit": commit,
        "files_expected": len(files),
        "files_downloaded": stats["downloaded"],
        "files_already_present": stats["skipped"],
        "files_failed": failed,
        "megabytes": round(total_mb, 1),
        "seconds": round(time.time() - t0, 1),
        "top_filter": args.top or None,
    }
    with open(os.path.join(args.out, "_download_report.json"), "w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2)
    print(f"[4/4] Gata în {report['seconds']} s: {stats['downloaded']} descărcate, "
          f"{stats['skipped']} deja existente, {len(failed)} eșuate")
    if failed:
        print("Rulează din nou scriptul pentru a reîncerca fișierele eșuate.", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
