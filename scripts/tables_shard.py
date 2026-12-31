#!/usr/bin/env python3
"""GitHub Actions digital-tables shard: download assigned eOffice IPR PDFs from
portal, extract PyMuPDF find_tables() grids for digital pages, write gz JSONL."""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import re
import shutil
import tempfile
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import requests
from bs4 import BeautifulSoup

BASE_URL = "https://services.eoffice.gov.in/IPRSTATUS/"
UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
ROOT = Path(__file__).resolve().parents[1]


def make_session():
    from requests.adapters import HTTPAdapter
    s = requests.Session()
    s.headers.update({"User-Agent": UA, "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8", "Accept-Language": "en-US,en;q=0.9"})
    ad = HTTPAdapter(pool_connections=32, pool_maxsize=32, max_retries=0)
    s.mount("https://", ad)
    s.mount("http://", ad)
    return s


def parse_form(h):
    soup = BeautifulSoup(h, "lxml")
    form = soup.find("form", id="searchFormID") or soup.find("form")
    if not form:
        return {}
    hidden = {i.get("name"): i.get("value", "") for i in form.find_all("input", attrs={"type": "hidden"}) if i.get("name")}
    years = []
    ys = soup.find("select", attrs={"name": "assessmentYearId"})
    if ys:
        for opt in ys.find_all("option"):
            val = opt.get("value", "")
            label = opt.get_text(" ", strip=True)
            if val and re.match(r"\d{2}-\d{2}-\d{4}$", label):
                years.append({"value": val, "label": label})
    gf = None
    groups = []
    for cand in ("cadreId", "globalId"):
        gs = soup.find("select", attrs={"name": cand})
        if gs:
            opts = [(o.get("value", ""), o.get_text(" ", strip=True)) for o in gs.find_all("option") if o.get("value") not in (None, "", "0")]
            if opts:
                gf = cand
                groups = [{"value": v, "label": l} for v, l in opts]
                break
    return {"hidden": hidden, "years": years, "group_field": gf, "groups": groups}


def parse_results(h):
    soup = BeautifulSoup(h, "lxml")
    tbl = soup.find("table", id="dataGrid")
    if not tbl:
        return []
    ths = [th.get_text(" ", strip=True) for th in tbl.find_all("th")]
    tbody = tbl.find("tbody")
    trs = tbody.find_all("tr") if tbody else tbl.find_all("tr")[1:]
    has_empcode = any("employee code" in (x or "").lower() for x in ths)
    has_subdate = any("submission" in (x or "").lower() for x in ths)
    rows = []
    for tr in trs:
        tds = tr.find_all("td")
        if not tds:
            continue
        cells = [td.get_text(" ", strip=True) for td in tds]
        links = [a["href"].strip() for a in tr.find_all("a", href=True)]
        rec = {"s_no": None, "officer_name": None, "submission_date": None, "cadre_group": None, "batch_year": None, "links": links}
        i = 0
        rec["s_no"] = cells[i] if len(cells) > i else None
        i += 1
        if len(cells) > i:
            rec["officer_name"] = re.sub(r"\s+", " ", cells[i]).strip() or None
            i += 1
        if has_empcode and len(cells) > i:
            i += 1
        if has_subdate and len(cells) > i:
            rec["submission_date"] = cells[i] or None
            i += 1
        if len(cells) > i:
            rec["cadre_group"] = cells[i] or None
            i += 1
        if len(cells) > i:
            rec["batch_year"] = cells[i] or None
            i += 1
        rows.append(rec)
    return rows


def fetch_rows(sess, svc, rtype, statement_as_on, group_label):
    form_url = f"{BASE_URL}{svc}/IPR{rtype}Search"
    last = None
    for attempt in range(4):
        try:
            r = sess.get(form_url, timeout=45)
            if r.status_code != 200:
                raise RuntimeError(f"form_http_{r.status_code}")
            f = parse_form(r.text)
            yv = next((y["value"] for y in f.get("years", []) if y["label"] == statement_as_on), None)
            if not yv:
                raise RuntimeError(f"year_missing:{statement_as_on}")
            gf = f.get("group_field")
            gv = next((g["value"] for g in f.get("groups", []) if g["label"].strip() == (group_label or "").strip()), None)
            if not gv:
                raise RuntimeError(f"group_missing:{group_label}")
            hidden = f["hidden"]
            data = {"assessmentYearId": yv, "serviceType": hidden.get("serviceType", ""), "empName": "",
                    "allotmentYear": "", "globalId": "0", "cadreId": "0",
                    "iprReportType": hidden.get("iprReportType", ""), "userType": hidden.get("userType", ""),
                    "_csrf": hidden.get("_csrf", "")}
            data[gf] = gv
            r2 = sess.post(BASE_URL + "iprStatus/doSearchEmployee", data=data,
                           headers={"X-CSRF-TOKEN": data["_csrf"], "Referer": form_url,
                                    "Origin": "https://services.eoffice.gov.in", "X-Requested-With": "XMLHttpRequest"},
                           timeout=180)
            if r2.status_code != 200:
                raise RuntimeError(f"search_http_{r2.status_code}")
            return parse_results(r2.text)
        except Exception as e:
            last = e
            time.sleep(1.5 * (attempt + 1))
    raise RuntimeError(f"search_failed:{type(last).__name__}:{last}")


def dl_pdf(sess, href):
    url = href if href.startswith("http") else BASE_URL + href
    for attempt in range(3):
        try:
            r = sess.get(url, timeout=90, headers={"Referer": BASE_URL})
            if r.status_code == 429:
                time.sleep(2 * (attempt + 1))
                continue
            if r.status_code != 200:
                time.sleep(0.8 * (attempt + 1))
                continue
            b = r.content
            if b[:5] == b"%PDF-" or b[:3] == b"\xff\xd8\xff" or b[:8] == b"\x89PNG\r\n\x1a\n":
                return b
            if b"DOCUMENT NOT FOUND" in b[:300] or len(b) == 0:
                return None
            time.sleep(0.8 * (attempt + 1))
        except Exception:
            time.sleep(0.8 * (attempt + 1))
    return None


def extract_tables(data_bytes):
    import pymupdf
    out = []
    try:
        if data_bytes[:5] != b"%PDF-":
            img = pymupdf.open()
            page = img.new_page(width=595, height=842)
            page.insert_image(page.rect, stream=data_bytes)
            data_bytes = img.tobytes()
            img.close()
        doc = pymupdf.open(stream=data_bytes, filetype="pdf")
    except Exception:
        return out, 0
    try:
        if doc.needs_pass and not doc.authenticate(""):
            return out, len(doc)
        n = len(doc)
        for i in range(n):
            try:
                tabs = doc[i].find_tables()
                grids = []
                for t in tabs.tables:
                    try:
                        ex = t.extract()
                    except Exception:
                        ex = None
                    if ex:
                        grids.append([[(c or "").replace("\n", " ") for c in row] for row in ex])
                if grids:
                    out.append({"page_num": i + 1, "tables": grids})
            except Exception:
                continue
    finally:
        doc.close()
    return out, n


def main():
    t0 = time.time()
    ap = argparse.ArgumentParser()
    ap.add_argument("--shard", type=int, required=True)
    args = ap.parse_args()
    shard = args.shard
    tasks_map = {int(k): v for k, v in json.loads((ROOT / "manifests/tables_tasks_by_shard.json").read_text()).items()}
    my_tasks = set(tasks_map[shard])
    items = []
    with gzip.open(ROOT / "manifests/tables_items.jsonl.gz", "rt", encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            if r["task_key"] in my_tasks:
                items.append(r)
    by_task = defaultdict(list)
    for r in items:
        by_task[r["task_key"]].append(r)
    print(f"shard={shard} tasks={len(by_task)} items={len(items)} pages={sum(len(r['digital_page_nums']) for r in items)}", flush=True)
    out_dir = ROOT / "out"
    out_dir.mkdir(exist_ok=True)
    errors = []
    n_tables_pdfs = 0
    total_dl = 0
    CHUNK = 300
    with gzip.open(out_dir / f"tables_{shard:02d}.jsonl.gz", "wt", encoding="utf-8", compresslevel=6) as fout:
        for ti, (tk, rows) in enumerate(sorted(by_task.items())):
            parts = tk.split("|", 4)
            svc, rtype, year_int, gf, glabel = parts[0], parts[1], parts[2], parts[3], parts[4]
            statement_as_on = rows[0].get("statement_as_on") or f"01-01-{int(year_int):04d}"
            sess = make_session()
            try:
                srows = fetch_rows(sess, svc, rtype, statement_as_on, glabel)
            except Exception as e:
                errors.append({"stage": "search", "task_key": tk, "error": str(e)[:200]})
                print(f"[TASK-SEARCH-ERR] {tk}: {e}", flush=True)
                continue
            idx_map = {i: r for i, r in enumerate(srows)}
            tuple_map = defaultdict(list)
            for i, sr in enumerate(srows):
                tuple_map[(sr.get("officer_name"), sr.get("submission_date"), sr.get("batch_year"), sr.get("cadre_group"))].append((i, sr))
            todo = []
            for it in rows:
                sr = idx_map.get(it["row_index"])
                ok = False
                if sr is not None:
                    rid = "eo" + hashlib.sha1(f"eo|{svc}|{it['assessment_year']}|{sr['cadre_group']}|{it['row_index']}|{sr['officer_name']}|{sr['batch_year']}".encode()).hexdigest()[:20]
                    if rid == it["pdf_id"]:
                        ok = True
                if not ok:
                    k2 = (it.get("officer_name"), it.get("submission_date"), it.get("batch_year"), it.get("cadre_group"))
                    cands = tuple_map.get(k2) or []
                    if cands:
                        sr = cands[0][1]
                        ok = True
                if not ok:
                    errors.append({"stage": "row_not_found", "pdf_id": it["pdf_id"], "task_key": tk})
                    continue
                href = next((l for l in sr["links"] if "iprDownload" in l), None)
                if not href:
                    errors.append({"stage": "no_href", "pdf_id": it["pdf_id"]})
                    continue
                todo.append((it, href))

            for ci in range(0, len(todo), CHUNK):
                chunk = todo[ci:ci + CHUNK]
                def fetch_one(pair):
                    it, href = pair
                    return it, dl_pdf(sess, href)
                results = []
                with ThreadPoolExecutor(max_workers=10) as ex:
                    futs = [ex.submit(fetch_one, pair) for pair in chunk]
                    for fut in as_completed(futs):
                        try:
                            it, data = fut.result()
                        except Exception as e:
                            errors.append({"stage": "dl_exc", "error": str(e)[:120]})
                            continue
                        if data is None:
                            errors.append({"stage": "download_failed", "pdf_id": it["pdf_id"]})
                            continue
                        total_dl += 1
                        results.append((it, data))

                def proc(pair):
                    it, data = pair
                    tabs, npages = extract_tables(data)
                    if tabs:
                        # filter only pages which are digital for this PDF
                        want = set(int(x) for x in it.get("digital_page_nums") or [])
                        tabs = [t for t in tabs if t["page_num"] in want]
                    return it, tabs
                with ThreadPoolExecutor(max_workers=4) as ex:
                    for it, tabs in ex.map(proc, results):
                        if tabs:
                            n_tables_pdfs += 1
                            fout.write(json.dumps({"pdf_id": it["pdf_id"], "service": it.get("service"), "assessment_year": it.get("assessment_year"), "tables": tabs}, ensure_ascii=False) + "\n")
            if (ti + 1) % 5 == 0:
                print(f"[PROGRESS] shard={shard} tasks {ti+1}/{len(by_task)} dl={total_dl} table_pdfs={n_tables_pdfs} errors={len(errors)} elapsed={time.time()-t0:.0f}s", flush=True)
    with gzip.open(out_dir / f"tables_errors_{shard:02d}.jsonl.gz", "wt", encoding="utf-8") as f:
        for e in errors:
            f.write(json.dumps(e, ensure_ascii=False) + "\n")
    summary = {"shard": shard, "tasks": len(by_task), "items": len(items), "downloaded": total_dl,
               "table_pdfs": n_tables_pdfs, "errors": len(errors), "elapsed_s": round(time.time() - t0, 1)}
    (out_dir / f"tables_summary_{shard:02d}.json").write_text(json.dumps(summary, indent=2))
    print("[DONE]", json.dumps(summary), flush=True)


if __name__ == "__main__":
    main()
