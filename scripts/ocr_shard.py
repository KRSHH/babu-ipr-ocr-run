#!/usr/bin/env python3
"""GitHub Actions OCR shard: download assigned eOffice IPR PDFs from portal,
run Indra OCR 1.2.0 on OCR-needed pages (merged 12-page batches), write rows."""
from __future__ import annotations

import argparse
import gzip
import hashlib
import html
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import requests
from bs4 import BeautifulSoup

BASE_URL = "https://services.eoffice.gov.in/IPRSTATUS/"
UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
ROOT = Path(__file__).resolve().parents[1]


def md_to_plain(md: str) -> str:
    if not md:
        return ""
    s = md
    s = re.sub(r"<tr[^>]*>", "\n", s, flags=re.I)
    s = re.sub(r"</t[dh]>", " \t ", s, flags=re.I)
    s = re.sub(r"<br\s*/?>", "\n", s, flags=re.I)
    s = re.sub(r"</?(table|thead|tbody|tfoot|caption|colgroup|col)[^>]*>", "\n", s, flags=re.I)
    s = re.sub(r"</?(p|div|section|article|ul|ol|li)[^>]*>", "\n", s, flags=re.I)
    s = re.sub(r"<[^>]+>", "", s)
    s = html.unescape(s)
    s = re.sub(r"(?m)^\s*#{1,6}\s*", "", s)
    s = re.sub(r"\*\*(.*?)\*\*", r"\1", s)
    s = re.sub(r"__(.*?)__", r"\1", s)
    s = re.sub(r"`([^`]*)`", r"\1", s)
    s = re.sub(r"!\[[^\]]*\]\([^)]*\)", "", s)
    lines = []
    for ln in s.splitlines():
        ln = re.sub(r"[ \t]+", " ", ln).strip()
        if ln and ln not in ("|", "---"):
            lines.append(ln)
    return "\n".join(lines)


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
    group_field = None
    groups = []
    for cand in ("cadreId", "globalId"):
        gs = soup.find("select", attrs={"name": cand})
        if gs:
            opts = [(o.get("value", ""), o.get_text(" ", strip=True)) for o in gs.find_all("option") if o.get("value") not in (None, "", "0")]
            if opts:
                group_field = cand
                groups = [{"value": v, "label": l} for v, l in opts]
                break
    return {"hidden": hidden, "years": years, "group_field": group_field, "groups": groups}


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


def parse_output_file(p: Path):
    txt = p.read_text(encoding="utf-8", errors="replace").strip()
    if not txt:
        return []
    recs = []
    if txt.startswith("["):
        try:
            arr = json.loads(txt)
            if isinstance(arr, list):
                recs = [x for x in arr if isinstance(x, dict)]
        except Exception:
            pass
    else:
        for line in txt.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
                if isinstance(obj, dict):
                    recs.append(obj)
                elif isinstance(obj, list):
                    recs.extend(x for x in obj if isinstance(x, dict))
            except Exception:
                pass
    return recs


def main():
    t0 = time.time()
    ap = argparse.ArgumentParser()
    ap.add_argument("--shard", type=int, required=True)
    args = ap.parse_args()
    shard = args.shard
    tasks_map = {int(k): v for k, v in json.loads((ROOT / "manifests/ocr_tasks_by_shard.json").read_text()).items()}
    my_tasks = set(tasks_map[shard])
    items = []
    with gzip.open(ROOT / "manifests/ocr_items.jsonl.gz", "rt", encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            if r["task_key"] in my_tasks:
                items.append(r)
    by_task = defaultdict(list)
    for r in items:
        by_task[r["task_key"]].append(r)
    print(f"shard={shard} tasks={len(by_task)} items={len(items)} pages={sum(len(r['ocr_pages']) for r in items)}", flush=True)

    out_dir = ROOT / "out"
    out_dir.mkdir(exist_ok=True)
    tmp = Path(tempfile.mkdtemp(prefix=f"ocr_shard_{shard}_"))
    in_dir = tmp / "in"
    cli_out = tmp / "out"
    in_dir.mkdir()
    cli_out.mkdir()
    errors = []
    batch_map = {}
    cur_doc = None
    cur_list = []
    bidx = 0
    import pymupdf

    def flush():
        nonlocal cur_doc, cur_list, bidx
        if cur_doc is not None and cur_list:
            name = f"b{bidx:05d}"
            cur_doc.save(in_dir / f"{name}.pdf")
            batch_map[name] = cur_list
            bidx += 1
        if cur_doc is not None:
            cur_doc.close()
        cur_doc = None
        cur_list = []

    total_dl = 0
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
        # map needed rows: try exact row_index then tuple fallback
        idx_map = {}
        tuple_map = defaultdict(list)
        for i, sr in enumerate(srows):
            idx_map[i] = sr
            key2 = (sr.get("officer_name"), sr.get("submission_date"), sr.get("batch_year"), sr.get("cadre_group"))
            tuple_map[key2].append((i, sr))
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
                    i0, sr0 = cands[0]
                    sr = sr0
                    # verify pdf_id formula using desired row_index for id? use original desired pdf_id as identity
                    ok = True
                else:
                    errors.append({"stage": "row_not_found", "pdf_id": it["pdf_id"], "task_key": tk, "row_index": it["row_index"]})
                    continue
            href = next((l for l in sr["links"] if "iprDownload" in l), None)
            if not href:
                errors.append({"stage": "no_href", "pdf_id": it["pdf_id"]})
                continue
            todo.append((it, href))

        # download in parallel within task
        def fetch_one(pair):
            it, href = pair
            data = dl_pdf(sess, href)
            return it, data

        with ThreadPoolExecutor(max_workers=8) as ex:
            futs = [ex.submit(fetch_one, pair) for pair in todo]
            for fut in as_completed(futs):
                try:
                    it, data = fut.result()
                except Exception as e:
                    errors.append({"stage": "download_exc", "error": str(e)[:150]})
                    continue
                if data is None:
                    errors.append({"stage": "download_failed", "pdf_id": it["pdf_id"]})
                    continue
                total_dl += 1
                try:
                    if data[:5] != b"%PDF-":
                        img = pymupdf.open()
                        page = img.new_page(width=595, height=842)
                        page.insert_image(page.rect, stream=data)
                        data = img.tobytes()
                        img.close()
                    doc = pymupdf.open(stream=data, filetype="pdf")
                except Exception as e:
                    errors.append({"stage": "open_pdf", "pdf_id": it["pdf_id"], "error": str(e)[:120]})
                    continue
                try:
                    if doc.needs_pass and not doc.authenticate(""):
                        errors.append({"stage": "encrypted", "pdf_id": it["pdf_id"]})
                        continue
                    npg = len(doc)
                    for pg in sorted(int(x) for x in it["ocr_pages"]):
                        if pg < 1 or pg > npg:
                            errors.append({"stage": "page_oob", "pdf_id": it["pdf_id"], "page": pg, "npg": npg})
                            continue
                        if cur_doc is None:
                            cur_doc = pymupdf.open()
                            cur_list = []
                        cur_doc.insert_pdf(doc, from_page=pg - 1, to_page=pg - 1)
                        cur_list.append((it, pg))
                        if len(cur_list) >= 12:
                            flush()
                except Exception as e:
                    errors.append({"stage": "insert", "pdf_id": it["pdf_id"], "error": str(e)[:120]})
                finally:
                    doc.close()
        if (ti + 1) % 10 == 0:
            print(f"[PROGRESS] tasks {ti+1}/{len(by_task)} dl={total_dl} batches={len(batch_map)} errors={len(errors)} elapsed={time.time()-t0:.0f}s", flush=True)
    flush()
    print(f"[PHASE] downloaded={total_dl} batches={len(batch_map)} errors={len(errors)} elapsed={time.time()-t0:.0f}s", flush=True)

    pdfs = sorted(str(p) for p in in_dir.glob("*.pdf"))
    rc = None
    if pdfs:
        cores = str(min(4, os.cpu_count() or 4))
        cmd = ["indra-ocr", *pdfs, "--out", str(cli_out), "--format", "json", "--mode", "ocr",
               "--no-math", "--keep-furniture", "--cores", cores, "--dpi", "200"]
        env = os.environ.copy()
        env.setdefault("OMP_NUM_THREADS", "1")
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=5400, env=env)
        rc = res.returncode
        print(f"[INDRA] rc={rc} elapsed={time.time()-t0:.0f}s stderr_tail={res.stderr[-400:]}", flush=True)

    page_recs = {}
    for p in sorted(cli_out.rglob("*")):
        if not p.is_file():
            continue
        recs = parse_output_file(p)
        if not recs:
            continue
        name = None
        for rec in recs:
            st = Path(rec.get("file") or "").stem
            if st in batch_map:
                name = st
                break
        if name is None:
            st = p.stem.split(".")[0]
            if st in batch_map:
                name = st
        if name is None:
            continue
        for rec in recs:
            if not isinstance(rec, dict):
                continue
            p0 = int(rec.get("page", 0))
            if p0 < 0 or p0 >= len(batch_map[name]):
                continue
            it, pgnum = batch_map[name][p0]
            page_recs[(it["pdf_id"], pgnum)] = (it, rec)

    rows_out = []
    for (pid, pgnum), (it, rec) in sorted(page_recs.items()):
        md = rec.get("markdown") or rec.get("text") or ""
        text = md_to_plain(md)
        if not text:
            text = "\n".join(str(l.get("text", "")) for l in (rec.get("lines") or []) if l.get("text"))
        tables = re.findall(r"<table[\s\S]*?</table>", md, flags=re.I)
        table_html = "\n".join(tables)[:30000]
        lines = rec.get("lines") or []
        lconfs = [float(l.get("conf") or 0.0) for l in lines]
        mc = round(sum(lconfs) / len(lconfs), 4) if lconfs else 0.0
        rows_out.append({
            "pdf_id": pid, "page_num": int(pgnum), "engine": "indra_ocr", "text": text,
            "char_count": len(text), "markdown": md[:60000], "markdown_chars": len(md),
            "table_html": table_html, "table_count": len(tables),
            "elapsed_ms": int(round(float((rec.get("timings") or {}).get("total_ms") or 0))),
            "service": it.get("service"), "assessment_year": it.get("assessment_year"),
            "mean_conf": mc,
        })
    with gzip.open(out_dir / f"ocr_rows_{shard:02d}.jsonl.gz", "wt", encoding="utf-8", compresslevel=6) as f:
        for r in rows_out:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    with gzip.open(out_dir / f"ocr_errors_{shard:02d}.jsonl.gz", "wt", encoding="utf-8") as f:
        for e in errors:
            f.write(json.dumps(e, ensure_ascii=False) + "\n")
    summary = {"shard": shard, "tasks": len(by_task), "items": len(items), "pages_expected": sum(len(r["ocr_pages"]) for r in items),
               "downloaded": total_dl, "rows": len(rows_out), "missing_pages": sum(len(r["ocr_pages"]) for r in items) - len(rows_out),
               "errors": len(errors), "rc": rc, "elapsed_s": round(time.time() - t0, 1)}
    (out_dir / f"ocr_summary_{shard:02d}.json").write_text(json.dumps(summary, indent=2))
    print("[DONE]", json.dumps(summary), flush=True)
    shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
