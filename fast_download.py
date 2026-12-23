#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
增强版: 多线程并发 + 断点续传(跳过已下载且大小一致的文件)
纯标准库, 无第三方依赖
"""
import argparse, json, os, sys, time, urllib.parse, urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor

ENDPOINT = "https://vc9raw.sgp1.digitaloceanspaces.com"
MAX_KEYS = 1000
RETRIES = 4
BACKOFF = 1.5
CHUNK = 2000


def _local_name(tag):
    return tag.split("}", 1)[1] if "}" in tag else tag


def _http_get(url, timeout=90):
    last = None
    for a in range(RETRIES):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "bucket-fast/1.0"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, r.read()
        except urllib.error.HTTPError as e:
            last = e
            body = e.read()
            if e.code in (400, 401, 403, 404):
                return e.code, body
        except Exception as e:
            last = e
        time.sleep(BACKOFF * (a + 1))
    raise RuntimeError(f"GET {url} 失败: {last}")


def list_objects(max_keys=MAX_KEYS):
    out, tok = [], None
    while True:
        p = {"list-type": "2", "max-keys": str(max_keys)}
        if tok:
            p["continuation-token"] = tok
        url = ENDPOINT + "/?" + urllib.parse.urlencode(p)
        st, body = _http_get(url)
        if st != 200:
            raise RuntimeError(f"ListObjectsV2 HTTP {st}: {body[:200]!r}")
        root = ET.fromstring(body)
        trunc, nxt = False, None
        for c in root:
            n = _local_name(c.tag)
            if n == "IsTruncated":
                trunc = (c.text or "").lower() == "true"
            elif n == "NextContinuationToken":
                nxt = c.text
            elif n == "Contents":
                k = s = None
                for f in c:
                    fn = _local_name(f.tag)
                    if fn == "Key":
                        k = (f.text or "").strip()
                    elif fn == "Size":
                        s = int(f.text or 0)
                if k:
                    out.append((k, s))
        print(f"[*] 列举: 累计 {len(out)} 对象  IsTruncated={trunc}", file=sys.stderr, flush=True)
        if not trunc or not nxt:
            break
        tok = nxt
    return out


def download_one(item):
    key, size, dest_dir = item
    dst = os.path.join(dest_dir, key)
    try:
        if os.path.exists(dst) and os.path.getsize(dst) == size:
            return ("skip", key, size)
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        url = ENDPOINT + "/" + urllib.parse.quote(key, safe="/")
        st, body = _http_get(url)
        if st != 200:
            return ("fail", key, f"HTTP {st}")
        with open(dst, "wb") as fh:
            fh.write(body)
        return ("ok", key, size)
    except Exception as e:
        return ("fail", key, str(e))


def human(n):
    for u in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or u == "TB":
            return f"{n:.2f}{u}" if u != "B" else f"{n}B"
        n /= 1024.0
    return f"{n:.2f}TB"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dest", required=True)
    ap.add_argument("--threads", type=int, default=16)
    ap.add_argument("--from-manifest", default=None)
    ap.add_argument("--manifest", default=None)
    args = ap.parse_args()

    if args.from_manifest and os.path.exists(args.from_manifest):
        print(f"[*] 从 manifest 加载: {args.from_manifest}", file=sys.stderr, flush=True)
        with open(args.from_manifest, encoding="utf-8") as fh:
            objs = [(x["key"], x["size"]) for x in json.load(fh)]
    else:
        objs = list_objects()
        if args.manifest:
            with open(args.manifest, "w", encoding="utf-8") as fh:
                json.dump([{"key": k, "size": s} for k, s in objs], fh, ensure_ascii=False)

    total = len(objs)
    total_bytes = sum(s for _, s in objs)
    print(f"[*] 共 {total} 对象 / {human(total_bytes)} / 线程 {args.threads}",
          file=sys.stderr, flush=True)

    tasks = [(k, s, args.dest) for k, s in objs]
    del objs

    ok = skip = fail = 0
    new_bytes = 0
    processed = 0
    t0 = time.time()

    with ThreadPoolExecutor(max_workers=args.threads) as ex:
        for i in range(0, total, CHUNK):
            chunk = tasks[i:i + CHUNK]
            for res in ex.map(download_one, chunk):
                processed += 1
                if res[0] == "ok":
                    ok += 1
                    new_bytes += res[2]
                elif res[0] == "skip":
                    skip += 1
                else:
                    fail += 1
            el = time.time() - t0
            spd = new_bytes / el if el > 0 else 0
            eta = (total - processed) * el / processed if processed else 0
            print(f"[{processed}/{total}] ok={ok} skip={skip} fail={fail} "
                  f"新增={human(new_bytes)} 速度={human(spd)}/s ETA≈{eta/60:.0f}min",
                  file=sys.stderr, flush=True)

    print(f"\n完成: 共 {total} | 新下载 {ok} | 跳过 {skip} | 失败 {fail}",
          file=sys.stderr, flush=True)


if __name__ == "__main__":
    main()