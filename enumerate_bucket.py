#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
匿名枚举 DigitalOcean Spaces (S3 兼容) 公开桶 vc9raw 的全部对象。
- 无需任何凭据
- 纯标准库实现 (urllib + xml.etree + json)
- 支持递归全量列举、按前缀列举、可选下载归档

用法:
  python3 enumerate_bucket.py                        # 全量列举, 打印总量/前缀分布, 存 manifest
  python3 enumerate_bucket.py --prefix mongo-backup  # 只列某个前缀
  python3 enumerate_bucket.py --download ./vc9raw    # 列举并把所有对象下载到本地目录
  python3 enumerate_bucket.py --manifest out.json    # 指定清单输出文件
"""

import argparse
import json
import sys
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from collections import defaultdict

ENDPOINT = "https://vc9raw.sgp1.digitaloceanspaces.com"
MAX_KEYS = 1000          # 单次 ListObjectsV2 最大 1000
RETRIES = 4
BACKOFF = 2.0


def _local_name(tag):
    """去掉 XML namespace 前缀, 返回本地标签名。"""
    return tag.split("}", 1)[1] if "}" in tag else tag


def _http_get(url, timeout=60):
    """带重试的 GET, 返回 (status, body_bytes)。"""
    last_err = None
    for attempt in range(RETRIES):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "bucket-enum/1.0"})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status, resp.read()
        except urllib.error.HTTPError as e:
            last_err = e
            body = e.read()
            if e.code in (400, 401, 403, 404):
                return e.code, body
        except Exception as e:
            last_err = e
        time.sleep(BACKOFF * (attempt + 1))
    raise RuntimeError(f"GET {url} 失败: {last_err}")


def list_objects(prefix=None, delimiter=None, max_keys=MAX_KEYS):
    """
    分页拉取桶内对象, 返回 [(key, size, last_modified), ...]。
    - prefix:    只列此前缀 (None = 全部)
    - delimiter: 传 "/" 可按"目录"分组 (不传则递归拿到全部叶子对象)
    """
    results = []
    continuation_token = None
    page = 0
    while True:
        params = {
            "list-type": "2",
            "max-keys": str(max_keys),
        }
        if prefix:
            params["prefix"] = prefix
        if delimiter:
            params["delimiter"] = delimiter
        if continuation_token:
            params["continuation-token"] = continuation_token

        url = ENDPOINT + "/?" + urllib.parse.urlencode(params)
        status, body = _http_get(url)
        if status != 200:
            raise RuntimeError(f"ListObjectsV2 HTTP {status}: {body[:300]!r}")

        root = ET.fromstring(body)
        is_truncated = False
        next_token = None
        for child in root:
            name = _local_name(child.tag)
            if name == "IsTruncated":
                is_truncated = (child.text or "").lower() == "true"
            elif name == "NextContinuationToken":
                next_token = child.text
            elif name == "Contents":
                key = size = lastmod = None
                for f in child:
                    fn = _local_name(f.tag)
                    if fn == "Key":
                        key = (f.text or "").strip()
                    elif fn == "Size":
                        size = int(f.text or 0)
                    elif fn == "LastModified":
                        lastmod = f.text
                if key:
                    results.append((key, size, lastmod))
        page += 1
        print(f"[*] 第 {page} 页: 累计 {len(results)} 个对象, IsTruncated={is_truncated}",
              file=sys.stderr)
        if not is_truncated or not next_token:
            break
        continuation_token = next_token
    return results


def summarize(objects):
    """汇总: 对象总数 / 总字节 / 前缀分布。"""
    total_size = sum(s for _, s, _ in objects)
    prefix_sizes = defaultdict(lambda: [0, 0])  # prefix -> [bytes, count]
    for key, size, _ in objects:
        head = key.split("/", 1)[0] if "/" in key else "(root)"
        prefix_sizes[head][0] += size
        prefix_sizes[head][1] += 1

    def human(n):
        for unit in ("B", "KB", "MB", "GB", "TB", "PB"):
            if n < 1024 or unit == "PB":
                return f"{n:.2f} {unit}" if unit != "B" else f"{n} B"
            n /= 1024.0
        return f"{n:.2f} PB"

    print("\n===== 桶 vc9raw 枚举汇总 =====")
    print(f"对象总数 : {len(objects)}")
    print(f"总字节数 : {total_size}  ({human(total_size)})")
    print("\n按第一层前缀分布:")
    for head in sorted(prefix_sizes, key=lambda h: -prefix_sizes[h][0]):
        b, c = prefix_sizes[head]
        print(f"  {head:<28} {c:>8} 个对象  {human(b):>12}")
    return total_size


def download(objects, dest_dir):
    """把 objects 列表全部下载到 dest_dir (保持 key 目录结构)。"""
    import os
    ok = fail = 0
    for idx, (key, size, _) in enumerate(objects, 1):
        dst = os.path.join(dest_dir, key)
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        url = ENDPOINT + "/" + urllib.parse.quote(key, safe="/")
        try:
            status, body = _http_get(url)
            if status != 200:
                print(f"[!] {key}: HTTP {status}", file=sys.stderr)
                fail += 1
                continue
            with open(dst, "wb") as fh:
                fh.write(body)
            ok += 1
            print(f"[{idx}/{len(objects)}] {size:>12} B  {key}")
        except Exception as e:
            print(f"[!] {key}: {e}", file=sys.stderr)
            fail += 1
    print(f"\n下载完成: 成功 {ok}, 失败 {fail}")
    return ok, fail


def main():
    ap = argparse.ArgumentParser(description="匿名枚举 vc9raw 公开桶")
    ap.add_argument("--prefix", default=None, help="只列举某个前缀, 如 mongo-backup")
    ap.add_argument("--download", metavar="DIR", default=None, help="下载所有对象到指定目录")
    ap.add_argument("--manifest", default="vc9raw_manifest.json",
                    help="清单输出文件 (默认 vc9raw_manifest.json)")
    ap.add_argument("--max-keys", type=int, default=MAX_KEYS)
    args = ap.parse_args()

    objects = list_objects(prefix=args.prefix, max_keys=args.max_keys)
    summarize(objects)

    manifest = [
        {"key": k, "size": s, "last_modified": m} for k, s, m in objects
    ]
    with open(args.manifest, "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, ensure_ascii=False, indent=2)
    print(f"\n清单已写入: {args.manifest}")

    if args.download:
        download(objects, args.download)


if __name__ == "__main__":
    main()