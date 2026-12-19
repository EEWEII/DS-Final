#!/bin/bash
# 把多个同结构的 Montage 表格合并成一个（只保留第一份的表头）
# 用法: concat_tables.sh <输出表格> <表格1> [表格2 ...]
set -euo pipefail
out=$1; shift
grep -E '^[|\\]' "$1" > "$out"
for t in "$@"; do
    grep -vE '^[|\\]' "$t" >> "$out" || true
done
