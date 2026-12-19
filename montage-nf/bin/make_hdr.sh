#!/bin/bash
# 生成 Montage 画布模板（region.hdr）
# 用法: make_hdr.sh <RA> <Dec> <边长(度)>
# 画布中心 = (RA, Dec)，TAN 投影，像素 1 角秒（与 2MASS 原图一致）
ra=$1; dec=$2; size=$3
npix=$(awk -v s="$size" 'BEGIN{printf "%d", s*3600}')
crpix=$(awk -v n="$npix" 'BEGIN{printf "%.1f", n/2+0.5}')
cat <<EOF
SIMPLE  = T
BITPIX  = -64
NAXIS   = 2
NAXIS1  = $npix
NAXIS2  = $npix
CTYPE1  = 'RA---TAN'
CTYPE2  = 'DEC--TAN'
EQUINOX = 2000
CRVAL1  = $ra
CRVAL2  = $dec
CRPIX1  = $crpix
CRPIX2  = $crpix
CDELT1  = -0.000277778
CDELT2  = 0.000277778
CROTA2  = 0.000000
END
EOF
