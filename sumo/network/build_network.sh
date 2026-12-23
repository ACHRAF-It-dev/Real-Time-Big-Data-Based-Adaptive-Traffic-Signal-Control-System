#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

# 1) OSM -> SUMO: only car roads, without D100
netconvert \
  --osm-files izmit_corridor.osm \
  --output-file step1.net.xml \
  --keep-edges.in-geo-boundary "29.9472,40.76305,29.9615,40.7682" \
  --keep-edges.by-vclass passenger \
  --remove-edges.isolated \
  --geometry.remove \
  --junctions.join \
  --tls.guess-signals \
  --tls.join \
  --output.street-names

# 2) Merge Eski Kandira into one junction (K2) and rebuild signals
netconvert \
  --sumo-net-file step1.net.xml \
  --node-files k2_join.nod.xml \
  --output-file izmit_corridor.net.xml \
  --remove-edges.explicit="-206422730#4,206422730#0,-1064127643#1,1064127643#0,206422737#4,-1020916257#1,1020916255#0,-1020916255#1" \
  --keep-edges.components 1 \
  --no-turnarounds \
  --tls.set K2 \
  --tls.unset "1823532836,2161447964,2161447957,9586504501,10760116871" \
  --tls.rebuild \
  --tls.default-type static \
  --tls.cycle.time 90 \
  --tls.yellow.time 4 \
  --output.street-names

rm step1.net.xml
