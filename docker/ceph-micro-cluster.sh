#!/bin/bash
# A single-container Ceph cluster for testing: 1 monitor, 1 manager, 1 OSD (memstore) and the RADOS Gateway (S3) on
# port 8000. This is RADOS-backed RGW (the production data path), not the experimental dbstore backend.
# Usage (inside a quay.io/ceph/ceph image): ceph-micro-cluster.sh <access-key> <secret-key>
set -euo pipefail
AK="$1"; SK="$2"
D=/tmp/ceph; mkdir -p $D/{mon,osd,mgr,run,log}
HOST=127.0.0.1
cat > $D/ceph.conf <<CONF
[global]
fsid = 6a9e4c1e-1b2d-4f6e-9c3a-0d1e2f3a4b5c
mon host = $HOST:6789
run dir = $D/run
auth cluster required = none
auth service required = none
auth client required = none
osd pool default size = 1
osd pool default min size = 1
osd crush chooseleaf type = 0
mon allow pool delete = true
mon allow pool size one = true
mon warn on pool no redundancy = false
[mon.a]
mon data = $D/mon
log file = $D/log/mon.log
mon addr = $HOST:6789
[mgr.x]
mgr data = $D/mgr
log file = $D/log/mgr.log
[osd.0]
osd data = $D/osd
osd objectstore = memstore
memstore device bytes = 2147483648
log file = $D/log/osd.log
osd class load list = *
osd class default list = *
[client.rgw.a]
rgw frontends = beast port=8000
rgw dns name = localhost
log file = $D/log/rgw.log
CONF
export CEPH_CONF=$D/ceph.conf
ceph-mon --id a --mkfs --keyring /dev/null
touch $D/mon/keyring
ceph-mon --id a
OSD=$(ceph osd create)
ceph osd crush add osd.$OSD 1 root=default host=localhost >/dev/null
ceph-osd --id $OSD --mkfs >/dev/null 2>&1
ceph-osd --id $OSD
ceph-mgr --id x
for _ in $(seq 60); do ceph osd stat 2>/dev/null | grep -q "1 up" && break; sleep 1; done
radosgw-admin user create --uid=ismtest --display-name=ismtest --access-key="$AK" --secret-key="$SK" >/dev/null
exec radosgw -n client.rgw.a -f
