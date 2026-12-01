#!/usr/bin/env bash
# The test cluster's health check: healthy once the user Administrator (password `spelaion`)
# reads the bucket `spelaion` through SQL++. The image sets nothing up, so the first checks do:
# one node with the data, query and index services in the least memory they take, then the
# bucket. Each step is skipped once it is done, so the check can run again and again.
set -u
auth=Administrator:spelaion
cli=/opt/couchbase/bin/couchbase-cli
curl=/opt/couchbase/bin/curl

ready() {
  "$curl" -sf -u "$auth" http://127.0.0.1:8093/query/service \
    --data-urlencode 'statement=SELECT RAW 1 FROM spelaion._default._default LIMIT 1' -o /dev/null
}

ready && exit 0
if ! "$curl" -sf -u "$auth" http://127.0.0.1:8091/pools/default -o /dev/null; then
  "$cli" cluster-init -c 127.0.0.1 --cluster-username Administrator --cluster-password spelaion \
    --services data,query,index --cluster-ramsize 256 --cluster-index-ramsize 256 \
    --index-storage-setting default >/dev/null || exit 1
fi
# Couchstore and no replica: 8.0 defaults to Magma, which only the Enterprise Edition has, and
# one node holds no replica.
if ! "$curl" -sf -u "$auth" http://127.0.0.1:8091/pools/default/buckets/spelaion -o /dev/null; then
  "$cli" bucket-create -c 127.0.0.1 -u Administrator -p spelaion --bucket spelaion \
    --bucket-type couchbase --storage-backend couchstore --bucket-replica 0 \
    --bucket-ramsize 128 --enable-flush 1 --wait >/dev/null || exit 1
fi
ready
