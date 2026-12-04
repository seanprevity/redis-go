First Results after implementing fsync policies:
go run . -appendfsync=always

redis-benchmark -t set -n 50000 -q:
SET: 310.68 requests per second, p50=162.047 msec

redis-benchmark -t set -n 50000 -P 16 -q:
SET: 305.57 requests per second, p50=162.047 msec

go run . -appendfsync=everysec

redis-benchmark -t set -n 50000 -q:
SET: 136986.30 requests per second, p50=0.471 msec

redis-benchmark -t set -n 50000 -P 16 -q:
SET: 169491.53 requests per second, p50=0.047 msec

go run . -appendfsync=no

redis-benchmark -t set -n 50000 -q:
SET: 138504.16 requests per second, p50=0.455 msec

redis-benchmark -t set -n 50000 -P 16 -q:
SET: 185873.61 requests per second, p50=0.039 msec
