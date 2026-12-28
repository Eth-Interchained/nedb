# SQL performance matrix

The measurements below cover the earlier loose-object flush implementation. The ext4 measurements and release assessment for the stronger flush implementation are in [Durable commits and first use](DURABLE.md).

All throughput and latency values are medians of three trials. Load is rows per second. Other rows use median request latency in microseconds. Ratios above 1 indicate improved NEDB performance. Raw and SQLite-normalized ratios are medians of paired ratios against the immediately preceding engine. The accompanying JSON includes both comparisons, all raw trials, throughput, p95 and p99.

## 500 orders, durable

| Workload | Original NEDB | Pre-cover NEDB | Final NEDB | SQLite | Raw gain | Normalized gain |
|---|---:|---:|---:|---:|---:|---:|
| load | 15,324.84 | 33,292.13 | 40,398.11 | 597,460.24 | 1.20× | 1.05× |
| point_read | 13.93 | 12.62 | 12.39 | 2.55 | 1.02× | 1.03× |
| customer_orders | 92.90 | 89.16 | 85.90 | 8.42 | 0.99× | 1.00× |
| order_detail | 127.03 | 89.29 | 85.59 | 5.50 | 1.05× | 1.07× |
| revenue_by_city | 2,184.34 | 1,093.20 | 1,034.91 | 38.24 | 1.05× | 1.04× |
| refund_with_history | 109.91 | 58.60 | 55.80 | 17.52 | 1.05× | 1.05× |
| status_as_of | 34.55 | 19.22 | 19.50 | 2.55 | 0.99× | 0.98× |
| revenue_by_city_as_of | 9,112.97 | 1,665.68 | 38.68 | 247.16 | 39.42× | 33.77× |

## 500 orders, relaxed

| Workload | Original NEDB | Pre-cover NEDB | Final NEDB | SQLite | Raw gain | Normalized gain |
|---|---:|---:|---:|---:|---:|---:|
| load | 30,176.26 | 43,834.65 | 43,533.29 | 731,544.36 | 0.99× | 1.09× |
| point_read | 13.98 | 8.83 | 8.78 | 2.48 | 1.01× | 1.03× |
| customer_orders | 156.07 | 88.23 | 83.64 | 8.01 | 1.06× | 1.02× |
| order_detail | 187.23 | 70.91 | 71.99 | 5.31 | 1.02× | 1.01× |
| revenue_by_city | 1,890.73 | 916.76 | 878.60 | 37.22 | 1.06× | 0.99× |
| refund_with_history | 54.92 | 29.82 | 29.40 | 17.59 | 1.02× | 1.01× |
| status_as_of | 32.12 | 17.00 | 16.86 | 2.56 | 1.01× | 1.02× |
| revenue_by_city_as_of | 5,952.83 | 1,029.58 | 36.77 | 240.95 | 28.41× | 29.97× |

## 2,500 orders, durable

| Workload | Original NEDB | Pre-cover NEDB | Final NEDB | SQLite | Raw gain | Normalized gain |
|---|---:|---:|---:|---:|---:|---:|
| load | 34,506.48 | 32,912.32 | 39,970.70 | 497,033.00 | 1.16× | 1.23× |
| point_read | 13.83 | 14.10 | 13.74 | 2.76 | 1.01× | 1.02× |
| customer_orders | 106.65 | 107.47 | 96.22 | 9.06 | 1.12× | 1.12× |
| order_detail | 137.05 | 94.41 | 89.83 | 5.94 | 1.04× | 0.96× |
| revenue_by_city | 7,575.63 | 5,782.54 | 5,204.52 | 231.43 | 1.10× | 1.04× |
| refund_with_history | 64.84 | 63.16 | 64.48 | 19.93 | 1.00× | 1.03× |
| status_as_of | 22.44 | 20.15 | 19.76 | 2.55 | 1.02× | 1.01× |
| revenue_by_city_as_of | 36,133.47 | 6,539.13 | 126.04 | 1,031.43 | 51.35× | 50.70× |

## 2,500 orders, relaxed

| Workload | Original NEDB | Pre-cover NEDB | Final NEDB | SQLite | Raw gain | Normalized gain |
|---|---:|---:|---:|---:|---:|---:|
| load | 38,034.21 | 47,292.84 | 43,811.54 | 468,461.47 | 0.99× | 0.79× |
| point_read | 10.54 | 9.34 | 9.28 | 2.78 | 1.00× | 1.01× |
| customer_orders | 118.99 | 91.57 | 95.35 | 9.18 | 0.94× | 0.98× |
| order_detail | 122.09 | 73.39 | 73.36 | 6.10 | 1.00× | 1.02× |
| revenue_by_city | 7,305.36 | 5,683.25 | 4,421.63 | 241.83 | 1.29× | 1.38× |
| refund_with_history | 34.34 | 34.14 | 32.42 | 19.32 | 1.05× | 1.08× |
| status_as_of | 20.26 | 17.66 | 18.04 | 2.55 | 0.98× | 0.99× |
| revenue_by_city_as_of | 21,156.71 | 4,795.56 | 121.50 | 1,084.66 | 39.26× | 37.47× |

The cross-engine run uses an independent 500-order fixture and a single trial. Durable entries use each adapter’s documented acknowledgment policy. Redis performs an application-side join. PostgreSQL and MongoDB use a history relation or collection. The daemon cannot acknowledge a durable commit on request.

| Engine | Profile | Historical revenue p50, µs | Current revenue p50, µs | Point reads/s |
|---|---|---:|---:|---:|
| nedb | durable | 37.68 | 1,012.89 | 55,305 |
| nedbd | durable | N/A | N/A | N/A |
| sqlite | durable | 198.75 | 43.47 | 192,588 |
| postgres | durable | 498.37 | 294.42 | 12,322 |
| redis | durable | 6,421.10 | 1,511.65 | 17,997 |
| mongo | durable | 55,000.18 | 3,108.20 | 4,719 |
| nedb | relaxed | 36.86 | 797.55 | 99,380 |
| nedbd | relaxed | 543.51 | 1,505.51 | 2,447 |
| sqlite | relaxed | 414.39 | 39.75 | 326,600 |
| postgres | relaxed | 460.42 | 223.11 | 19,328 |
| redis | relaxed | 6,718.87 | 1,352.18 | 23,800 |
| mongo | relaxed | 56,078.28 | 3,085.75 | 3,187 |
