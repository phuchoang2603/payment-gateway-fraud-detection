# urn:datacontract:fraud:gold-feat-customer-stream
## Info
*Feature journal of the fraud-snapshot-v3 customer view, written by the streaming job exactly once with its Kafka journal.*
- **name:** Gold customer feature journal
- **version:** 1.0.0
- **status:** active
- **team:** Fraud data platform

## Terms of Use
### Usage
For a time t, take the entity's latest row with event_timestamp at or before t. Never require an exact event_timestamp match. Unknown coverage and undefined ratios are null.

### Purpose
Feature journal of the fraud-snapshot-v3 customer view, written by the streaming job exactly once with its Kafka journal.

### Limitations
Synthetic data only. Rows exist only where a value or coverage changes. Windows are event-time and an attempt counts only after its available_at.

## Servers
| Name | Type | Attributes |
| ---- | ---- | ---------- |
| clickhouse | clickhouse | *Iceberg table feat_customer_stream in schema gold, read through the ClickHouse lakehouse database. The rule placeholder {object} stands for the fully qualified table.*<br />• **environment:** dev<br />• **database:** lakehouse<br />• **host:** clickhouse.clickhouse.svc.cluster.local<br />• **port:** 8123 |

## Schema
### feat_customer_stream
*One row per customer snapshot where a value or coverage changes.*

| Field | Type | Attributes |
| ----- | ---- | ---------- |
|  integration_id | string | *Integration namespace of the entity.*<br />• `required` |
|  customer_id | string | *Entity key of the customer view.*<br />• `required` |
|  event_timestamp | timestamp | *Snapshot anchor: the job clock at which the values hold until the entity's next row.*<br />• `required` |
|  revision | integer | *Per-entity revision, increasing with each snapshot row.*<br />• `required` |
|  run_id | string | *Run of the streaming job that wrote the row.*<br />• `required` |
|  definition_sha256 | string | *SHA256 of the fraud-snapshot-v3 definition file.*<br />• `required` |
|  coverage_5m | string | *complete when the 5m window is covered by recorded history, otherwise unknown.* |
|  coverage_1h | string | *complete when the 1h window is covered by recorded history, otherwise unknown.* |
|  coverage_24h | string | *complete when the 24h window is covered by recorded history, otherwise unknown.* |
|  coverage_7d | string | *complete when the 7d window is covered by recorded history, otherwise unknown.* |
|  coverage_30d | string | *complete when the 30d window is covered by recorded history, otherwise unknown.* |
|  attempt_count_5m | integer | *Definition: count of attempts in 5m. Null when unknown.* |
|  attempt_count_1h | integer | *Definition: count of attempts in 1h. Null when unknown.* |
|  attempt_count_24h | integer | *Definition: count of attempts in 24h. Null when unknown.* |
|  distinct_device_count_24h | integer | *Definition: distinct non-null device_fingerprint in 24h. Null when unknown.* |
|  attempt_count_7d | integer | *Definition: count of attempts in 7d. Null when unknown.* |
|  amount_sum_minor_7d | integer | *Definition: sum of context.snapshot.total.minor_units in 7d. Null when unknown.* |
|  decided_count_7d | integer | *Definition: attempts in 7d with an available success or decline. Null when unknown.* |
|  declined_count_7d | integer | *Definition: attempts in 7d with an available decline. Null when unknown.* |
|  risk_declined_count_7d | integer | *Definition: attempts in 7d with an available DECLINE_SOURCE_RISK decline. Null when unknown.* |
|  decline_rate_7d | number | *Definition: declined_count_7d / decided_count_7d; null when decided_count_7d is 0. Null when unknown.* |
|  distinct_merchant_count_7d | integer | *Definition: distinct merchant_id in 7d. Null when unknown.* |
|  distinct_device_count_7d | integer | *Definition: distinct non-null device_fingerprint in 7d. Null when unknown.* |
|  distinct_payment_method_count_7d | integer | *Definition: distinct payment method fingerprint in 7d. Null when unknown.* |
|  attempt_count_30d | integer | *Definition: count of attempts in 30d. Null when unknown.* |
|  amount_sum_minor_30d | integer | *Definition: sum of context.snapshot.total.minor_units in 30d. Null when unknown.* |
|  decided_count_30d | integer | *Definition: attempts in 30d with an available success or decline. Null when unknown.* |
|  declined_count_30d | integer | *Definition: attempts in 30d with an available decline. Null when unknown.* |
|  risk_declined_count_30d | integer | *Definition: attempts in 30d with an available DECLINE_SOURCE_RISK decline. Null when unknown.* |
|  decline_rate_30d | number | *Definition: declined_count_30d / decided_count_30d; null when decided_count_30d is 0. Null when unknown.* |
|  distinct_merchant_count_30d | integer | *Definition: distinct merchant_id in 30d. Null when unknown.* |
|  distinct_device_count_30d | integer | *Definition: distinct non-null device_fingerprint in 30d. Null when unknown.* |
|  distinct_payment_method_count_30d | integer | *Definition: distinct payment method fingerprint in 30d. Null when unknown.* |

## SLA Properties
