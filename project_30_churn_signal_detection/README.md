# Project 30: Customer Churn Signal Detection

## Difficulty: Hard
## Time Limit: 120 min

## Scenario
A subscription-based retail platform is losing 8% of customers monthly. The retention team needs real-time churn risk scoring based on behavioral signals — login frequency drops, support ticket spikes, email unsubscribes, and cancellation starts. Early detection enables targeted intervention before the customer actually churns.

## Problem Statement
Build a PySpark Structured Streaming pipeline that reads customer behavior events from Google Pub/Sub, computes rolling 7-day engagement features per customer, scores churn risk, and outputs risk assessments with recommended intervention actions.

## Input Schema
| Field | Type | Description |
|-------|------|-------------|
| event_id | string | Unique event identifier |
| customer_id | string | Customer identifier |
| event_type | string | Event type (login/purchase/support_ticket/unsubscribe_email/cancel_start/app_open/review) |
| channel | string | Channel (web/mobile/email/phone) |
| session_duration_sec | int | Session duration in seconds (0 for non-session events) |
| days_since_last_purchase | int | Days since customer's last purchase |
| loyalty_tier | string | Loyalty tier (bronze/silver/gold/platinum) |
| event_time | timestamp | Event timestamp |

## Pub/Sub Configuration
- **Project ID:** `your-gcp-project-id` (replace with yours)
- **Topic:** `spark-30-churn-signals`
- **Subscription:** `spark-30-churn-signals-sub`

## Requirements
1. Maintain rolling 7-day engagement state per customer using `flatMapGroupsWithState` or equivalent.
2. Compute `risk_score` (0-100) based on weighted signals:
   - No login in 7 days: +30 points
   - Support ticket filed: +15 per ticket (max +45)
   - Email unsubscribe: +20
   - Cancel start: +40
   - days_since_last_purchase > 30: +20
   - Declining session duration trend: +10
3. Classify `risk_level`: low (0-25), medium (26-50), high (51-75), critical (76-100).
4. Track `signals_triggered` as an array of signal names.
5. Recommend actions: low="monitor", medium="send_offer", high="personal_outreach", critical="retention_team_escalation".
6. Handle late data up to 5 minutes late.

## Expected Output Schema
| Field | Type | Description |
|-------|------|-------------|
| customer_id | string | Customer identifier |
| risk_score | int | Churn risk score (0-100) |
| risk_level | string | Risk classification |
| signals_triggered | array[string] | Active risk signals |
| recommended_action | string | Suggested intervention |
| loyalty_tier | string | Customer's loyalty tier |
| last_event_time | timestamp | Most recent event |
| assessment_time | timestamp | When assessment was generated |

## Evaluation Criteria
| Criteria | Weight | Description |
|----------|--------|-------------|
| Correctness | 40% | Accurate risk scoring and signal detection |
| Stream handling | 25% | Proper stateful processing with rolling 7-day window |
| Code quality | 20% | Clean scoring model, modular signal extraction |
| Fault tolerance | 15% | State checkpointing, handling customer with sparse events |

## Constraints
- Use PySpark Structured Streaming (not DStreams)
- Read from Google Pub/Sub using spark-sql-pubsub connector
- Handle late data arriving up to 5 minutes late
- Output mode: update

## Hints (optional, reveal if stuck)
<details>
<summary>Hint 1</summary>
Use `groupByKey` on customer_id followed by `flatMapGroupsWithState` to maintain per-customer state across micro-batches.
</details>
<details>
<summary>Hint 2</summary>
Store the last 7 days of events in state. On each update, expire events older than 7 days, recompute signals, and emit a new risk assessment.
</details>
