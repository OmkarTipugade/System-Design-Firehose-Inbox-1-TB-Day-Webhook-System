# Firehose Inbox — 1 TB/Day Webhook System

**Rover System Design Challenge — Problem 2**  
**Author:** Omkar Tipugade  
**Selected approach:** S3-first ingestion
**AI Chat link:** [https://chatgpt.com/share/6b2e5de6-2fc4-83ec-92eb-6b668226ea6](https://chatgpt.com/share/6b2e5de6-2fc4-83ec-92eb-6b668226ea62)

## Table of contents

1. [Problem statement](#1-problem-statement)
2. [Requirements and assumptions](#2-requirements-and-assumptions)
3. [Understanding the scale](#3-understanding-the-scale)
4. [Why S3-first?](#4-why-s3-first)
5. [Technology stack](#5-technology-stack)
6. [System architecture](#6-system-architecture)
7. [How the system works](#7-how-the-system-works)
8. [API design](#8-api-design)
9. [Storage and database design](#9-storage-and-database-design)
10. [Duplicate prevention](#10-duplicate-prevention)
11. [Failure handling and recovery](#11-failure-handling-and-recovery)
12. [Scaling and performance](#12-scaling-and-performance)
13. [Cost and retention](#13-cost-and-retention)
14. [Security](#14-security)
15. [Monitoring](#15-monitoring)
16. [Testing strategy](#16-testing-strategy)
17. [Implementation plan](#17-implementation-plan)
18. [Trade-offs and limitations](#18-trade-offs-and-limitations)
19. [Conclusion](#19-conclusion)
20. [References](#20-references)

## 1. Problem statement

Imagine an online shopping application. After a customer pays for an order, the payment provider automatically sends a message to the shopping application saying, "Payment successful."

This automatic message is called a **webhook**. It is usually an HTTP request sent by one application to another when an event occurs.

Other examples include shipment updates, subscription renewals and order cancellations.

The challenge is to build a system that receives approximately **1 TB of webhook data per day**, avoids repeating the same business action when a webhook is retried, and saves the original events safely in Amazon S3, even when other services crash.

The most important rule in my design is:

> Save the original webhook safely in S3 before telling the sender that we have accepted it.

This document describes a proposed system design, not an already implemented or load-tested application.

## 2. Requirements and assumptions

### Functional requirements — what the system must do

- Receive webhook requests from multiple authorized providers.
- Validate requests and store their original payloads (the data sent in the request).
- Handle duplicate requests without repeating business actions.
- Process events in the background.
- Continue archiving new events when downstream services (the applications that use our events) fail.
- Recover unfinished events and support safe replay from S3.
- Record errors and processing progress.

### Non-functional requirements — how well the system should work

| Requirement | Meaning |
| --- | --- |
| Scalability | Handle 1 TB/day and sudden increases in traffic. |
| Durability | A successfully acknowledged webhook must already have a durable copy in S3. |
| Availability | Keep accepting requests during worker, queue or downstream outages, provided the API and S3 remain available. |
| Performance | Return a response promptly after a successful upload, without waiting for downstream processing. |
| Reliability | Recover from crashes and retries without repeating business effects where the destination supports idempotency. |
| Security | Accept only authorized requests and protect stored data. |

### Assumptions

- Providers supply stable event IDs that identify the same logical event across retries.
- Average webhook payload: 1 KB (1,000 bytes). A 5x peak is used for planning.
- Requests are independent unless a provider explicitly needs ordering.
- The initial design uses one AWS region, with services spread across multiple availability zones where appropriate.
- An illustrative payload retention period is 30 days after receipt, with unfinished or quarantined events retained longer until resolved.
- API response-time targets, exact provider retry windows and recovery-time targets must be agreed upon and tested.

These assumptions are not requirements provided by Rover. They make the calculations and proposed design easier to explain.

## 3. Understanding the scale

Using decimal storage units:

| Measurement | Estimated value |
| --- | ---: |
| Incoming data per day | 1 TB |
| Average throughput | 11.57 MB/s |
| Average webhook size | 1 KB |
| Incoming requests per day | 1 billion |
| Average requests per second | 11,574 |
| Assumed peak requests per second (5x) | 57,870 |
| Peak incoming payload throughput | 57.87 MB/s |
| 30 days of raw payload data | 30 TB |

Calculation:

```text
1 TB = 1,000,000,000 KB
1 day = 86,400 seconds

1,000,000,000 KB / 1 KB per event = 1 billion requests/day
1,000,000,000 / 86,400 = approximately 11,574 requests/second
11,574 x 5 = approximately 57,870 requests/second
```

Take these numbers as planning estimates, not measured capacity. If the average message grows to 10 KB, the same 1 TB/day becomes about 1,157 requests per second. Retries, HTTP headers, S3 metadata and other system operations also add overhead.

## 4. Why S3-first?

Think of a parcel delivery company. A customer hands a parcel to the company, and the company gives the customer a receipt only after safely storing the parcel in its warehouse.

Our system works in the same way:

- **NestJS API:** the reception desk.
- **Amazon S3:** the warehouse that safely stores the original parcel.
- **Amazon SQS:** the waiting list of parcels that need to be handled.
- **Background worker:** the employee who processes a parcel.
- **DynamoDB:** the register that records which parcels have already been handled.
- **Recovery service:** the employee who checks the warehouse for parcels missing from the waiting list.

### Comparing the available approaches

| Approach | How it works | Main trade-off |
| --- | --- | --- |
| PostgreSQL + workers + S3 | Save webhooks in a SQL database first. | Familiar transactions, but database writes and maintenance become difficult at very high volume. |
| SQS-first + DynamoDB + S3 | Accept webhooks into a queue first; workers archive them later. | Buffers S3 outages and may acknowledge faster, but unarchived queue messages can expire. |
| Kafka + durable event state + S3 | Write webhooks into a distributed event log. | Good for many consumers and stream processing, but more operational complexity and finite log retention. |
| **S3-first + SQS + DynamoDB** | Save the webhook in S3 first, then process it asynchronously. | Stronger protection for accepted data, but S3 is on the API request path and recovery logic is needed. |

SQS messages have configurable retention of up to 14 days [3]. A queue is not a permanent archive.

If workers stop for longer than the queue retention window, an SQS-first design can lose webhooks that were acknowledged but never archived. With S3-first, the original payload remains available for recovery, as long as it has not been legitimately deleted under the storage policy.

**My choice:** prioritize durable storage over the potential speed advantage of acknowledging from SQS alone.

## 5. Technology stack

### Core technologies

| Technology | What is it? | What is its purpose? | Why use it? |
| --- | --- | --- | --- |
| Node.js | Runs JavaScript on the server. | Run the API and background services. | Suitable for handling many network requests concurrently. |
| TypeScript | JavaScript with type checking. | Define webhook formats, interfaces and worker logic. | Improves code readability and helps catch mistakes before running the application. |
| NestJS | A backend framework. | Organize the API, providers, storage and processing modules. | Modular structure and dependency injection make the code easier to maintain and test. |
| Fastify | A lightweight HTTP framework used as the NestJS HTTP adapter. | Receive and respond to HTTP requests. | Low overhead makes it a reasonable starting point for high traffic; benchmark actual performance. |
| Amazon S3 | Managed object storage. An object is a file-like unit of stored data. | Store the original webhook before acknowledging it. | Durable, scalable storage designed for large data volumes. |
| S3 Event Notifications | A feature that reports changes to S3 objects. | Notify SQS when a webhook object is created. | Separates storage from processing, without a custom publisher on the API's critical path. |
| Amazon SQS Standard | A managed message queue. | Hold small references to stored S3 objects. | Buffers notifications, supports retries and lets workers scale separately. |
| Amazon DynamoDB | A managed NoSQL database. | Record event IDs, ownership, processing status and retry progress. | Conditional writes let workers safely compete for the same event without a separate race-prone check. |
| AWS SDK for JavaScript v3 | Libraries for accessing AWS services from code. | Upload/download S3 objects, poll SQS and update DynamoDB. | Provides a standard way to communicate with AWS APIs. |
| NestJS background workers | Programs that run outside the HTTP request. | Process queued references and recover archived events. | Reuse TypeScript models while scaling independently of the ingestion API. |

### Deployment and supporting tools

| Technology | Purpose | Why use it? |
| --- | --- | --- |
| AWS Application Load Balancer (ALB) | Share incoming HTTP requests across API instances. | A single instance does not need to handle all traffic. |
| AWS WAF (Web Application Firewall) | Filter abusive HTTP requests. | Helps protect the public API alongside application authentication. |
| Docker | Package services into containers. | Consistent development and deployment environments. |
| Amazon ECS with Fargate | Run API, worker and recovery containers in AWS. | Reduces server-management work and supports independent scaling. |
| Amazon CloudWatch | Collect logs, metrics and alerts. | Detect failures, queue delays and slow uploads. |
| OpenTelemetry | Trace requests across services. | Understand where processing is slow or fails. |
| AWS IAM | Manage permissions to cloud resources. | Give each service only the access it needs. |
| AWS KMS / Secrets Manager | Manage encryption keys and webhook secrets. | Avoid putting signing secrets in source code. KMS is optional for customer-managed S3 keys. |
| Terraform | Describe infrastructure as code. | Deploy repeatable, reviewable environments. |
| GitHub Actions | Automatically run checks and builds. | Makes changes safer and easier to review. |
| Jest | Automated unit tests. | Test individual pieces of logic. |
| Testcontainers / local AWS emulator | Optional integration testing tools. | Run small development tests; verify actual AWS behavior in a test account. |
| k6 | Load-testing tool. | Simulate incoming webhook traffic. | Measure capacity, latency and errors. |

The core backend does not require a React frontend, Redis, Kafka or a relational database. An operations dashboard can be added later.

## 6. System architecture

```mermaid
flowchart TD
    P["Webhook providers"] --> W["WAF + HTTPS load balancer"]
    W --> A["NestJS ingestion API"]
    A -->|"Validate and upload raw data"| S[("Amazon S3 raw archive")]
    S -->|"Upload confirmed"| A
    A -->|"HTTP 202 Accepted"| P
    S -->|"Object-created notification"| Q["SQS processing queue"]
    Q --> B["Background worker"]
    B -->|"Read original payload"| S
    B -->|"Claim and update event status"| D[("DynamoDB")]
    B -->|"Idempotent delivery"| C["Downstream application"]
    Q -->|"Repeated failure"| X["Dead-letter queue"]
    S --> R["Recovery service"]
    D --> R
    R -->|"Requeue unfinished events"| Q
    X --> O["Operator investigation"]
    O -->|"Approved replay"| Q
```

There are three paths:

1. **Ingestion:** receive the request, validate it, save it to S3 and respond.
2. **Processing:** receive a notification, check the event, read S3 and perform the required action.
3. **Recovery:** find archived events that have not been completed and safely schedule them again.

The first path does not wait for the other two.

## 7. How the system works

### Step 1: Receive and validate the request

A webhook provider sends an HTTP request such as:

```json
{
  "id": "evt_payment_101",
  "type": "payment.succeeded",
  "createdAt": "2026-12-23T10:00:00Z",
  "data": {
    "orderId": "order_501",
    "amount": 1000,
    "currency": "INR"
  }
}
```

The API identifies the customer account and provider from trusted configuration or credentials, verifies the provider's request signature using the original request bytes, validates the event ID and rejects unsupported payload sizes. These checks prevent invalid or unauthorized messages from entering the system.

### Step 2: Save the original webhook to S3

The API generates a unique receipt ID for this HTTP delivery. It calculates:

- An **event key** using the customer ID, provider and stable provider event ID.
- A **payload hash**, which is a digital fingerprint of the original message bytes.

The original request bytes are uploaded to the raw archive with the necessary metadata (event key, hash, receipt ID, provider and received time). The key is generated before the upload and reused for internal upload retries.

The API waits for S3 to confirm the upload. Only then does it return HTTP 202.

If the upload fails or its outcome cannot be confirmed, the API returns a retryable error. A provider retry may reach us after a successful upload whose response was lost. That is safe because the downstream event identity stays the same.

### Step 3: S3 tells SQS that an object exists

When an object is created, S3 sends an event notification to an SQS Standard queue [2].

The queue message includes the bucket name and object key, rather than the entire original webhook. A simplified example is:

```json
{
  "bucket": "firehose-inbox-raw",
  "key": "raw/7f/2026/12/23/10/event-hash/body-hash/receipt-id.json"
}
```

Actual S3 notifications use an AWS-defined JSON format, and object keys may need URL decoding [7].

The queue is now a waiting list. If the queue or processing system is temporarily unavailable, the original object is already safe in S3.

### Step 4: Check processing state in DynamoDB

A worker reads the SQS message and checks DynamoDB using the event key.

It attempts to create or claim the event record in a single conditional database operation. This ensures two workers cannot both acquire the same valid processing claim at the same time.

If the event has completed and its payload matches, skip the repeated business action. If it is unfinished, either wait for the active worker or take over after its claim expires.

### Step 5: Read and process the event

The worker downloads the saved webhook from S3, confirms its hash and sends the business operation to the destination using the stable event key as an idempotency key.

For a payment event, this might mean asking an order service to mark the order as paid.

The worker must not mark the event completed until the downstream service confirms success. If there are multiple independent destinations, track each destination separately and use its own idempotency key; mark overall completion only after all required destinations succeed.

### Step 6: Mark completion and remove the queue message

After successful processing, the worker updates DynamoDB to COMPLETED using a condition that checks it still owns the processing attempt. It then deletes the SQS message.

The S3 object is not deleted as part of processing. It remains available for auditing and replay according to the retention policy.

If deletion from SQS fails, the message may return. The worker sees the completed record and safely skips the business action. Completed matching receipts can be tagged as eligible for retention-policy expiry; the recovery service also repairs missing tags. Quarantined receipts remain protected until reviewed.

### Sequence diagram

```mermaid
sequenceDiagram
    participant P as Provider
    participant A as NestJS API
    participant S as S3
    participant Q as SQS
    participant W as Worker
    participant D as DynamoDB
    participant C as Downstream
    P->>A: Send webhook
    A->>A: Verify signature and validate
    A->>S: Save original bytes
    S-->>A: Upload successful
    A-->>P: 202 Accepted
    S-->>Q: Object-created notification
    W->>Q: Receive message
    W->>D: Claim event conditionally
    W->>S: Read and verify payload
    W->>C: Process with idempotency key
    C-->>W: Success or already completed
    W->>D: Mark completed
    W->>Q: Delete queue message
```

The notification can occur before or after the HTTP response; the two paths are independent once S3 confirms the upload.

## 8. API design

### Receive a webhook

```text
POST /v1/webhooks/:provider
```

The API resolves the customer account from the authenticated provider configuration, not from arbitrary IDs submitted in the request body.

Example success response:

```json
{
  "status": "accepted",
  "receiptId": "8ad14fdb-ff20-478a-aaa9-258fb9a14be6",
  "message": "Webhook safely archived for background processing"
}
```

| HTTP response | Meaning |
| --- | --- |
| 202 Accepted | S3 archival is confirmed; background processing may not yet be complete. |
| 400 Bad Request | Missing event ID or malformed/invalid data. |
| 401 Unauthorized | Missing or invalid authentication/signature. |
| 413 Payload Too Large | Request exceeds the supported provider limit. |
| 429 Too Many Requests | Traffic must slow down; providers should retry as their contract allows. |
| 503 Service Unavailable | Safe acceptance could not be confirmed, for example due to upload failure or temporary overload. |

Use a provider-specific maximum body size and request timeout. An illustrative initial body limit is 1 MiB, subject to provider requirements; larger bodies can still be supported because only references enter SQS. Honor providers' documented success and retry conventions; 202 is the proposed default for this design.

Optional operator endpoints can show event status and request an authorized replay. They must be protected separately from public webhook endpoints.

## 9. Storage and database design

### Amazon S3 — original webhook data

Use an S3 Standard general-purpose bucket in the chosen region. Keep it private and encrypt objects.

Example key structure:

```text
raw/{shard}/{UTC-date-and-hour}/{eventKeyHash}/{payloadHash}/{receiptId}.json
```

For example, the shard could be the first two hexadecimal characters of a receipt hash (256 possible prefixes). Time folders make it easier to find objects from a particular hour.

Use S3 conditional creation (`If-None-Match: *`) to avoid accidentally replacing an existing receipt object [4]. If a retry reports that the object already exists, verify the expected identity and checksum before accepting it as saved.

This design stores a separate raw receipt for each valid HTTP delivery, including provider retries. That preserves what arrived for auditing. It does **not** mean the same business action will run twice. If the requirement changes to storing only one physical copy per logical event, use a stable event-based object key and a separate strategy for differing payloads.

### Amazon DynamoDB — event register

DynamoDB stores small records, not the full webhook body.

| Field | Purpose |
| --- | --- |
| eventKey (partition key) | Hash of customer, provider and stable event ID. |
| payloadHash | Fingerprint of the first payload accepted for business processing. |
| objectKey | S3 location of the canonical payload. |
| status | Current processing status. |
| ownerToken | Unique code identifying the worker's current attempt. |
| leaseUntil | Time when another worker may take over an unfinished claim. |
| attempts | Number of processing claims. |
| nextRetryAt | Earliest time for another retry, when applicable. |
| completedAt | Time of successful processing. |
| lastError | Safe, non-sensitive error summary. |

A lease is a temporary claim. It prevents workers from starting the same active work, and it expires so work can recover when a worker crashes.

Use a separate record keyed by event key and conflicting payload hash (or receipt ID for malformed records) to track quarantined receipts. A quarantine is a safe holding area for events that need investigation.

### Event states

```mermaid
stateDiagram-v2
    [*] --> PROCESSING: First worker claims
    PROCESSING --> COMPLETED: Destination confirms success
    PROCESSING --> RETRY_PENDING: Recoverable failure
    RETRY_PENDING --> PROCESSING: Retry is due
    PROCESSING --> PROCESSING: Expired lease reclaimed
    PROCESSING --> QUARANTINED: Permanent failure reviewed
    RETRY_PENDING --> QUARANTINED: Retry limit reached and reviewed
    QUARANTINED --> RETRY_PENDING: Authorized replay
    COMPLETED --> [*]
```

An event stored in S3 may have no DynamoDB record before processing starts. That is expected and must not be mistaken for lost data.

## 10. Duplicate prevention

Duplicate delivery is normal in distributed systems. A sender might repeat a request because it did not receive the response, and S3/SQS notifications can also be delivered more than once.

### Example

A payment provider sends the same event three times:

| Delivery | Event ID | Result |
| --- | --- | --- |
| First | evt_payment_101 | Archive, claim and process the event. |
| Second | evt_payment_101 | Archive receipt but skip work if the original is completed. |
| Third | evt_payment_101 | Archive receipt but do not repeat the business action. |

The same stable event key is used for every retry, even though the receipt IDs are different.

### What if two workers receive the same event simultaneously?

DynamoDB supports conditional writes [5]. A worker can create a record only when its event key does not exist, or update an unfinished record only when the old lease has expired and its retry is due.

A worker renews its lease and SQS visibility timeout while working. SQS visibility timeout is the period during which a received message is hidden from other workers. Every state-changing database update checks the current owner token, preventing an old worker from overwriting a newer attempt's progress.

### What if the same event ID has different data?

Do not silently overwrite the original event or process the second version as a new payment.

Compare hashes. This design assumes retries contain identical raw bytes; a provider that changes harmless fields or formatting needs a documented, provider-specific canonicalization rule. The raw receipts are always retained. For an actual conflict, preserve the S3 object, record the conflict separately, alert an operator and suppress automatic business processing of that variant.

The first successful DynamoDB claim selects the canonical payload; notifications are not guaranteed to arrive in original send order.

### Can we guarantee exactly-once processing?

We cannot guarantee that a worker or network request runs only once. Instead, we aim for **effectively-once business effects** through idempotency, which means repeating the operation does not change the result again.

For example, an order service can save the event key and update the order within the same database transaction. Alternatively, use an external API that supports durable idempotency keys.

If a worker crashes after a payment/order action succeeds but before DynamoDB records completion, another worker may retry it. Only the destination's durable idempotency protection can prevent a second business effect in that situation.

## 11. Failure handling and recovery

| Failure | How we handle it |
| --- | --- |
| API crashes before uploading | No success response; provider retries. |
| API crashes after a successful upload | S3 still contains the event. Provider may retry; deduplication protects business effects. |
| S3 is temporarily unavailable | Retry with limits; return 503 if safe archival cannot be confirmed. Never return 202 for an unconfirmed upload. |
| SQS is unavailable or notification does not arrive | S3 remains the source of truth; recovery service schedules the missing reference. |
| SQS message expires | Recover the archived object from S3 and send a new queue message. |
| Worker crashes after claiming an event | Wait for the visibility timeout and lease expiry, then safely reclaim. |
| Worker crashes after the destination succeeds | Retry using the same idempotency key; destination returns success without repeating its action. |
| DynamoDB is unavailable | Do not process without a valid claim; retry after recovery. The original data remains in S3. |
| Downstream service is offline | Use bounded retries and backoff (increasing delay between attempts). Continue archiving new requests. |
| Repeated or permanent failure | Send the message to a dead-letter queue for investigation and record a durable quarantine disposition when reviewed. |
| Old worker resumes after its lease expires | Conditional updates reject stale ownership; the destination still needs idempotency. |
| Stored object unexpectedly missing | Stop processing, raise an alert and investigate version history or backups. Do not invent the payload. |

### Recovery service — how missing events are found

S3 notifications are designed for at-least-once delivery [2]. Configure the notification to watch only the raw-object creation prefix so that recovery or archival housekeeping does not trigger a processing loop. We still need recovery because notifications may be delayed, a queue may discard expired messages, or configuration may be incorrect.

The recovery service runs independently of normal workers:

1. Divide recent S3 objects into small groups using shard and UTC hour prefixes.
2. List objects in those groups in pages, and extract their event key and payload hash from the object key.
3. Check DynamoDB in bounded batches. A completed matching event needs no business replay. A recorded conflict or quarantined object requires review, not automatic reprocessing.
4. If an event has no record, a due retry, or an expired processing lease, send its S3 reference to SQS again.
5. Save scan progress and revisit unresolved groups. Only close a group after all relevant objects have a terminal disposition and a grace period has allowed for late uploads. Periodically rescan overlapping windows and use S3 Inventory as a deeper audit of retained objects [8].
6. If SQS is unavailable, leave the work unfinished and retry later. Duplicate sends are safe because the worker checks the event register.

Do not scan the whole archive every minute. Split the work by prefix, use checkpoints, monitor how far the scan is behind, and catch up from the last checkpoint after an outage. At this scale, recovery scans and database lookups need their own capacity and cost budget.

### Dead-letter queue (DLQ)

A DLQ is a separate queue for messages that repeatedly fail.

Operators examine the failure, correct the problem, and redrive (send back) eligible messages. A DLQ is not a permanent archive, so the raw S3 copy and durable failure state must outlive it.

Do not automatically reset all failures to pending. A permanently invalid event should be quarantined until an operator decides what to do. A duplicate DLQ message must not replace an existing successful state.

## 12. Scaling and performance

### Horizontal scaling

Horizontal scaling means running more copies of a service instead of relying on a single powerful server.

- The load balancer distributes incoming requests among API containers.
- Each API instance independently uploads new receipts to S3.
- SQS holds references while workers are busy.
- Workers and recovery containers scale separately from the API.
- Use measured request latency, upload concurrency, CPU, queue age and backlog to choose the number of containers.

### Scaling S3

At the assumed 5x peak, we might need to handle approximately 57,870 object uploads per second.

Use 256 well-distributed shard prefixes rather than putting all objects in one sequential prefix. This would average about 226 uploads per second per shard at the estimated peak, if requests are spread evenly. AWS recommends distributing high request rates across prefixes and notes that scaling is gradual [6]. This calculation is a sizing starting point, not a guaranteed capacity figure.

Use bounded concurrent uploads, reused network connections, SDK retries with jitter (a small random delay), and back-pressure to avoid overwhelming the API during temporary S3 slowdown. Do not hold unlimited queued requests in application memory.

### Scaling DynamoDB and SQS

Distribute DynamoDB records by hashed event key instead of grouping all events under one provider's ID. Use measured on-demand or provisioned capacity. Multiple state changes, retries, conflicts, batch reads and indexes add to the workload.

Use SQS Standard queues, long polling, batch receive/delete operations and bounded worker concurrency. The queue contains small references, so large webhook payloads are not copied into queue messages.

### Backlog recovery example

If traffic stays at 11,574 events per second and all workers stop for one hour:

```text
11,574 x 3,600 = approximately 41.7 million waiting events
```

If workers later process at twice the incoming rate, they can theoretically clear that backlog in another hour while accepting new traffic. Real recovery also depends on S3 reads, DynamoDB capacity, downstream limits, retries and duplicate deliveries.

The crucial difference is that those original messages were already archived before acknowledgement.

## 13. Cost and retention

At 1 KB per request, the system could create approximately a billion S3 receipt objects every day. This is not just a storage-capacity problem; the number of cloud operations matters.

| Cost driver | What increases cost |
| --- | --- |
| S3 PUT requests | One upload per accepted delivery, including provider retries. |
| S3 GET and LIST | Worker reads, verification and recovery activities. |
| S3 storage | Raw data, per-object overhead where applicable, versions and duplicate receipts. |
| SQS requests | Notifications, receives, deletes and retries. |
| DynamoDB | Reads, conditional writes, state updates and retained deduplication records. |
| ECS, networking and monitoring | Containers, load balancing, traffic, logs and traces. |

For example, the 1 KB workload implies about 30 billion object uploads in 30 days, before any internal retries. Prices depend on region, request types and configuration. Use the AWS pricing calculator with actual workload assumptions instead of claiming a fixed monthly bill.

### How to reduce costs

- Keep the original payload in S3 instead of copying it into DynamoDB and SQS.
- Batch queue and database operations where their semantics allow it.
- Avoid logging entire payloads.
- Tune the retention policy and consider safely aggregating old completed receipts into compressed files with a durable index, after confirming recovery still works.
- Measure how changing the average payload size or number of retries affects cost.

An optimization must never acknowledge data before its durable archive is confirmed.

### Data retention policy

The proposed 30-day retention is illustrative, not an assignment requirement.

- Keep raw objects needed for active processing and recovery available in an online storage class.
- Never expire unresolved or quarantined events merely because they are old.
- Use controlled lifecycle transitions or deletion only after completion is verified and the agreed retention period is satisfied (for example, tag objects eligible for expiry after a terminal disposition). Recovery verifies these tags and retries missing updates.
- Keep DynamoDB deduplication records and destination idempotency records for at least the relevant provider retry, archive replay and business retention windows.
- If an older archived event must be replayed after its idempotency record expires, require explicit review rather than assuming replay is safe.

## 14. Security

- Use HTTPS (encrypted HTTP) between providers and the API.
- Validate provider-specific webhook signatures over the original request bytes, using Secrets Manager and constant-time signature comparison where applicable.
- Use timestamp or nonce checks according to the provider's retry protocol; legitimate retries must not be rejected incorrectly.
- Keep S3 buckets private and enable block public access.
- Encrypt data at rest, using S3-managed encryption or KMS keys according to policy. If using KMS at high request rates, check quotas and costs.
- Use IAM roles with separate permissions for ingestion, worker, recovery and operator services. Ingestion should not have unrestricted delete access.
- Enable S3 versioning for accidental-change recovery, protect deletion privileges and consider additional retention protections based on the threat model.
- Validate object references from SQS against the allowed bucket and prefix. Queue policies should permit only trusted producers.
- Apply body-size limits, rate limits and abuse protection at the API entry point.
- Never log secrets, authorization headers or sensitive raw webhook bodies.
- Restrict replay controls to authorized operators and keep an audit record of replay decisions.

## 15. Monitoring

Use CloudWatch dashboards and alerts, together with structured application logs and OpenTelemetry traces.

| Metric | Why it matters |
| --- | --- |
| Accepted webhooks per second | Check real input traffic. |
| S3 upload failures and HTTP 503 responses | Identify when safe acceptance is failing. |
| API p95/p99 response latency | Show the response times below which 95% and 99% of requests fall. |
| SQS backlog and oldest message age | Understand whether workers are keeping up. |
| Completed events and duplicate count | Track processing progress and retry behavior. |
| Worker failures and lease takeovers | Detect crashes and stalled work. |
| DLQ depth and quarantined events | Identify work that needs investigation. |
| Recovery scan lag and unresolved archived objects | Find events that have not yet been scheduled or processed. |
| AWS request costs and storage growth | Detect unexpected expenses. |

Use receipt IDs and hashed event IDs to connect relevant log entries without exposing raw data. Reconcile accepted receipt counts, archive objects and logical event dispositions; raw receipt totals and unique event totals differ because retries are intentionally retained.

## 16. Testing strategy

Before claiming the design supports 1 TB/day, validate it using synthetic test data and a load-tested deployment.

| Test | Expected result |
| --- | --- |
| Valid webhook | API returns 202 only after a confirmed S3 upload. |
| Invalid signature or payload | Request is rejected; no processing is scheduled. |
| Two concurrent deliveries with the same event ID | Both receipts are recorded, but only one logical business action succeeds. |
| Same ID with different payloads | Conflict is retained and quarantined. |
| S3 upload failure | No unconfirmed success response. |
| API crash immediately after upload | Archived object remains recoverable. |
| Missing notification or expired SQS message | Recovery service requeues the object. |
| Worker crash before and after the business action | Lease recovery works; destination idempotency prevents duplicate effects. |
| Downstream outage | Ingestion continues, original data remains intact and processing recovers. |
| Stale worker resumes | Its state update fails the ownership check. |
| Load test at average and 5x peak | Record latency, capacity, rejection rates, backlog and operating costs. |

Use unit tests for validation and state transitions, integration tests for S3/SQS/DynamoDB behavior, and load tests for performance. A small local prototype is useful, but it cannot prove production capacity or all AWS failure behaviors.

## 17. Implementation plan

The requested deliverable is a Markdown design document. The following is an optional implementation roadmap if a proof of concept or real service is built later.

| Phase | Goal |
| --- | --- |
| 1. Project setup | Create the NestJS/TypeScript project, separate API and worker modules, configuration and validation. |
| 2. Ingestion | Verify webhook signatures, generate receipt metadata, upload to S3 and enforce the acknowledgement rule. |
| 3. Processing queue | Configure S3 notifications, SQS Standard queue, DLQ and worker polling. |
| 4. Deduplication | Implement conditional DynamoDB claims, ownership checks, leases and downstream idempotency. |
| 5. Recovery | Build time/shard-based archive reconciliation and controlled replay. |
| 6. Deployment | Define AWS infrastructure in Terraform and run independent Docker containers on ECS Fargate. |
| 7. Verification | Add monitoring, failure tests, security checks and realistic load tests. |

Suggested repository structure, if implemented:

```text
firehose-inbox/
├── README.md
├── src/
│   ├── ingestion/
│   ├── storage/
│   ├── queue/
│   ├── workers/
│   ├── event-state/
│   ├── recovery/
│   └── config/
├── infrastructure/
├── tests/
└── Dockerfile
```

## 18. Trade-offs and limitations

- **API latency:** the API waits for an S3 write rather than just a queue write. The actual latency needs benchmarking.
- **Storage dependency:** if S3 is unavailable, the API cannot safely acknowledge new events. It must ask the provider to retry.
- **Small objects:** millions or billions of object writes can be costly. Retention and aggregation require careful design.
- **Recovery:** saving a payload and notifying a queue are separate operations. Notifications alone are not our complete recovery plan.
- **Duplicate delivery:** SQS and S3 notifications may be duplicated. The design depends on durable event state and idempotent destinations.
- **Ordering:** this design does not promise global event order. If an application needs strict ordering for one entity, introduce a per-entity ordering strategy.
- **Regional disasters:** the initial single-region design does not guarantee zero loss after a region-wide disaster. Cross-region replication with a defined recovery point and recovery time can be considered, but asynchronous replication does not provide zero-loss regional failover.
- **Scope of durability:** a 202 confirms a successful S3 archive write. It does not promise that the business action has already finished or that data will survive deletion, expired retention or every possible disaster.

## 19. Conclusion

The S3-first approach fits this challenge because a webhook is safely archived before its sender receives a successful response.

NestJS receives and validates messages. Amazon S3 saves their original contents. SQS distributes background work. DynamoDB coordinates duplicate-safe processing. Workers and a recovery service allow the system to recover when processing fails.

The key decisions are to make S3 the durable source of truth, use at-least-once messaging with idempotent business operations, and recover unfinished work from the archive instead of relying entirely on temporary queue messages.

Although this design is intended to handle large volumes, the actual performance, retry requirements, operational cost and availability guarantees must be validated before production deployment.

## 20. References

Official AWS documentation used for this design:

1. [Amazon S3 — Overview and consistency model](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html)
2. [Amazon S3 — Event notifications](https://docs.aws.amazon.com/AmazonS3/latest/userguide/EventNotifications.html)
3. [Amazon SQS — Message quotas and retention](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-messages.html)
4. [Amazon S3 — Conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)
5. [Amazon DynamoDB — Conditional PutItem](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_PutItem.html)
6. [Amazon S3 — Performance design patterns](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html)
7. [Amazon S3 — Event message structure](https://docs.aws.amazon.com/AmazonS3/latest/userguide/notification-content-structure.html)
8. [Amazon S3 — Inventory](https://docs.aws.amazon.com/AmazonS3/latest/userguide/storage-inventory.html)
