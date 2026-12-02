# Exercise 8: The crash report, live

## 1. Decision: Architecture B — alert early, correct later

What was built: one Spark Structured Streaming query with a **30 s watermark** and
output mode: "update". It sends an alert to crash_alerts as soon as a user has
3 severe crashes in a 10-second interval, and a new version of that alert every
time a late crash changes the count.

```python
def start_query():
    records = read_stream().withWatermark("event_time", "30 seconds")
    return write_alerts(crash_report(records), mode="update")
```

**Why B:**
- **A (wait)** would make every alert final but slow: an alert could only be sent
  once the 30 s watermark passed the end of the interval, so the delay would be more than 30 s and the on-call engineer's 20 s target would fail.
- **C (Lambda)** needs two systems (stream + batch job),
  two code paths for the same logic, and the alerts and the report can disagree
  until the batch runs.( too much work)
- **B** serves both tasks with one query. The first alert is fast, and late
  records still correct the count because the 30 s watermark keeps the state
  long enough. (not as much work to implement as C but better than A)

**What it costs:**
- **Nobody waits** for the first alert, but the alert is **not final**: a count of
  3 may later become 4 or 5.
- **Every reader of `crash_alerts` must deduplicate** by (interval, user):
  - the **pager** pages only the first message per problem and ignores the rest;
  - **ops_view** keeps only the **latest** version of each problem.
- Messages can also be **repeated** after a restart (the Kafka sink is
  at-least-once), so deduplication is needed even without late data.
- Alerts and report cannot disagree about *which* problems exist, only about the
  **count**, until the last update arrives.
- B relies on lateness being bounded: a record later than the watermark would be dropped for good.
## 2. Our query in Spark

### Micro-batches and alert delay
![img_2.png](img_2.png)
![img_5.png](img_5.png)
- Batches take btw 1–1.5 s. That's the base delay of an alert in update mode: an alert is written in the micro-batch where the count reaches 3, so it leaves about one batch after the 3rd crash arrives, without waiting for the watermark. That's why p50 is only 0.5–0.9 s.
- The early peak of up to about 5 s is probably the restarted query catching up on records that piled up while it was down.
- The slow tail (p95 16.6–20.2 s) has two causes:
  - for some problems the 3rd crash was itself a late record (up to 30 s late), so the problem could only be detected once that record arrived;
  - after the restart, the query first had to catch up on the backlog: batches of up to ~5 s, because records kept arriving at 2,000/s while the query was down and Spark processes only ~300 records/s faster than they arrive (2,372 vs 2,078 records/s).
- The **Global Watermark Gap** 31–35 s: the 30 s watermark plus 1–5 s processing lag. ~40 s right after the restart, while catching up. The watermark trails
  the newest event time by 30 s. Our alerts do not wait for it. It only decides
  when state is removed and when records count as too late.

### State: what the query keeps and loses
![img_3.png](img_3.png)
![img_4.png](img_4.png)

- **Keeps:** one count per (10-second interval, user) in the **state store**:
  between about 2,000 and 2,700 rows.
- Old intervals are **removed** once the watermark passes their end.
  the total rises as new intervals fill up, then drops whenever the watermark passes old intervals.
- Updated State Rows, about 100–300 per batch, are the counts that changed. the rows update mode writes to crash alerts. The spike to ~780 at the start is the catch-up after the restart.
- 0 rows were dropped by the watermark: since late records are at most 30 s late, nothing was lost, which is why the operations team got 100 %

### Checkpoint and restart
![img_1.png](img_1.png)

- 72 micro-batches over 1 min 24 s, reading about 2,078 records/s (the check writes 2,000/s, plus the backlog from the downtime).
- On restart, Spark read the checkpoint: the Kafka offsets (where it stopped reading) and the state store (the counts so far). It continued where it stopped; no count was lost (100 % correct in both runs).
- The query had written the alerts of its last micro-batch to Kafka before recording that batch as done in the checkpoint. After the restart it ran that batch again and wrote those alerts a second time (15 and 26 repeats in our two runs).
- **Like Exercise 7:** the checkpoint behaves like the state-file architecture: the job keeps its progress (offsets + state) separately from its output. Writing the output and saving the progress are two steps, so a crash between them gives duplicates, not losses

## 3. The pager
The pager turns the messages in `crash_alerts` into one page per problem. It
ignored:
 
| Ignored | Run 1 | Run 2 | Why B produces it |
|---|---|---|---|
| updates (new count, same problem) | 124 | 142 | `update` mode sends a new version whenever a late crash changes the count |
| repeats (written again after the restart) | 15 | 26 | the restarted query re-ran a micro-batch whose alerts were already written |
| **messages → pages** | **800 → 661** | **803 → 635** | |
 
**Without its `if`**, the on-call engineer would get a page for every message:
**800 pages for 661 problems** in run 1, i.e. 139 extra pages for problems
already reported (e.g. one page at count 3, another at count 4, another at
count 5 for the same user and interval).

## 4. Output of `check_all`

**Run 1:**
 
```
 1 s  query started; writing 2,000 live records/s into `logs`
         watch it in the Spark UI (http://localhost:4040 -> Structured Streaming) and the topic crash_alerts in Kafka UI
   47 s  the query stopped right after writing alerts (simulated crash)
   49 s  query restarted from its checkpoint
  131 s  260,000 records written (13,014 late); waiting until the query has processed them
 
THE CHECK: 260,000 log records in 130 s, 13,014 of them late (by up to 30 s);
           your query was stopped once and restarted from its checkpoint.
THE TRUTH: 661 problems (a user with more than 2 severe crashes in one 10-second interval) in 8 intervals,
           counted over every record written, late ones included.
 
ON-CALL ENGINEER: a page at most 20 s after the interval ends, for 95 % of the problems
  delay of the page after the interval ends             p50 0.9 s · p95 20.2 s        NOT MET
  problems paged                                        661 of 661 (100.0 %)
  messages in crash_alerts → pages                      800 → 661
    ignored: repeats (written again after the restart)  15
    ignored: updates (a new count, same problem)        124
 
OPERATIONS TEAM: a correct report, at least 99 % of the rows right, late records included
  rows correct (right problem, right count)             661 of 661 (100.0 %)          MET
    missing: a problem not in the report                0
    wrong count                                         0
    extra: in the report, but not a problem             0
  read from                                             ops_view(messages)
 
RESULT: on-call engineer NOT served (p95 20.2 s, needs ≤ 20 s) · operations team served (100.0 % correct, needs ≥ 99 %)
```
 
**Run 2:**
 
```
 2 s  query started; writing 2,000 live records/s into `logs`
         watch it in the Spark UI (http://localhost:4040 -> Structured Streaming) and the topic crash_alerts in Kafka UI
   46 s  the query stopped right after writing alerts (simulated crash)
   48 s  query restarted from its checkpoint
  132 s  260,000 records written (13,014 late); waiting until the query has processed them
 
THE CHECK: 260,000 log records in 130 s, 13,014 of them late (by up to 30 s);
           your query was stopped once and restarted from its checkpoint.
THE TRUTH: 635 problems (a user with more than 2 severe crashes in one 10-second interval) in 8 intervals,
           counted over every record written, late ones included.
 
ON-CALL ENGINEER: a page at most 20 s after the interval ends, for 95 % of the problems
  delay of the page after the interval ends             p50 0.5 s · p95 16.6 s        MET
  problems paged                                        635 of 635 (100.0 %)
  messages in crash_alerts → pages                      803 → 635
    ignored: repeats (written again after the restart)  26
    ignored: updates (a new count, same problem)        142
 
OPERATIONS TEAM: a correct report, at least 99 % of the rows right, late records included
  rows correct (right problem, right count)             635 of 635 (100.0 %)          MET
    missing: a problem not in the report                0
    wrong count                                         0
    extra: in the report, but not a problem             0
  read from                                             ops_view(messages)
 
RESULT: on-call engineer served (p95 16.6 s, needs ≤ 20 s) · operations team served (100.0 % correct, needs ≥ 99 %)
```
 
**Result:** the operations team is always served (100 % correct). The on-call
engineer was served in two runs (p95 15.6 s and 16.6 s) but missed the target
by 0.2 s in one run (p95 20.2 s). The p95 sits close to 20 s because the
slowest 5 % of pages come from late 3rd crashes and from the catch-up after the
restart, and both vary from run to run. B meets the requirement, but with a
small margin; a longer outage or less processing headroom would push p95 above
20 s. A shorter trigger interval or more Spark resources (faster catch-up)
would increase the margin.