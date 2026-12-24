# Day 30: Gap closing and final revision

**Time:** 3 hours. Self-assessment 30 min, gap closing 75 min, revision sheet 30 min, drills 59–60 and logistics 45 min

## 1. Repeat the self-assessment (30 minutes)

Answer the 12 questions from Part 0 aloud, one minute each, before you read the reference points.

| # | Question | A 2-point answer contains |
|---|---|---|
| 1 | What happens between `df.count()` and a number? | Plan, optimiser, stages at shuffles, tasks, partial counts, final sum on one partition |
| 2 | One task takes 40 minutes, others 20 seconds? | Skew: check records and shuffle read of the task; hot key, NULLs; broadcast, AQE, salting, separate handling |
| 3 | ACID on object storage? | Immutable files plus ordered log; atomic creation of a commit; snapshot reads; optimistic concurrency |
| 4 | Watermark: what does it do, and not? | Limits state and decides when a window closes; does not drop late rows immediately, does not order |
| 5 | MV or streaming table? | MV: result always equals the query, handles updates; ST: each row once, append sources |
| 6 | Update before its insert? | Sequence column, compare per key, upsert, tombstones; AUTO CDC |
| 7 | Read one table in Unity Catalog? | `USE CATALOG`, `USE SCHEMA`, `SELECT` |
| 8 | Prove physical deletion? | Delete in all layers, purge, vacuum after retention, history as evidence, copies outside |
| 9 | Serverless to storage behind a firewall? | NCC private endpoint, or perimeter with service tag; not VNet rules |
| 10 | Which job caused the cost increase? | `billing.usage` with `list_prices` by validity, per job, compared by period; volume, rate or runs |
| 11 | Pipeline for 500 million events a day? | About 5,800/s average, peak factor, GB per day, latency requirement decides |
| 12 | A decision that you got wrong? | Real, with consequence, correction and changed behaviour |

Compare with your score from Day 1. The target is 20 of 24. Every 0 or 1 goes on the gap list.

## 2. Close the gaps (75 minutes)

Use the same method for each topic, 20 to 25 minutes:

1. Read only the **Recap** and the **Common mistakes** table of the lesson.
2. Explain the topic aloud to an imaginary junior colleague.
3. Answer the five interview questions of the lesson without looking.
4. Write down one sentence that you will use in the interview.

If more than three topics are on the list, take those with the highest weight:

| Priority | Topics | Why |
|---|---|---|
| 1 | Days 3, 5, 6 | In almost every technical round |
| 2 | Days 10, 12, 26 | Separate senior from mid-level |
| 3 | Days 15, 16, 24 | Often missing in other candidates |
| 4 | Days 17, 21, 23 | Depend on the company |

## 3. Final revision (30 minutes)

Read the last-24-hours sheet in Part 6 once. Then close the document. New topics on the last evening lower your confidence more than they raise your knowledge.

## 4. Interview-day checklist

**The day before**

- Read the job description again. Mark three requirements, and connect one story to each.
- Read about the company: product, size, and what the data team publishes.
- Prepare three questions for them.
- Test camera, microphone, screen sharing and editor. Have a second internet connection ready.
- Put water, paper and pen beside you. Go to bed on time.

**In the interview**

- Repeat the question in your own words before you answer.
- Say your structure first: "Three points: …".
- One-minute answer, then ask: "Shall I go deeper?"
- If you do not know: "I haven't used that. I would expect …, because … I would verify it by …"
- Correct mistakes openly.
- In coding, talk about edge cases before the interviewer does.

**Afterwards, within one hour**

- Write down all questions you remember. They will come again.
- Note one thing that worked and one to change.
- Send a short thank-you message, with one concrete reference to the conversation.

## 5. After the course

| Week | Do |
|---|---|
| 5 | Three interviews at companies from the practice group. Repeat the mock from Day 29 |
| 6 | Interviews at good fits. One new design per day, 20 minutes |
| 7–8 | Dream companies. Bring the offers into the same period |
| Always | Read the monthly release notes of Azure Databricks for 20 minutes. This keeps you current better than any course |

**A final word on expectations.** Thirty days make a strong developer well prepared for Databricks interviews. They do not replace production experience, and you should not claim that they do. What you have is a broad and precise foundation, a complete project, and the ability to explain decisions. In the first year of the job, the rest follows.

## Recap

- Measure again, then work only on gaps.
- No new topics on the last evening.
- Structure, honesty and questions win more than a perfect fact.
- Write down every question after every interview.

**Sources:** Days 1 to 29 of this document.
