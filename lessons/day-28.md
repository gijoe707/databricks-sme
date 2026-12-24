# Day 28: Leadership rounds, resume and negotiation

**Time:** 6 hours. Lesson 90 min, stories 120 min, capstone presentation 60 min, resume 45 min, drills 45 min (SQL 55–56, Python 55–56)

## Outcomes

You have eight prepared stories, a two-minute and a ten-minute project presentation, a revised resume, and a negotiation plan with numbers that you can defend.

## Why it matters

At this level, several candidates pass the technical rounds. The offer goes to the person whom the hiring manager trusts with an unclear problem, a difficult colleague and an expensive decision. The amount of the offer depends on the level at which they place you, and on whether you negotiate.

## Lesson

### What leadership rounds measure

| Theme | Question behind the question |
|---|---|
| Ownership | Do you finish things that are not formally yours? |
| Judgement | How do you decide without complete information? |
| Influence | Do people follow you without being told to? |
| Conflict | Do you disagree openly and then commit? |
| Learning | Do you recognise your own mistakes? |
| People | Do others become better near you? |

### Structure: STAR, with two changes

Situation, Task, Action, Result is a good frame. For senior roles:

- Keep Situation and Task to **20%** of the time. Interviewers want your decisions.
- Add **Alternatives** ("I considered… and rejected it because…") and **Learning** ("today I would…").

Say "I" for what you did and "we" for what the team did. If everything is "we", the interviewer cannot evaluate you. If everything is "I", you appear difficult to work with.

### The eight stories

Prepare each as five lines, not as a script. One story can serve several questions.

1. A project you led from an unclear request to a result
2. A production incident that you handled
3. A technical decision that you got wrong
4. A disagreement with someone senior
5. A cost, speed or reliability improvement with numbers
6. A person you helped to grow
7. A time you said no, or reduced the scope
8. Something you built that others now use

**Numbers.** Use only real ones. If you do not remember, say "about", and explain how you know. Interviewers check with "How did you measure that?" An invented number ends the interview.

### If your experience is with another platform

You are a senior developer who is moving into Databricks. Say so with confidence:

> "I've built and operated distributed systems for nine years. In the last months I have gone deep into Databricks: I built an end-to-end lakehouse with CDC, streaming, governance and CI/CD, and I can show you the repository. What transfers directly is how I design for failure, test and operate. What is new to me is the scale of your data, and I would like to learn from your team there."

Replace the parts that do not fit you. **Never present the capstone as a customer project.** It is a strong signal as what it is: proof that you learn quickly and complete things.

Connect past work to the topic: a message queue with retries is idempotency; a sharded database is partitioning and skew; a release process is CI/CD for data.

### Presenting the capstone

**Two minutes** (for "Tell me about something you built"):

1. The problem in one sentence, from the user's view
2. The architecture in three sentences
3. The hardest part and your decision
4. One number and one thing you would change

**Ten minutes** (for a deep dive): problem and requirements (1), architecture (2), CDC and SCD2 (2), a failure that you created on purpose and its recovery (2), governance and CI/CD (1), cost (1), what you would do differently (1). Part 2 contains both versions as text.

### Resume

For each role, three to five lines in this form: **what you did, how, and which effect it had.**

| Weak | Strong |
|---|---|
| Worked on Spark pipelines | Rebuilt a nightly Spark load as incremental CDC; run time fell from 5 h to 35 min *(use your real figures)* |
| Responsible for data quality | Introduced quarantine and reconciliation for 40 feeds; finance closes the month 2 days earlier |
| Knowledge of Databricks, Kafka, Azure, Python, SQL… | Skills grouped: *built in production / used in projects / basic* |

Two pages at most. Put Databricks, Delta Lake, Unity Catalog, Structured Streaming and Azure services in the text where they are true, because recruiters search for them. Link the capstone repository, and label it as a personal project. Remove everything that you would not want to be asked about.

### Certifications

The Databricks Data Engineer Professional exam has 60 scored questions in 120 minutes and costs USD 200. Microsoft's DP-750 covers Azure Databricks data engineering. They open doors with recruiters and consulting companies. In product companies, they rarely decide. If you have only one more week, use it for system design practice rather than for a certificate.

### What does the market pay?

Public numbers differ widely, because they mix companies, levels and types of pay. Read in December 2026:

| Source | What it shows |
|---|---|
| [Payscale](https://www.payscale.com/research/IN/Job=Senior_Data_Engineer/Salary), senior data engineer, India | Base pay with a median around ₹20 lakh; 90th percentile around ₹40 lakh |
| [OwnYourCareer](https://www.ownyourcareer.in/careers/data-engineer/salaries) | Senior (6+ years) typically ₹28 to 42 lakh per year |
| [Levels.fyi](https://www.levels.fyi/es/companies/databricks/salaries/software-engineer/locations/india), software engineers at Databricks, India | Median total compensation about ₹75 lakh (all levels, not data engineering) |
| [Futurense](https://futurense.com/blog/data-engineer-salary-in-india) | A range up to ₹80 lakh or more for senior specialists at product companies or capability centres |

These are self-reported or published by companies with their own interests. The honest conclusion: **₹60 lakh is above what most senior data engineers in India are paid.** It is realistic in a smaller group of employers: product companies, well-funded start-ups, some global capability centres and the platform vendors. It often includes stock and bonus. So choose the target companies first. The same interview performance at a different company can mean half the amount.

### Total compensation

"60 LPA" is not one thing. Compare offers with one table:

*Python · Tested*

```python
def yearly_value(base, bonus_pct, bonus_likelihood, stock_total, vest_years, stock_haircut, joining=0, years=4):
    """Average yearly value in lakh over `years`. The haircut reflects that shares can fall or may not be sellable."""
    bonus = base * bonus_pct * bonus_likelihood
    stock = stock_total / vest_years * (1 - stock_haircut)
    return round(base + bonus + stock + joining / years, 1)

offers = {                                  # invented offers, all advertised as "about 60 LPA"
    "Service company, high variable":  dict(base=42, bonus_pct=.43, bonus_likelihood=.6, stock_total=0, vest_years=4, stock_haircut=0),
    "Listed product company":          dict(base=44, bonus_pct=.10, bonus_likelihood=.9, stock_total=48, vest_years=4, stock_haircut=.15),
    "Private start-up":                dict(base=45, bonus_pct=0, bonus_likelihood=0, stock_total=60, vest_years=4, stock_haircut=.7),
}
for name, o in offers.items():
    print(f"{name:34s} cash base {o['base']} lakh, realistic yearly value {yearly_value(**o)} lakh")
```

**Output (from an actual run)**

```text
Service company, high variable     cash base 42 lakh, realistic yearly value 52.8 lakh
Listed product company             cash base 44 lakh, realistic yearly value 58.2 lakh
Private start-up                   cash base 45 lakh, realistic yearly value 49.5 lakh
```

Ask about each component: fixed base, variable (percentage paid in the last two years), stock (type, vesting schedule, what happens when you leave), joining bonus (and the period in which you must return it), provident fund and gratuity inside or outside the figure, notice period, and working model.

> India's four labour codes took effect on 21 November 2025. Among other things, basic pay must form at least half of total remuneration for the wage calculation. This can change deductions and the monthly amount, although the total stays equal. Rules of individual states were still in progress in the sources read. Ask the employer for a calculation of your monthly net pay. [WTW summary](https://www.wtwco.com/en-eg/insights/2025/12/india-long-awaited-labor-codes-in-effect).

### Negotiation

1. **Prepare three numbers:** your target, your minimum, and the point where you walk away. Decide them before the first call.
2. **Do not name a number first**, if you can avoid it: "I'd like to understand the level and scope first. What range is planned for this role?"
3. If a number is required, name a **range with a reason**, whose lower end you would accept: "Based on the scope and comparable offers, I'm looking at 58 to 66 in total."
4. **Current salary.** You may decline: "I would prefer to discuss the value of this role." If you do answer, tell the truth. Offer letters and payslips are checked.
5. **Another offer** is the strongest argument. Time your processes so that offers arrive in the same two weeks. Never invent one.
6. **Negotiate once, completely:** level, base, stock, joining bonus, start date. Not a new point each day.
7. **Level before money.** A higher level changes salary range, stock and future raises.
8. Be friendly and precise: "I'd like to join. If we can reach X, I'll sign this week."
9. Get everything in writing before you resign.

**Notice period.** Ninety days is common in India and shortens your list of employers. Find out early whether a buy-out is possible, and who pays for it.

### Questions that you ask

- "What must be true in six months for you to say that this hire was right?"
- "What was the last serious incident, and what changed after it?"
- "How much of the week goes into operation, and how much into new work?"
- "Which decision about the platform would you like to make again?"

The answers tell you whether you want the job.

## Learn by example

**Problem.** *"Tell me about a conflict with a colleague."*

**Naive answer.** "I usually have no conflicts. Once a colleague wanted to use another tool, but I explained why mine was better, and he agreed."

**What goes wrong.** It shows no self-reflection, no understanding of the other side, and it sounds invented.

**Improved answer** (invented example, for structure only):

> "Our analytics lead wanted streaming for all pipelines. I thought that would triple our operating effort. *(situation, 15 seconds)* I first asked which decisions needed fresh data. It turned out to be two of thirty reports. *(I listened first)* I proposed streaming for these two and triggered runs for the rest, with a cost estimate for both options. She disagreed about one more pipeline, and she was right: I had not known about a customer commitment. So we did three. *(changed my mind)* We reviewed the numbers after a month. *(result, with a measure)* What I learned: I had gone into the first meeting with a solution instead of a question. Now I ask for the decision behind the request first. *(learning)*"

**Why it works.** Two reasonable people, a method, a concession, a measurable end and a lesson.

## Lab

1. Write your eight stories in five lines each. Two hours. This is today's most important task.
2. Record "Tell me about yourself" in 90 seconds: today, the way here, why this role. Listen to it once.
3. Present the capstone in 2 and in 10 minutes to a person or a camera.
4. Rewrite your resume with the table above.
5. Make a list of 15 target companies in three groups: dream, fit, practice. Start interviews with the practice group.
6. **Check:** each story contains a decision, a number and a learning.

## Decision table

| They ask about… | Tell story… |
|---|---|
| Ownership, ambiguity | 1 or 8 |
| Pressure | 2 |
| Failure, self-criticism | 3 |
| Conflict, courage | 4 or 7 |
| Impact | 5 |
| Leadership without authority | 6 or 8 |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| Five minutes of background | No structure | Two sentences of situation, then your decision |
| "We" throughout | Modesty | "The team did X; my part was Y" |
| A failure that is a strength | Fear | A real mistake, with consequences and change |
| Low offer accepted at once | No preparation | Three numbers in advance; ask for a day |
| Criticism of the last employer | Frustration | Say what you are looking for |

## Check yourself

**1. (Recall) Which two elements extend STAR for senior roles?** Alternatives and learning.

**2. (Recall) Which share of the time belongs to the situation?** About 20%.

**3. (Recall) What do you negotiate before money?** The level.

**4. (Applied) "What is your current salary?"** Redirect to the value of the role, or answer truthfully.

**5. (Applied) How do you present the capstone?** Openly as a personal project, with architecture, a hard decision and a failure that you recovered.

**6. (Applied) An offer consists of 45% variable pay. What do you ask?** Which percentage was paid in the last two years, and on which conditions.

**7. (Scenario) You have an offer with a deadline on Friday. Your favourite company decides in two weeks.** Tell the favourite openly and ask them to accelerate. Ask the first for an extension. Do not sign with the plan to withdraw.

**8. (Scenario) The interviewer says, "You have never used Databricks in production."** Agree, show what you did, what transfers, and how you would handle the first 60 days.

## Interview questions

**1. Tell me about yourself.**
*Strong answer:* Ninety seconds: what you do now and at which scale, two turning points, why this role is the logical next step. End with a hook to your best project.
*Follow-up:* "Why data engineering now?" A real reason that comes from your work.
*Weak answer:* A resume read aloud from the year of graduation.

**2. Describe a decision that you got wrong.**
*Strong answer:* "I chose … because … The assumption … was wrong. I noticed it when … It cost us … I told …, and we corrected it by … Since then I check … before I decide."
*Follow-up:* "Why did you not notice earlier?" Have an honest answer.
*Weak answer:* "I work too much."

**3. How do you raise the quality of a team?**
*Strong answer:* "By making the good way easy: templates, tests in CI, small reviews within a day. I pair on the difficult parts, and I let others lead the design while I ask questions. The measure is how much works when I am on holiday."
*Follow-up:* "What about a colleague who does not improve?" Clear expectations, support, a period of time, and an honest conversation with the manager.
*Weak answer:* "I review everybody's code."

**4. How do you prioritise if everything is urgent?**
*Strong answer:* "By consequence and deadline: customer impact, legal dates, dependencies of others. I make the trade-off visible: 'If we do A this week, then B moves to the 15th.' The decision belongs to the person who owns the priorities, but they need the options from me."
*Follow-up:* "And if they insist on both?" Show the capacity, offer a reduced version of one.
*Weak answer:* "I work longer."

**5. Why should we hire you for this level?**
*Strong answer:* "You need someone who can take this migration from start to end. I've done the comparable parts: … and … Here is what I would do in the first 30 days. My gap is …, and I would close it by …"
*Follow-up:* "What do you expect from us?" Clear ownership, access to decision makers, honest feedback.
*Weak answer:* "I am hard-working and a team player."

## Recap

- Decisions, alternatives, numbers and learning.
- The capstone is a personal project, and that is fine.
- ₹60 lakh depends on the employer as much as on you.
- Compare realistic yearly value, not the advertised number.
- Level first, then money, then in writing.

**Sources:** Linked in the text. [Databricks Data Engineer Professional exam](https://www.databricks.com/learn/certification/data-engineer-professional). Interview advice in this lesson is experience-based judgement, not research.
