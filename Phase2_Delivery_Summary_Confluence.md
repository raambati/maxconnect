# Management Console Phase 2 - Delivery Summary

**Components built, final rules from Daryll, Gemma's test analysis, and position against Andrew's original design**

| | |
|---|---|
| **Page status** | Draft for review |
| **Last updated** | 2 December 2026 |
| **Author** | Rajesh |
| **Reviewers** | Andrew (architecture), Daryll (rules and priority framework), Gemma (testing) |
| **Environment** | Dev (AWS account 919484652802, eu-west-2). Amazon Connect UAT instances (account 124355661661) are read through a cross-account role |
| **Mode** | **Shadow only. Every decision is recorded with `actioned: false`. Nothing acts on live, and no agent is moved.** |
| **Repository / pipeline** | `AC_MC_Phase2`, pipeline `Management_Console_Phase_2` (Terraform, module `AC_Lambda`) |
| **Related ticket** | Azure DevOps 70136 - Confirm Phase 2 scope, rules and acceptance criteria |

> **Contents:** insert the Confluence *Table of Contents* macro here.

---

## 1. Summary

Phase 2 takes the Management Console from showing what is happening to **recommending where an available agent should go**. Andrew's high-level design (15 July 2026) set the shape: calculate demand, work out who can help, rank queues, and decide MOVE or REMAIN with a full audit trail. This page records what has been built since, the rules we have received from Daryll, how Gemma has tested it, and where we stand against that original design.

**Where we are**

- The decision engine runs end to end in shadow mode. For an agent who becomes available, it finds the queues they can support on other Amazon Connect instances, checks which have fresh contacts waiting, ranks them using Daryll's priority framework, applies the guard rails, and returns MOVE or REMAIN with the reasons.
- **87 queues** are scored from Daryll's CX Rules Matrix, including all three layers of his framework: vulnerability, client priority, and the operational modifier (daily and month-to-date demand against caps).
- **Gemma's 12 Gherkin tests all pass**, and the **7 Layer 3 (demand) tests all pass**. Test runs are logged and visible in the dashboard's Decision Log.
- The **Custom CCP integration, automatic movement and a live demand-count feed are not built.** These are the main gaps against Andrew's original plan.

**Headline numbers**

| Measure | Result |
|---|---|
| Queues scored from Daryll's matrix | 87 (6 more are waiting for tiers) |
| Gemma's Gherkin tests | 12 of 12 pass |
| Layer 3 demand tests | 7 of 7 pass |
| Logged suite (Gherkin and Layer 3 together) | 19 cases; 15 passed on first run, the other 4 explained and being rerun (section 6.4) |
| Decisions that acted on a live agent | **0** (shadow mode) |

---

## 2. Andrew's original architecture (High-Level Design v0.1, 15 July 2026)

### 2.1 Purpose and boundary

Phase 2 extends the Console from estate-wide monitoring into decision support and dynamic agent allocation, in three independent stages: **Demand Calculator**, **Supply Calculator and Rules Engine**, **Dynamic Agent Allocation**.

> **Core principle.** The Management Console allocates *available agent capacity* to an Amazon Connect instance. Amazon Connect still allocates *contacts to agents* within that instance. The Console never transfers a contact, reserves a contact, or moves an agent who is handling a contact.

Two further principles set the scope for the October release:

- **Routing-profile membership defines queue eligibility.** There is no separate skills matrix. If a queue is in the agent's routing profile, they can support it.
- **The Console does not trust the browser.** Identity, capabilities and destination URLs come from trusted configuration, never from the request.

### 2.2 Logical components in the design

| # | Component | Role in the design |
|---|---|---|
| 1 | Telemetry ingestion | Queue and agent state from each Connect instance |
| 2 | Demand Calculator | Pressure score (0-100) per queue |
| 3 | Demand state store | Latest scores, components, rankings (DynamoDB) |
| 4 | Agent availability request API | Called by the Custom CCP when an agent becomes available |
| 5 | Supply Calculator and Rules Engine | Evaluates the agent, queue demand, protections and rules |
| 6 | Configuration and rules store | Rules, capabilities, instance mappings, queue metadata |
| 7 | Decision store | Full record of every allocation decision |
| 8 | Custom CCP | Sends the request and loads the returned instance URL |

### 2.3 Design stages

| Stage | Scope |
|---|---|
| **1 - Demand visibility** | Demand algorithm, DynamoDB state, ranking, console view. No decisions |
| **2A - Rules simulation** | Availability requests, rules engine, protections, **simulation-only decisions** |
| **2B - Controlled decisioning** | Real responses for selected agents and services |
| **3 - Dynamic agent allocation** | Automatic CCP redirection, expanded with feature flags |

### 2.4 Operational protections in the design

Minimum home-service capacity, pressure differential, minimum demand threshold, sustained demand, agent cooldown, maximum movement frequency, destination stability, stale-data protection, manual override, and a fail-safe that keeps the agent where they are when anything is uncertain.

---

## 3. What has been built

### 3.1 Architecture as built

```
Amazon Connect instances (Bureau, Mind, GamStop, King's Trust, ...)
        |  agent and queue events
        v
 agent_event_processor (Phase 1, extended by Andrew)  -->  agent-state table
 queue-state feed                                    -->  queue-state table
        |
        |   Static rules from Daryll's CX Rules Matrix
        v
 priority_calc  <--  queue priority config table (87 queues)
        |------------------------------>  priority-scores table
        |
 Demand counters table (day and month call counts)    [feed not yet built]
        |
        v
 supply_calc  (shadow mode)
   agent lookup by email -> eligible queues on OTHER instances -> queue-state
   -> filters -> ranking (priority x operational modifier) -> guard rails
   -> MOVE or REMAIN -> decision log
        |
        v
 mc-dev-decision-log  -->  return_decision_log endpoint  -->  Console "Decision Log" page
```

### 3.2 Component register

| Component | Name | What it does | Status |
|---|---|---|---|
| Agent and queue telemetry | `agent_event_processor`, agent-state and queue-state tables | One shared table across all instances, each record tagged with its `instanceId`. Extended to store the agent's email (`Username`) and eligible queues | **Done** (Andrew deployed the fix; verified on live records) |
| Demand: queue pressure | `mc-dev-queue-pressure-calc`, `mc-dev-queue-pressure` | Scores each queue 0-100 from live queue data | **Built, under review** (section 3.4) |
| Agent availability | `mc-dev-agent-eligibility` | Given an email, returns every queue the agent can support across all instances | **Done** |
| Priority framework | `priority_calc`, queue priority config table, priority-scores table | Scores queues from Daryll's static layers | **Done** (87 queues) |
| Operational modifier (Layer 3) | Inside `supply_calc`, plus `demand-counters` table | Reduces a queue's score when its daily or month-to-date calls exceed its caps | **Built and tested.** The live feed that fills the counters is **not built** |
| Supply calculation | `mc-dev-supply-calc` | Decides MOVE or REMAIN for an available agent | **Done in shadow mode** |
| Decision log | `mc-dev-decision-log`, `return_decision_log`, Console Decision Log page | Stores and displays every decision with its guard rails and candidates | **Done** |
| Test tooling | Seed and suite scripts, test workbooks | Repeatable tests and evidence | **Done** (section 6) |
| Custom CCP integration | - | Receives the decision and loads the target instance | **Not started** |

### 3.3 Data foundation (Phase 1 pipeline, extended)

- **One table, all instances.** `macp-uk-mgmt-dev-agent-state` holds records from every Connect instance side by side, each tagged with `instanceId`. The unification happens when records are written, not when they are read.
- **The email is the identity.** An agent has one record per instance they can work on, so eligibility combines every record for that email. One real agent holds four routing profiles across four instances at once.
- **Defects found and fixed along the way:** the original code read the email and queue list from the wrong place in the Connect event; queue ARNs had to be converted to queue IDs to match queue-state; agents' personal queues are filtered out; a hidden zero-width character pasted into an instance ID made the Lambda silently match no agent (now stripped, and an unknown instance returns a clear 400 listing the agent's instances).

### 3.4 Demand: queue pressure

- `mc-dev-queue-pressure-calc` scores every voice queue 0-100 from four signals: queue depth (35%), oldest contact age (35%), agent shortage (20%) and queued workload (10%). Bands run Normal, Low, Medium, High, Critical.
- Run against all **213 real queues**: 213 calculated, 0 failed, 213 written, consistent across repeated runs.
- **Review outcome with Daryll (early October).** In its simplest form, demand is one call sitting unanswered in one queue. It does not need a capped, weighted score; ranking is what the priority framework does. Direction agreed: simplify demand, keep only what is genuinely needed (for example contacts waiting and oldest contact age), and consider setting values per queue.
- **How supply uses demand today.** Following Gemma's input, contacts waiting is a yes/no test (at least one fresh contact), and the oldest wait is a tie-break. The supply decision ranks by the priority score, not the 0-100 pressure score.
- **Still to confirm:** whether the pressure calculation runs on a schedule, and the formula check against the Lambda source.

### 3.5 Priority framework (`priority_calc`)

- Config for each queue lives in a priority config table: vulnerability score, SLA tier, client value tier, journey stage, daily cap.
- `priority_calc` computes the static score and writes it to the priority-scores table: **a vulnerability score of 40 or more is Mandatory Priority** (score equals the vulnerability score; later layers skipped); otherwise **vulnerability x SLA x client value x journey stage**, rounded to two decimals.
- Queue names are held under one canonical key (lower case, symbols replaced with underscores), because Daryll's matrix uses spaces and Amazon Connect uses underscores.
- **87 queues** are loaded from the final CX Rules Matrix. Results reproduce Daryll's totals, for example Carers_UK_Tel 13 x 1.5 x 0.9 x 0.2 = **3.51**, and the Mind and Hourglass queues score **40 (mandatory)**.
- During the load, 48 old-format duplicate config rows were found and removed, because they would have overwritten the new scores at random and dropped some daily caps.

### 3.6 Supply calculation (`supply_calc`)

**What it does for one available agent**

1. Looks up the agent by email (and instance, when the agent is on several).
2. Lists the queues the agent can support on **other** instances.
3. Reads the latest queue state for those queues.
4. Filters out queues with no queue state, non-voice queues, nobody waiting, stale state (older than 180 seconds), and queues without a priority score.
5. Ranks what is left: mandatory priority first, then final score (high to low), then oldest wait (longest first).
6. Applies the guard rails, and returns MOVE or REMAIN.
7. Writes the decision to the decision log (shadow, not actioned), unless it is a dry run.

**Guard rails**

| Guard rail | What it checks |
|---|---|
| Agent is routable | The agent is in an available, routable state |
| A queue this agent can support has contacts waiting | At least one candidate queue on another instance has fresh voice contacts waiting |
| No equal or higher priority queue under pressure where the agent is now | The agent's home queues are not at least as important as the best target |
| Home team is configured | The home team has headcount, status and flex configuration |
| Flexible capacity | Agents already lent out plus this move stays within the team's cap |

**Flex cap.** The cap is a share of the home team's headcount that may be lent out: `floor(headcount x min(flexFraction, diversion limit for status))`. Diversion limits by home-team status: Surplus 20%, Comfortable 15%, Managed 10%, High Constraint 5%, Critical Constraint 0%. The decision records the working in plain words, for example "Mind: headcount 10 x 15.0% (Comfortable) = 1 agent(s) may be lent out, 0 already out, this move makes 1".

**Layer 3: operational modifier.** For each candidate queue, the day's calls are compared with the **daily cap**, and the month's calls with the **month-to-date cap (daily cap x calendar day of the month)**:

| Calls as share of cap | Modifier |
|---|---|
| up to 100% | 1.0 |
| up to 110% | 0.95 |
| up to 120% | 0.85 |
| up to 130% | 0.70 |
| over 130% | 0.50 |

The **lower** of the day and month modifiers applies, and the final score is the static score multiplied by it. Mandatory queues keep their vulnerability score and skip the modifier. Days and months start at 00:00 UK time, and the modifier is calculated at decision time. A "call" is anything that entered the queue, including answered calls and those waiting now.

**Visibility.** Every result carries instance **names** (for example Mind (UAT), Bureau (UAT)), a `pressureQueues` block showing which queues are under pressure and where (home or other instance), and each candidate's `demand` working: caps, call counts, both modifiers, which one applied, and a plain-English note.

**Test modes.** `dryRun` returns the decision without writing it. In a dry run, a `scenario` block can supply fake queue contents, demand counts and an as-of date for both other-instance and home-instance queues. Unknown names are reported in `scenario.unmatched`. The scenario block is rejected when the run is logged, so test data can never appear as a real decision.

### 3.7 Decision log and Console page

- Every non-dry run writes a record: decision, reason, target, candidates, all guard rails with measured and required values, the estate picture at that moment, and `actioned: false`.
- `return_decision_log` is a read-only endpoint (filter by agent, MOVE or REMAIN, date range; newest first).
- The Console's **Decision Log** page lists every decision and opens a detail view with the guard rail table and candidate queues. The `demand` working is visible in the detail view as raw data.
- The aim, as Gemma described it, is that the log shows **what was possible at that moment**: each decision can be judged on whether it was the best choice given what the system knew then.

### 3.8 Infrastructure and delivery

- **Terraform** (module `AC_Lambda`), deployed through the Azure DevOps pipeline using an OIDC role and an S3 backend. New this phase: `demand_counters` table, extra environment variables and IAM permissions for `supply_calc` (instance names, demand counters), and the decision-log module.
- **Environment variables on `supply_calc`:** agent-state, config, decision-log, priority-scores, queue-state, instance-details and demand-counters tables; `MAX_QUEUE_STATE_AGE_SECONDS` 180; `DEMAND_TIMEZONE` Europe/London; `MODIFIER_COMBINE` LOWEST; `MANDATORY_BYPASSES_FLEX_CAP` false.
- **Encryption:** customer-managed KMS keys. Every Lambda that touches an encrypted table needs Decrypt and GenerateDataKey permissions.
- **Standing practice:** strip hidden characters from pasted code and commands before deploying (a repeated cause of silent failures).

---

## 4. Final rules received from Daryll

**Source documents:** Demand vs Supply Rules framework (Draft 1, 8 September 2026), revisions of 17 September, and the updated workbook of November (red tabs **CX Rules Matrix** and **Framework v2**), which is the current reference.

### 4.1 Layer 1 - Customer priority (vulnerability)

Vulnerability is a property of the **line**, not an assessment of the individual caller.

| Level | Score |
|---|---|
| Critical | 50 |
| High | 40 |
| Moderate | 13 |
| Low | 10 |
| None | 0 |

A score of **40 or more makes a queue Mandatory Priority**. It keeps its vulnerability score as its queue score and skips the operational modifier.

### 4.2 Layer 2 - Client priority (static)

| Factor | Values |
|---|---|
| SLA tier | VIP 2.5, High 2, Standard 1.5, Flexible 1, Best Endeavours 0.5 |
| Client value | Five tiers: 1.5, 1.2, 0.9, 0.6, 0.3 |
| Journey stage | Onboarding 1, Renewal 0.8, Existing High 0.6, Existing Low 0.4, Exiting 0.2 |

**Static score = vulnerability x SLA x client value x journey stage** (multiplied; Daryll's matrix and Gemma both confirm this). Example: 13 x 1.5 x 0.9 x 0.2 = **3.51**.

### 4.3 Layer 3 - Operational modifier

Daily cap per queue (column N of the matrix). Month-to-date cap = daily cap x calendar day of the month. Bands are those in section 3.6. **Final score = static score x the lower of the day and month modifiers.** The matrix covers 97 rows in seven client groups (Bureau 66, GamStop 8, Mind 6, King's Trust 6, RBL 5, Evergreen 5, CTW Lancashire 1).

### 4.4 Guard rails and resource flow

- **Ring-fencing:** dedicated client teams keep 80% and can release up to 20%; specialist or accredited resource is 100% protected; strategic clients are client-specific.
- **Diversion limits** by home-team status: Surplus 20%, Comfortable 15%, Managed 10%, High Constraint 5%, Critical Constraint none.
- **Exception triggers** that can override limits: critical customer risk, major service incident, regulatory or contractual exposure, business continuity event, executive priority event.
- **Resource flow:** dedicated campaigns are the source of flexible capacity and Bureau is the main destination; flex agents are cross-trained on specific Bureau clients (which is what each agent's routing profile already expresses). Version one moves dedicated to Bureau; movement happens only under pressure.
- **Automation path:** recommendation (shadow) first, autonomous once the business trusts it, escalation layers later.

### 4.5 Where Daryll's input is still needed

| # | Item | Why it matters |
|---|---|---|
| 1 | Day and month modifiers: the matrix says the **lower of the two** applies; the Framework v2 note says that when the month-to-date modifier is active the day defaults to Normal | Built as the lower of the two. A single setting switches rule |
| 2 | Many daily caps are marked **interim** (a lot are 1 or 3) | Low caps make the surge modifier apply almost immediately |
| 3 | Six queues have **no tiers**: Coventry and Warwickshire (Tel, VM), Independent Guidance Line (Tel, VM), NewLife_Tel, RainyDayTrust_Tel | They have no score, so they cannot be ranked |
| 4 | Whether guard rails apply to Mandatory Priority moves | One urgent call on a critical line could be blocked by a pressure-gap rule |
| 5 | Minimum staffing: a percentage of what (assigned, rostered today, or available now)? | Gives very different real numbers |
| 6 | Cooldown, 30-minute review window, reason codes and decision tiering | Not yet defined |
| 7 | Voice scope: voicemail, outbound protection, non-voice cover | May shrink the flexible pool |

---

## 5. Gemma's testing: analysis and how we responded

### 5.1 Her 15 scenarios (October)

| Testable now? | Count | Scenarios |
|---|---|---|
| Yes | 3 | Non-productive status (5), "lost in the noise" (11), identical priority scores (14) |
| Partly | 4 | Minimum numbers per contract (1), stale agent state (3), latency (4), daily cap reached (10) |
| No | 8 | Short availability window (2), voicemail and outbound protection (6), skills order (7), MC as routing-profile master (8), queues starting earlier (9), concurrency (12), forecast demand (13), coverage alert (15) |

**Findings from that work, and what happened to them**

| Finding | What it means | Status |
|---|---|---|
| Mind team configuration missing | Every run stopped at "home team configured" | **Closed**: first MOVE produced on 2 November |
| Queue ARNs against queue IDs | No queue matched | **Closed** |
| Hidden character in `instanceId` | Silent mismatch, wrong queue counts | **Closed** (stripped; unknown instance returns 400) |
| Tie-break when score and wait are equal | Order depended on list order | **Partly**: score then longest wait is now the confirmed rule; a further tie-break is still undefined |
| Chat and WhatsApp queues pass the voice filter | The source tags every queue as voice | **Open**: needs real channel from the routing profile |
| Duplicate queue names across instances | Share one score | **Partly**: canonical keys for the matrix; queue-ID keying still to do |
| Freshness: Gemma asked for a 20-second limit | Currently 180 seconds | **Open**: to be measured against real snapshot refresh |
| Agent-state age not checked | Routable decision could rest on old state | **Open** |
| Daily-cap handling | Only a manual score change was possible | **Addressed by Layer 3** (section 3.6) |

### 5.2 The 12 Gherkin tests (6 November onward)

We converted Gemma's 12 Gherkin scenarios into a workbook with payloads, expected results and plain-English explanations, set up test agents, and ran each as a dry run. **All 12 pass.** Gemma confirmed that a REMAIN counts as a pass for tests 2, 6, 8 and 12.

| # | Scenario | Result |
|---|---|---|
| 1 | Bureau agent, supports Mind; Mind queue under pressure | MOVE to Mind_Info_Tel |
| 2 | Supports GamStop; a Mind queue is not on her list | REMAIN (queue shown as unmatched) |
| 3 | Supports Bureau and GamStop; GamStop queue waiting | MOVE to GamStop |
| 4 | GamStop and Mind both waiting; she supports only GamStop | MOVE to GamStop (Mind unmatched) |
| 5 | Equal scores; Mind waited longer | MOVE to Mind (longest wait decides) |
| 6 | Supports only Bureau; Mind waiting | REMAIN |
| 7 | Home queue is under pressure | REMAIN (home-pressure rail) |
| 8 | Agent offline | REMAIN (routable check fails) |
| 9 | Mind agent, home queue under pressure, GamStop waiting | REMAIN (home-pressure rail); GamStop-only control MOVEs |
| 10 | Supports only Mind_Info_Tel | REMAIN |
| 11 | Mind score higher than GamStop; GamStop waited longer | MOVE to Mind (score beats wait) |
| 12 | No eligible queues | REMAIN |

Tests 7 and 9 initially failed to show the home-pressure behaviour because the deployed code predated it; redeploying and restoring the Mind team to Comfortable fixed both.

### 5.3 Gemma's feedback from the calls, and what we did

| What Gemma said | What we did | Status |
|---|---|---|
| Instance IDs mean nothing; show names | Instance names read from the instance-details table; `currentInstanceName` and target `instanceName` returned, for example Mind (UAT), Bureau (UAT) | **Done, verified in the Console** |
| Which queue is building pressure? | Added a `pressureQueues` block: each queue, its instance, home or other, score and demand working | **Done** |
| The diversion limit is confusing | Flex cap now explained in words, including headcount, percentage, status and lent-out count | **Done** |
| "A ranked candidate queue exists" reads backwards | Renamed to "A queue this agent can support has contacts waiting" and "No equal or higher priority queue under pressure where the agent is now" | **Done**. Older log rows keep the old wording |
| Do not pull an agent away while the home queue is under equal or higher pressure | Added a priority-aware home-queue guard rail (tests 7 and 9) | **Done** |
| The log should tell the story of what was possible, including REMAIN | Full facts stored for every decision; filter by MOVE and REMAIN in the Console. Production is expected to be mostly REMAIN, since few agents work on multiple instances | **Done**. A summary of REMAIN reasons is an optional extra |
| Operational layer (demand against caps) | Built Layer 3: daily and month-to-date modifiers, mandatory skip, a counters table, and dry-run overrides | **Built and tested**; live feed pending |
| The static score must be multiplied, not added | Confirmed multiplicative throughout; the earlier suggestion of a sum was withdrawn | **Done** |
| Vulnerability values 50, 40, 13, 10, 0 | Loaded into the priority config | **Done** |
| Mandatory Priority keeps its vulnerability score and skips the modifier | Implemented | **Done** |
| A call is anything that entered the queue | Counter design counts every contact that enters the queue | **Design done; feed not built** |
| Lowest modifier wins; day and month start at 00:00 UK time | Implemented, with a setting if Daryll prefers the Framework v2 note | **Done** |
| Test 11 wording; test 5 ties; one waiting contact is "under pressure" | Wording updated; equal scores go to the longest wait; at least one fresh contact makes a queue a candidate | **Done** |

---

## 6. Test evidence

### 6.1 Test levels

| Level | What it proves | Result |
|---|---|---|
| Local tests with mock tables | Calculation logic, edge cases, mandatory skip, name normalisation, scenario overrides, the seed scripts | All pass |
| Dry runs in dev (no logging) | Every Gherkin and Layer 3 case against deployed Lambdas | All pass |
| Priority score run in dev | 87 queues calculated, written, none failed; scores match the matrix | Pass |
| Logged runs in dev | The Console shows real decisions, including the demand working | Pass |

### 6.2 Layer 3 demand tests

GamStop General Enquiries has a static score of 2.7 and a daily cap of 22 (month cap 396 on 18 November).

| Test | Situation | Final score | What it proves |
|---|---|---|---|
| L3-A | Within both caps | 2.7 | No change |
| L3-B | Month to date 108.6% | 2.565 | Month modifier 0.95 |
| L3-C | Day 113.6% | 2.295 | Day modifier 0.85 |
| L3-D | Both over, month worse | 1.35 | The lower modifier wins (0.5) |
| L3-E | Both over, day worse | 1.35 | The lower modifier wins (0.5) |
| L3-F | Empathy 3.51 with 5 calls against a cap of 3 | GamStop 2.7 beats Empathy 1.755 | Demand changes the ranking |
| L3-G | No demand data | Empathy 3.51 | Control: static order stands |

### 6.3 What the logged runs add

Dry runs prove the calculation but leave nothing in the log. We therefore built a **suite runner** that, for each case, seeds fresh queue state and demand counters, invokes the Lambda within a second or two (before the live feed overwrites the rows), checks the result against the expected outcome, and cleans up afterwards. Each case then appears in the Decision Log with its guard rails and demand working. One logged MOVE, for the "within both caps" case, showed 5 of 5 guard rails passed with the demand block visible in the detail view.

### 6.4 First logged-suite run

15 of 19 cases passed first time. The four that failed (L3-B to L3-E) did so because counter rows left over from an earlier manual demo were treated as real data and left alone, so those cases ran against 15 and 300 calls instead of their own figures. The suite behaved as designed. After clearing the leftover rows, the four cases are rerun. **Update this section with the rerun result.**

---

## 7. Position against Andrew's original plan

**Status key:** **DONE** built and tested in dev; **PARTIAL** some of it built; **DIFFERENT** delivered in another form, with the reason; **NOT STARTED**.

### 7.1 Components

| Original design | Status | Notes |
|---|---|---|
| Telemetry ingestion | **DONE** | Phase 1 pipeline extended to capture email and eligible queues. Freshness against Gemma's 20-second ask is not yet measured |
| Demand Calculator | **PARTIAL / DIFFERENT** | Built and run on 213 queues. Daryll's review simplified the intent. Supply now ranks on Daryll's priority score, with demand expressed as caps in Layer 3 |
| Demand state store | **DONE** | `queue-pressure` table; plus a new `demand-counters` table |
| Agent availability request API | **PARTIAL** | Supply is called with an email (and instance) and returns a decision. The request and response shapes are close to the design but not identical, and there is no authentication or idempotency yet |
| Supply Calculator and Rules Engine | **PARTIAL / DIFFERENT** | Built and tested in shadow. Rules are in code and configuration tables, **not** the generic versioned JSON rules engine the design describes |
| Configuration and rules store | **PARTIAL** | Team configuration, priority config and scores exist. No versioned, published rule sets; the rules endpoint is not started |
| Decision store | **DONE** | Full facts, candidates, guard rails and reasons stored. No movement outcome because there is no CCP |
| Custom CCP integration | **NOT STARTED** | Stage 3 |

### 7.2 Stages

| Stage | Status |
|---|---|
| 1 - Demand visibility | **Largely done.** Scores are stored and viewable; the formula is under review |
| 2A - Rules simulation | **Done.** Shadow mode, dry runs and scenario overrides are in place and tested |
| 2B - Controlled decisioning | **Not started** |
| 3 - Dynamic allocation | **Not started** |

### 7.3 Operational protections

| Protection in the design | Status | How it is handled today |
|---|---|---|
| Minimum home-service capacity | **DIFFERENT** | Flex cap by home-team status and headcount, plus the home-pressure guard rail. A live minimum-available-agents count is not built |
| Pressure differential | **DIFFERENT** | Priority-aware rule: the target must outrank the agent's home queues |
| Minimum demand threshold | **DONE** | At least one fresh voice contact waiting (confirmed by Gemma) |
| Sustained demand | **NOT STARTED** | |
| Agent cooldown | **NOT STARTED** | Daryll flagged a flat timer does not suit an urgent single call |
| Maximum movement frequency | **NOT STARTED** | |
| Destination stability | **NOT STARTED** | |
| Stale data protection | **PARTIAL** | Queue state older than 180 seconds is ignored. Agent-state age is not checked |
| Manual override | **NOT STARTED** | |
| Fail-safe: remain when uncertain | **DONE** | Any failed guard rail returns REMAIN. Behaviour when a dependency is down is not yet tested |

### 7.4 Rule evaluation sequence

| Step | Status |
|---|---|
| Validate request | **PARTIAL** (email and instance validated; no authentication, freshness or idempotency) |
| Load agent context | **PARTIAL** (home team, eligible queues; no movement history or schedule) |
| Load candidate destinations | **DONE** |
| Apply exclusions | **DONE** (no queue state, not voice, nobody waiting, stale, no score) |
| Apply ranking rules | **DONE** (mandatory, score, oldest wait) |
| Resolve ties | **PARTIAL** (longest wait; no further deterministic tie-break) |
| Produce decision | **DONE** |
| Record decision | **DONE** |

### 7.5 Key architectural decisions in the design

| Decision | Status |
|---|---|
| Demand pre-calculated, not synchronous | **Followed.** Supply reads stored scores and states |
| DynamoDB for demand state and decisions | **Followed** |
| Deterministic, explainable scoring | **Followed.** Every decision shows its working |
| AHT represents queued workload | **Under review.** Not used in supply ranking |
| Rules as versioned structured configuration | **Not yet.** Rules sit in code and tables |
| Simulation before movement | **Followed.** Everything is shadow |
| Custom CCP carries no allocation logic | **Not applicable yet** |
| Safe default is to remain | **Followed** |
| Every decision explainable and auditable | **Followed.** This is the strongest area |

### 7.6 What was added beyond the original design

- **Daryll's three-layer priority framework** (customer vulnerability, client priority, operational modifier) as the ranking engine.
- **Daily and month-to-date demand caps** as the demand input, with a counters table.
- **Decision-log working** that Gemma can read (names, pressure queues, flex cap in words).
- **Test harness** that lets a business tester run repeatable cases, with evidence in the Console.

---

## 8. Open items and risks

### 8.1 Open items

| # | Item | Owner | Why it matters |
|---|---|---|---|
| 1 | **Live demand-count feed.** Which event marks a contact entering a queue? | Rajesh / Andrew | Until built, the operational modifier is 1.0 in live runs |
| 2 | Day and month modifier combination rule | Daryll / Gemma | The matrix and Framework v2 disagree |
| 3 | Interim daily caps | Daryll | Low caps make the modifier trigger immediately |
| 4 | Six untiered queues | Daryll | Cannot be scored |
| 5 | Freshness: 20 seconds (Gemma) against 180 seconds (current) | Rajesh / Andrew | Measure real snapshot refresh first |
| 6 | Channel classification: chat and unsuffixed voice queues | Rajesh | Chat could be treated as voice |
| 7 | Stale agent-state guard and agent-state age in the log | Rajesh | Routable decision could rest on old data |
| 8 | Minimum staffing definition and live availability count | Daryll | Protects the home team |
| 9 | Per-agent opt-out for voicemail and outbound work | Daryll / Gemma | Protects agents who must not be moved |
| 10 | Mandatory Priority in the supply path in AWS | Rajesh | The priority scores are verified (40 for Mind and Hourglass); the supply handling has been tested locally only |
| 11 | Pressure calculation: schedule and formula check against source | Engineering | Never confirmed |
| 12 | Information Security exception for using production data in non-production testing | Rajesh / ISO | The form is drafted; the standard and approver are to be confirmed |
| 13 | Dashboard presentation of the `demand` working (currently raw data) | Console front end | Gemma needs to read it quickly |
| 14 | Acceptance criteria and scope sign-off (ticket 70136) | Rajesh / Daryll / Gemma | Needed before moving beyond shadow |

### 8.2 Risks

| Risk | Mitigation |
|---|---|
| Rules stay in code and tables, not versioned configuration | Agree a rules store and versioning approach before Stage 2B |
| Production will be mostly REMAIN (few agents work on several instances), which may look like the system is not working | Set expectation: the log shows "the art of the possible"; add a REMAIN-reasons summary |
| Test and live data mix in the log | Filter by agent email; tag test runs; clean up seeded data |
| Pasted code and commands carry hidden characters | Strip them before every deploy and run |
| Daryll's open rules change the calculation | Settings (such as `MODIFIER_COMBINE`) keep changes small |

### 8.3 Suggested next steps

1. Daryll and Gemma review sections 4 and 5; decide items 2 to 4 in section 8.1.
2. Agree the source of the demand-count feed and build it.
3. Measure snapshot freshness and settle the 20-second question.
4. Complete the rerun of the Layer 3 logged cases and record it in section 6.4.
5. Agree rules storage and versioning with Andrew, then plan Stage 2B.

---

## 9. Appendix

### 9.1 Reference identifiers (dev and UAT)

| Item | Value |
|---|---|
| Dev account | 919484652802 (eu-west-2) |
| Amazon Connect UAT account | 124355661661 (read through a cross-account role) |
| Bureau (UAT) | `decdaa49-797c-4783-ab3f-8fa195bfb6b3` |
| Mind (UAT) | `354ed575-0151-4fc8-ac36-c4393ef35f8b` |
| GamStop (UAT) | `a61e433d-0b3c-46d6-b6cc-2cc9f3f6c6c3` |
| King's Trust (UAT) | `7fe6fe83-4c33-444e-abd8-635388d56324` |
| Instance details table | `macp-uk-mgmt-dev-instance-details` |
| Demand counters table | `mc-dev-demand-counters` |
| Priority config table | `mc-dev-queue-priority-config` |
| Priority scores table | `mc-dev-priority-scores` |
| Decision log table | `mc-dev-decision-log` |

### 9.2 Glossary

| Term | Meaning |
|---|---|
| Shadow mode | Decisions are calculated and recorded but nothing acts on a live agent |
| Dry run | A decision is calculated and returned but not written to the log |
| Mandatory Priority | A queue with vulnerability 40 or more; ranks first and skips the modifier |
| Static score | Vulnerability x SLA x client value x journey stage |
| Operational modifier | Layer 3 multiplier from daily and month-to-date demand against caps |
| Flex cap | The number of agents a home team may lend out |
| Home pressure rail | Guard rail that stops a move when the agent's home queue is at least as important |

### 9.3 Supporting material

- Gemma Gherkin Test Plan workbook (tests, expected and actual results, rules, loaded queue scores, open questions)
- Supply Calc Test Log workbook (October to November runs, 15 scenarios, findings)
- Daryll's CX Rules Matrix and Framework v2 workbook; Demand vs Supply Rules document
- Andrew's Management Console Phase 2 High-Level Design v0.1
- Information Security exception request (draft)
