# Week 11 Assignment

The code for this assignment can be found in the chess.py file and the actions_vs_transform.py file. Most of the assignment is done in chess.py while the actions_vs_transform.py file is just for question 3.

## Dataset Description and Source

This project uses the **[Kaggle Chess Games dataset](https://www.kaggle.com/datasets/arevel/chess-games)**, which contains detailed information on over a million online chess matches.  
Each record includes:
- **Player details:** names, Elo ratings, and rating changes.  
- **Game metadata:** event name, date, time, and termination reason.  
- **Game characteristics:** ECO code, opening name, and time control format.  
- **Outcome information:** final result (`1-0`, `0-1`, or `1/2-1/2`).  

The dataset was read from a CSV file (`chess_games.csv`) into Spark with an explicit schema and early column pruning to minimize unnecessary data loading.  
All analyses were executed in **PySpark**, utilizing DataFrame transformations and SQL queries for scalable parallel computation.

I couldn't upload the csv file to github because it was too large but this is the data I used to do my analysis. I have the csv file in my local, just not in the github repo.

---

## Performance Analysis

The Spark pipeline showcases how **lazy evaluation** and **query optimization** combine to achieve efficient distributed computation. All transformations—such as filtering, feature creation, and joining with the ECO lookup—were **defined lazily**, meaning Spark built a logical plan without executing it until an action (e.g., `.count()`, `.write()`, `.toPandas()`) triggered computation. This design ensures Spark can optimize the entire execution DAG before launching tasks, reducing redundant scans and computation.  

The **Catalyst optimizer** and **Adaptive Query Execution (AQE)** played central roles in optimizing query plans. The `.explain()` outputs (shown in the screenshots) confirm the use of `AdaptiveSparkPlan`, `HashAggregate`, and `BroadcastHashJoin` nodes—indicating that Spark automatically applied predicate pushdown, column pruning, and runtime-optimized joins. Small tables, such as the ECO lookup, were **broadcasted** across worker nodes, eliminating shuffle overhead and accelerating joins. Additionally, Spark dynamically adjusted shuffle partition sizes at runtime (`isFinalPlan=false`), which helped handle uneven data distributions and prevent executor bottlenecks.  

Finally, the pipeline implemented **data partitioning and caching strategies** for scalability and reuse. Writing the output in **Snappy-compressed Parquet** format, partitioned by `Year` and `Speed`, enabled efficient predicate pushdown and faster query retrieval. Range-based repartitioning reduced small files, while caching demonstrated Spark’s ability to reuse memory-resident partitions across repeated actions. Overall, the system achieved high parallelism and I/O efficiency, allowing complex multi-million-row aggregations—such as win rates, draw rates, and rating advantage curves—to execute smoothly within Spark’s distributed framework.

I have attached the screenshots that show the output of the explain() function and also the screenshots from the Spark website when running the chess.py file. There is also a pdf file in this repository that shows the diagram as well.

The screenshots below show:

| Screenshot | Description |
|-------------|-------------|
| **Query Execution Plans** | Captured `.explain()` outputs for all major queries (Q1–Q3), showing Catalyst’s optimized physical plans. |
| **Successful Pipeline Execution** | Confirmation of end-to-end pipeline completion |
| **Query Details / Spark UI** | Spark UI DAG screenshots visualizing optimized stages, broadcast joins, and partition operations. |

![Physical Plan Part 1](physical_plan_1.png)
![Physical Plan Part 2](physical_plan_2.png)

![Spark Website Screenshot1](spark1.png)
![Spark Website Screenshot2](spark2.png)
![Spark Website Screenshot3](spark3.png)

---

## Key Findings from Data Analysis

## Q1 — Average Elo and Draw Rates by Speed

**Findings:**
- The **highest average ratings** appear in **bullet** and **blitz**, suggesting stronger players favor fast formats online.  
- **Draw rates remain low** (3–6%), showing most games end decisively—common in online environments.  
- The **Elo gap** between players is consistent across speeds (~140–150).  

---

## Q2 — Termination Patterns by Speed

**Findings:**
- **Most games (75–85%)** end normally (resignation or checkmate).  
- **Time forfeits** are the second most common, ranging from 15–25% depending on speed.  
- **Abandoned or rule-related** outcomes are extremely rare (<1 per 1000).  

These results show that even in fast-paced online play, players generally finish games decisively rather than timing out.

---

## Q3 — Rating Advantage Curves (Win Rate by Elo Difference)

**Findings:**
- Win rate **increases steadily** with Elo difference for all speeds.  
- At **0 Elo**, White wins ~54–56%, confirming a small first-move edge.  
- A **+200 Elo** advantage corresponds to ~75% expected win probability, consistent with standard Elo models.  

---

### Summary
- The dataset demonstrates **low draw frequency**, **consistent Elo-based predictability**, and **dominant on-board endings**.  
- Spark SQL and Catalyst optimizations ensured efficient aggregation of millions of records while maintaining interpretable insights into chess player performance.


---

## Actions vs Transformations

The demonstration in actions_vs_transform.py highlights how **Spark transformations are lazy** while **actions are eager**. When we apply transformations such as `withColumn`, `filter`, or `select`, Spark builds a **logical execution plan** but does not actually perform any computation. No job is triggered until an action runs. Calling an **action** like `count()` or `show()` forces Spark to **materialize the DAG** (Directed Acyclic Graph), schedule tasks, and compute results across executors. Similarly, caching (`.cache()`) marks data for reuse but only materializes it when an action is triggered. In this code, the first `count()` computes and caches results, while the second `count()` reads directly from memory — showing Spark’s **lazy evaluation model** and **eager action execution** in practice.

![Screenshot showing the output of the actions vs transformations code](avst.png)

---
