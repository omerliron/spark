# Spark training - exercises

Each folder holds the code (Q1) and the screenshot (Q2) of one exercise.

| Exercise | Code | Screenshot |
|---|---|---|
| 1 - repartition to 5 tasks | `exercise1/exercise1_repartition.py` | `exercise1/ex1_spark_history.png` (last stage shows 5/5 tasks) |
| 2 - distinct words + cache | `exercise2/exercise2_distinct_cache.py` | `exercise2/ex2_distinct_words.png` (63459 distinct words) |
| 3 - read from S3 (s3a://) | `exercise3/exercise3_s3a.py` | `exercise3/ex3_dag.png` (DAG reads s3a://bucket-8103-5184-1339/*.txt) |
| 4 - longest word with reduce() | `exercise4/exercise4_longest_word.py` | `exercise4/ex4_longest_word.png` (straightforwardness, 19 letters) |
| 5 - line with most words | `exercise5/count_words_in_line.py` | `exercise5/ex5_max_words_line.png` (28 words) |

Notes:
- Exercise 1: `repartition(5)` after `reduceByKey` adds a shuffle stage, so the job has 3 stages; the last one has 5 tasks.
- Exercise 2: `cache()` is placed on the word-count RDD (before the length filter), so the count job reads from memory.
