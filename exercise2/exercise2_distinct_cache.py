import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: wordcount <input_folder>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("python-word-count-ex2")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("hdfs://" + sys.argv[1])

    # cache here: used by both the top-40 job and the distinct count
    all_counts = (text_file.flatMap(lambda line: line.split(" "))
                  .map(lambda word: (word, 1))
                  .reduceByKey(lambda a, b: a + b)
                  .cache())

    counts = all_counts.filter(lambda x: len(x[0]) > 5)

    top = counts.takeOrdered(40, key=lambda x: -x[1])   # action #1: fills the cache
    print("-----------------------------------------------------")
    print(*top, sep="\n")
    print("-----------------------------------------------------")

    # (a) distinct words in total (all words) - action #2: served from the cache.
    # reduceByKey already produced one record per distinct word.
    print("Total distinct words:", all_counts.count())
