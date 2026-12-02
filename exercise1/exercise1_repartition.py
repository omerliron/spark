import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: wordcount <input_folder>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("python-word-count-ex1")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("hdfs://" + sys.argv[1])

    counts = (text_file.flatMap(lambda line: line.split(" "))
              .map(lambda word: (word, 1))
              .reduceByKey(lambda a, b: a + b)
              .repartition(5)
              .filter(lambda x: len(x[0]) > 5))

    print("Partitions after repartition:", counts.getNumPartitions())
    top = counts.takeOrdered(40, key=lambda x: -x[1])

    print("-----------------------------------------------------")
    print(*top, sep="\n")
    print("-----------------------------------------------------")
