import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: wordcount <bucket_name>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("python-word-count-ex3")
    sc = SparkContext(conf=conf)

    # argv[1] is the bucket name, without a leading slash
    text_file = sc.textFile("s3a://" + sys.argv[1] + "/*.txt")

    counts = (text_file.flatMap(lambda line: line.split(" "))
              .map(lambda word: (word, 1))
              .reduceByKey(lambda a, b: a + b)
              .filter(lambda x: len(x[0]) > 5))

    top = counts.takeOrdered(40, key=lambda x: -x[1])
    print("-----------------------------------------------------")
    print(*top, sep="\n")
    print("-----------------------------------------------------")
