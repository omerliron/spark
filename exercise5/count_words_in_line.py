import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: count_words_in_line <input_folder>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("count_words_in_line")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("hdfs://" + sys.argv[1])

    # (number of words, line) for every line, then keep the biggest
    best = (text_file
            .map(lambda line: (len(line.split()), line))
            .reduce(lambda a, b: a if a[0] >= b[0] else b))

    print("-----------------------------------------------------")
    print("Max words in a line:", best[0])
    print("Line:", best[1])
    print("-----------------------------------------------------")
