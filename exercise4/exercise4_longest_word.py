import re
import sys
from pyspark import SparkContext, SparkConf

# A valid word: letters only, optionally ending with ONE comma or dot.
VALID = re.compile(r"^[A-Za-z]+[,.]?$")


def clean(word):
    """Return the word without its trailing , or . ; None if it is not purely alphabetic."""
    if not VALID.match(word):
        return None
    return word.rstrip(",.")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: longest_word <input_folder>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("longest-word")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("hdfs://" + sys.argv[1])

    words = (text_file.flatMap(lambda line: line.split())   # split() also drops \r and empty tokens
             .map(clean)
             .filter(lambda w: w is not None))

    longest = words.reduce(lambda a, b: a if len(a) >= len(b) else b)

    print("-----------------------------------------------------")
    print("Longest word:", longest, "| length:", len(longest))
    print("-----------------------------------------------------")
