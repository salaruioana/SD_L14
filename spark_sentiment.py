import sys
import re
from pyspark import SparkContext
from pyspark.streaming import StreamingContext


def clean_and_tokenize(text):
    # Convertește în lowercase și elimină semnele de punctuație de bază
    text = text.lower()
    words = re.findall(r'\b[a-z]+\b', text)
    return words


def analyze_sentiment(news_text, pos_words_set, neg_words_set):
    words = clean_and_tokenize(news_text)

    if not words:
        return "NEUTRU (Lipsă text relevant)"

    pos_count = sum(1 for word in words if word in pos_words_set)
    neg_count = sum(1 for word in words if word in neg_words_set)

    score = pos_count - neg_count

    if score > 0:
        sentiment = "POZITIV"
    elif score < 0:
        sentiment = "NEGATIV"
    else:
        sentiment = "NEUTRU"

    return f"[{sentiment}] (Pozitive: {pos_count}, Negative: {neg_count}) -> {news_text[:100]}..."


def process_rdd(rdd, pos_words_broadcast, neg_words_broadcast):
    if not rdd.isEmpty():
        # Preluăm seturile din variabilele de tip broadcast
        pos_set = pos_words_broadcast.value
        neg_set = neg_words_broadcast.value

        # Procesăm fiecare știre din RDD-ul curent primit în fereastra de batch
        results = rdd.map(lambda news_line: analyze_sentiment(news_line, pos_set, neg_set)).collect()

        print("\n" + "=" * 50)
        print(f" REZULTATE ANALIZĂ SENTIMENT (Fereastră Batch) ")
        print("=" * 50)
        for res in results:
            print(res)
        print("=" * 50 + "\n")


def main():
    # Inițializare Spark Context local cu minim 2 thread-uri
    # (Unul pt recepție stream, unul pt procesare)
    sc = SparkContext("local[2]", "FinnhubNewsSentimentAnalysis")
    sc.setLogLevel("ERROR")

    # Batch interval de 5 secunde (corespunde cu rata de trimitere a serverului)
    ssc = StreamingContext(sc, 5)

    print("Se încarcă dicționarele de cuvinte în RDD-uri...")
    try:
        # Încărcăm fișierele eliminând eventualele comentarii sau linii goale
        pos_rdd = sc.textFile("positive-words.txt").filter(lambda line: line and not line.startswith(";"))
        neg_rdd = sc.textFile("negative-words.txt").filter(lambda line: line and not line.startswith(";"))

        # Colectăm cuvintele într-un set în driver pentru căutare rapidă O(1)
        pos_words_set = set(pos_rdd.collect())
        neg_words_set = set(neg_rdd.collect())

        # Folosim Broadcast variables pentru performanță optimă în nodurile worker
        pos_words_broadcast = sc.broadcast(pos_words_set)
        neg_words_broadcast = sc.broadcast(neg_words_set)

        print(f"Dicționare încărcate. Cuvinte pozitive: {len(pos_words_set)}, Cuvinte negative: {len(neg_words_set)}")
    except Exception as e:
        print(f"Eroare la încărcarea fișierelor de cuvinte: {e}")
        print("Asigurați-vă că fișierele positive-words.txt și negative-words.txt sunt în directorul curent.")
        sys.exit(1)

    # Crearea stream-ului direct prin Socket
    lines = ssc.socketTextStream("127.0.0.1", 9999)

    # Filtrăm liniile goale venite din socket
    clean_lines = lines.filter(lambda line: line.strip() != "")

    # Trimitem RDD-ul fiecărui batch spre procesare
    clean_lines.foreachRDD(lambda rdd: process_rdd(rdd, pos_words_broadcast, neg_words_broadcast))

    # Pornirea stream-ului
    ssc.start()
    print("Aplicația Spark Streaming a pornit. Se așteaptă știri...")
    ssc.awaitTermination()


if __name__ == "__main__":
    main()