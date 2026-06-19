import socket
import requests
import time
from datetime import datetime, timedelta

# Configurare server TCP
HOST = '127.0.0.1'
PORT = 9999

# Configurare Finnhub API
API_TOKEN = 'brmu4j7rh5r90ebn6irg'
COMPANY_SYMBOL = 'AAPL'  # Schimbă dacă dorești alta


def get_company_news(symbol):
    # Calculăm intervalul pentru ultimele 2 săptămâni
    to_date = datetime.now()
    from_date = to_date - timedelta(days=14)

    str_to = to_date.strftime('%Y-%m-%d')
    str_from = from_date.strftime('%Y-%m-%d')

    url = f"https://finnhub.io/api/v1/company-news?symbol={symbol}&from={str_from}&to={str_to}&token={API_TOKEN}"

    try:
        response = requests.get(url)
        if response.status_code == 200:
            return response.json()
        else:
            print(f"Eroare API: {response.status_code}")
            return []
    except Exception as e:
        print(f"Eroare la conexiunea cu API-ul: {e}")
        return []


def start_server():
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_socket.bind((HOST, PORT))
    server_socket.listen(1)

    print(f"Serverul TCP a pornit pe {HOST}:{PORT}. Se așteaptă conexiunea de la Spark...")

    while True:
        conn, addr = server_socket.accept()
        print(f"Conexiune acceptată de la: {addr}")

        print(f"Se preiau știrile pentru {COMPANY_SYMBOL}...")
        news_list = get_company_news(COMPANY_SYMBOL)
        print(f"Au fost găsite {len(news_list)} știri.")

        try:
            for news in news_list:
                # Folosim 'summary' sau 'headline' ca text pentru analiza de sentiment
                text = news.get('summary', '') or news.get('headline', '')

                if text:
                    # Eliminăm newline-urile ca să trimitem textul pe o singură linie în socket
                    clean_text = text.replace('\n', ' ').replace('\r', ' ')
                    message = clean_text + '\n'

                    print(f"Trimit știre: {clean_text[:60]}...")
                    conn.sendall(message.encode('utf-8'))

                    # Temporizare de 5 secunde între știri
                    time.sleep(5)
            print("Toate știrile au fost trimise.")
        except (socket.error, BrokenPipeError):
            print("Spark s-a deconectat prematur.")
        finally:
            conn.close()
            print("Conexiune închisă. Se așteaptă o nouă conexiune...")

# Asigură-te că fișierele de resurse sunt la locul lor: Descarcă arhiva labsd14.zip, extrage fișierele positive-words.txt
# și negative-words.txt și pune-le în același folder în care vei rula scriptul Spark.
# Pornește serverul TCP: Deschide un terminal și rulează comanda:
# python tcp_server.py
# Pornește aplicația Spark: Deschide un al doilea terminal și rulează scriptul Spark (folosind spark-submit dacă ai cluster instalat sau direct cu python dacă biblioteca e accesibilă local în mediu):
# spark-submit spark_sentiment.py
#Spark-ul clasic (care folosește RDD-uri și StreamingContext din exemplul nostru) are nevoie în general de Java 8 sau Java 11.
#-> Deci ca sa mearga trebuie sa schimbi versiunea java la una 11
# export JAVA_HOME=/usr/lib/jvm/jdk-11.0.12 
# export PATH=$JAVA_HOME/bin:$PATH
#
# export JAVA_HOME=/usr/lib/jvm/jdk1.8.0_301
# export PATH=$JAVA_HOME/bin:$PATH
# Ca sa verifici ce ai faci 
# sudo update-alternatives --config java
# ->ASTA IN TERMINAL. APOI: 
# ./mvnw clean mn:run -P local
# pip3 install pyspark==3.2.4


if __name__ == "__main__":
    start_server()
