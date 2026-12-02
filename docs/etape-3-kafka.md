# Étape 3 : Kafka et producteur de logs

## Ce qui est en place

- Kafka (image apache/kafka:3.9.0, mode KRaft, un seul broker) dans docker-compose.yml
- Topic nasa-logs : 3 partitions, facteur de réplication 1
- Producteur Python : producer/producer.py (confluent-kafka)

## Adresses

- Depuis la machine hôte (WSL) : localhost:9092
- Depuis un autre conteneur du même Compose : kafka:29092

## Commandes utiles

    docker compose up -d
    docker compose ps
    python producer/producer.py samples/nasa_sample_1000.txt --rate 500
    docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic nasa-logs

## Points d'attention

- Relancer le producteur ajoute des messages (doublons) : supprimer
  et recréer le topic pour repartir de zéro.
- Les lignes sont envoyées brutes : le parsing se fait dans Spark (étape 5).
- Le producteur lit data/ : chaque membre doit avoir téléchargé les logs.

## Captures

Test manuel de Kafka (producteur et consommateur console, topic test) :

![Test console Kafka](images/etape3-test-console-kafka.png)

Envoi de l'échantillon de 1000 lignes et vérification des offsets
(179 + 666 + 155 = 1000) :

![Échantillon et offsets](images/etape3-echantillon-offsets.png)

Test de débit : 100000 lignes en 0,8 s (environ 125000 lignes par seconde) :

![Débit du producteur](images/etape3-debit-100k.png)
