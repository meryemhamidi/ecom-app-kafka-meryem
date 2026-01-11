# 📊 Kafka Spring Cloud Stream - Real-Time Data Analytics

## 📋 Table des Matières

- [📖 À Propos du Projet](#-à-propos-du-projet)
- [🏗️ Architecture du Système](#️-architecture-du-système)
- [🔧 Technologies Utilisées](#-technologies-utilisées)
- [📂 Structure du Projet](#-structure-du-projet)
- [🚀 Démarrage Rapide](#-démarrage-rapide)
- [⚙️ Configuration](#️-configuration)
- [📡 API Endpoints](#-api-endpoints)
- [📚 Ressources Pédagogiques](#-ressources-pédagogiques)
- [👤 Auteur](#-auteur)

---

## 📖 À Propos du Projet

Application académique de **traitement de flux en temps réel** avec **Apache Kafka**, **Spring Cloud Stream** et **Kafka Streams**. Elle démontre les patterns Producer / Consumer / Supplier, l’analytics en temps réel via **SSE** et un dashboard Smoothie.js.

### Fonctionnalités Principales

- 📤 **Producer REST** : publication d’événements via `/publish`
- 📥 **Consumer Kafka** : consommation et logs des événements
- ⚡ **Supplier Automatique** : génération continue toutes les 200 ms
- 📊 **Stream Processing** : filtrage, regroupement, agrégation windowed
- 📈 **Dashboard Temps Réel** : visualisation SSE + Smoothie.js (`/`)
- 🪟 **Windowed Aggregation** : state store `count-store`

### Objectifs Pédagogiques

Réalisé dans le cadre du cours **J2EE** (Prof. Mohamed YOUSSFI) pour pratiquer :

- ✅ Architecture Event-Driven avec Apache Kafka  
- ✅ Spring Cloud Stream & Kafka Streams  
- ✅ Patterns Producer / Consumer / Supplier  
- ✅ Agrégations par fenêtres et State Stores  
- ✅ Interactive Queries exposées en SSE  
- ✅ Docker Compose pour Kafka + Zookeeper  

---

## 🏗️ Architecture du Système

```text
┌──────────────────────────────────────────────────────────────────────────┐
│                    ARCHITECTURE KAFKA SPRING CLOUD STREAM                │
├──────────────────────────────────────────────────────────────────────────┤
│                                                                          │
│    ┌─────────────────┐                                                   │
│    │   REST Client   │──────────────────┐                                │
│    │   /publish      │                  │                                │
│    └─────────────────┘                  │                                │
│                                         ▼                                │
│    ┌─────────────────┐         ┌─────────────────┐                       │
│    │  Web Dashboard  │◀────────│  Spring Boot    │                       │
│    │  (Smoothie.js)  │   SSE   │   Application   │                       │
│    └─────────────────┘         └────────┬────────┘                       │
│                                         │                                │
│         ┌───────────────────────────────┼───────────────────────────┐    │
│         │                               │                           │    │
│         ▼                               ▼                           ▼    │
│    ┌─────────┐                   ┌─────────────┐              ┌─────────┐│
│    │ Producer│                   │  Supplier   │              │Consumer ││
│    │ (REST)  │                   │ (Auto 200ms)│              │ (Log)   ││
│    └────┬────┘                   └──────┬──────┘              └────▲────┘│
│         │                               │                          │     │
│         ▼                               ▼                          │     │
│    ┌─────────────────────────────────────────────────────────────────┐   │
│    │                        APACHE KAFKA                             │   │
│    │  ┌─────────┐    ┌─────────┐    ┌─────────┐    ┌─────────┐      │   │
│    │  │ Topic   │    │ Topic   │    │ Topic   │    │ Topic   │      │   │
│    │  │   T2    │    │   T3    │◀───│   T4    │───▶│   ...   │      │   │
│    │  └─────────┘    └────▲────┘    └────┬────┘    └─────────┘      │   │
│    │                      │              │                          │   │
│    └──────────────────────│──────────────│──────────────────────────┘   │
│                           │              │                               │
│                           │              ▼                               │
│                      ┌────│────────────────────────┐                     │
│                      │    │   KAFKA STREAMS        │                     │
│                      │    └── Filter → Map → Group │                     │
│                      │        → Window → Count     │                     │
│                      │        → State Store        │                     │
│                      └─────────────────────────────┘                     │
│                                                                          │
│    ┌─────────────────┐         ┌─────────────────┐                       │
│    │    Zookeeper    │◀───────▶│  Kafka Broker   │                       │
│    │     :2181       │         │     :9092       │                       │
│    └─────────────────┘         └─────────────────┘                       │
│                                                                          │
└──────────────────────────────────────────────────────────────────────────┘
```

### Flux de Données

```text
┌─────────────┐      ┌─────────────┐     ┌─────────────┐      ┌─────────────┐
│  Supplier   │────▶│   Topic T3  │────▶│   Kafka     │────▶│   Topic T4  │
│  (PageEvent)│      │             │     │   Streams   │      │  (Counts)   │
└─────────────┘      └─────────────┘     └─────────────┘      └─────────────┘
                                              │
                                              │ Windowed
                                              │ Aggregation
                                              ▼
                                    ┌─────────────────┐
                                    │  State Store    │
                                    │  "count-store"  │
                                    └────────┬────────┘
                                             │
                                             │ Interactive
                                             │ Query
                                             ▼
                                    ┌─────────────────┐
                                    │   /analytics    │
                                    │   (SSE Stream)  │
                                    └────────┬────────┘
                                             │
                                             ▼
                                    ┌─────────────────┐
                                    │  Web Dashboard  │
                                    │  (Real-time)    │
                                    └─────────────────┘
```

### Topics Kafka

| Topic | Rôle | Producteur | Consommateur |
| ----- | ---- | ---------- | ------------- |
| **T2** | Événements entrants consommés | REST `/publish` | `pageEventConsumer` |
| **T3** | Événements générés automatiquement | `pageEventSupplier` | `kStream` |
| **T4** | Résultats d’analytics | `kStream` | Dashboard `/analytics` |

---

## 🔧 Technologies Utilisées

### Backend & Messaging

| Technologie | Version | Description |
| ----------- | ------- | ----------- |
| **Java** | 21 (LTS) | Langage principal |
| **Spring Boot** | 3.5.9 | Framework de développement |
| **Spring Cloud Stream** | 2025.0.1 | Abstraction messaging |
| **Spring Kafka** | - | Intégration Kafka |

### Apache Kafka Ecosystem

| Technologie | Version | Description |
| ----------- | ------- | ----------- |
| **Apache Kafka** | 7.3.0 | Plateforme de streaming |
| **Kafka Streams** | - | API de traitement de flux |
| **Zookeeper** | 7.3.0 | Coordination du cluster |
| **Confluent Platform** | 7.3.0 | Images Docker |

### Frontend & Visualisation

| Technologie | Description |
| ----------- | ----------- |
| **Smoothie.js** | Graphiques temps réel |
| **Server-Sent Events** | Streaming côté client |
| **HTML5 Canvas** | Rendu graphique |

### Infrastructure

| Technologie | Description |
| ----------- | ----------- |
| **Docker** | Containerisation |
| **Docker Compose** | Orchestration Kafka + Zookeeper |
| **Lombok** | Réduction du boilerplate |

---

## 📂 Structure du Projet

```text
ecom-app-kafka-meryem/
│
├── src/
│   ├── main/
│   │   ├── java/ma/hamidi/
│   │   │   ├── KafkaSpringCloudDockerStreamApplication.java  # Point d’entrée
│   │   │   ├── controllers/
│   │   │   │   └── PageEventController.java                  # REST + SSE analytics
│   │   │   ├── handlers/
│   │   │   │   └── PageEventHandler.java                     # Consumer, Supplier, KStream
│   │   │   └── entities/
│   │   │       └── PageEvent.java                           # Record d’événements
│   │   └── resources/
│   │       ├── application.properties                       # Configuration Stream/Kafka
│   │       └── static/
│   │           └── index.html                               # Dashboard temps réel
│   └── test/java/ma/hamidi/
│       └── KafkaSpringCloudDockerStreamApplicationTests.java
│
├── docker-compose.yml                                        # Kafka + Zookeeper
├── pom.xml                                                   # Dépendances Maven
└── README.md
```

---

## 🚀 Démarrage Rapide

### Prérequis

| Outil | Version | Vérification |
| ----- | ------- | ------------ |
| **Java JDK** | 21+ | `java -version` |
| **Maven** | 3.8+ | `mvn -version` |
| **Docker Desktop** | Latest | `docker --version` |
| **RAM** | 4 GB+ | Recommandé pour Kafka |

### Étape 1 : Démarrer Kafka avec Docker Compose

```bash
docker-compose up -d
docker-compose ps
```

### Étape 2 : Démarrer l’Application Spring Boot

```bash
mvn spring-boot:run
# ou
./mvnw spring-boot:run
```

### Étape 3 : Tester l’Application

| Action | URL/Commande | Description |
| ------ | ------------ | ----------- |
| **Dashboard** | [http://localhost:8080](http://localhost:8080) | Visualisation temps réel |
| **Publier événement** | [http://localhost:8080/publish?name=P1&topic=T2](http://localhost:8080/publish?name=P1&topic=T2) | Test Producer |
| **Analytics SSE** | [http://localhost:8080/analytics](http://localhost:8080/analytics) | Flux SSE brut |

### Test Kafka Console (Optionnel)

```bash
docker exec -it broker kafka-topics --create --topic T2 --bootstrap-server localhost:9092
docker exec -it broker kafka-console-producer --topic T2 --bootstrap-server localhost:9092
docker exec -it broker kafka-console-consumer --topic T2 --from-beginning --bootstrap-server localhost:9092
```

---

## ⚙️ Configuration

### Spring Cloud Stream (application.properties)

```properties
spring.application.name=kafka-spring-cloud-docker-stream
server.port=8080

spring.cloud.stream.bindings.pageEventConsumer-in-0.destination=T2
spring.cloud.stream.bindings.pageEventSupplier-out-0.destination=T3
spring.cloud.stream.bindings.pageEventSupplier-out-0.producer.poller.fixed-delay=200

spring.cloud.stream.bindings.kStream-in-0.destination=T3
spring.cloud.stream.bindings.kStream-out-0.destination=T4
spring.cloud.stream.kafka.streams.binder.configuration.commit.interval.ms=1000

spring.cloud.function.definition=pageEventConsumer;pageEventSupplier;kStream
```

### Docker Compose - Kafka & Zookeeper

```yaml
version: '3'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.3.0
    container_name: zookeeper
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
  broker:
    image: confluentinc/cp-kafka:7.3.0
    container_name: broker
    ports:
      - "9092:9092"
    depends_on:
      - zookeeper
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: 'zookeeper:2181'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_INTERNAL:PLAINTEXT
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092,PLAINTEXT_INTERNAL://broker:29092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
```

---

## 📡 API Endpoints

### REST Controller

| Méthode | Endpoint | Description | Paramètres |
| ------- | -------- | ----------- | ---------- |
| `GET` | `/publish` | Publier un événement sur un topic | `name`, `topic` |
| `GET` | `/analytics` | Flux SSE des analytics | - |

### Exemples d’Utilisation

```bash
curl "http://localhost:8080/publish?name=HomePage&topic=T2"
curl "http://localhost:8080/publish?name=P1&topic=T3"
curl -N "http://localhost:8080/analytics"
```

### Format des Données

#### PageEvent (Record)

```java
public record PageEvent(
    String name,
    String user,
    Date date,
    long duration
) {}
```

#### Analytics Response (SSE)

```json
{
  "P1": 42,
  "P2": 38
}
```

---

## 🔍 Détails Techniques

### Consumer (pageEventConsumer)

```java
@Bean
public Consumer<PageEvent> pageEventConsumer() {
    return input -> {
        System.out.println("*************************************");
        System.out.println(input);
        System.out.println("*************************************");
    };
}
```

### Supplier (pageEventSupplier)

```java
@Bean
public Supplier<PageEvent> pageEventSupplier() {
    return () -> new PageEvent(
        Math.random() > 0.5 ? "P1" : "P2",
        Math.random() > 0.5 ? "U1" : "U2",
        new Date(),
        10 + new Random().nextInt(10000)
    );
}
```

### Kafka Streams (kStream)

```java
@Bean
public Function<KStream<String, PageEvent>, KStream<String, Long>> kStream() {
    return input -> input
        .filter((k, v) -> v.duration() > 100)
        .map((k, v) -> new KeyValue<>(v.name(), v.duration()))
        .groupByKey(Grouped.with(Serdes.String(), Serdes.Long()))
        .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(5)))
        .count(Materialized.as("count-store"))
        .toStream()
        .map((k, v) -> new KeyValue<>(k.key(), v));
}
```

### Interactive Query Service

```java
@GetMapping(path = "/analytics", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
public Flux<Map<String, Long>> analytics() {
    return Flux.interval(Duration.ofSeconds(1))
        .map(sequence -> {
            Map<String, Long> result = new HashMap<>();
            ReadOnlyWindowStore<String, Long> store =
                interactiveQueryService.getQueryableStore("count-store", QueryableStoreTypes.windowStore());
            Instant now = Instant.now();
            Instant from = now.minusMillis(5000);
            KeyValueIterator<Windowed<String>, Long> it = store.fetchAll(from, now);
            while (it.hasNext()) {
                KeyValue<Windowed<String>, Long> next = it.next();
                result.put(next.key.key(), next.value);
            }
            return result;
        });
}
```

---

## 📚 Ressources Pédagogiques

### Vidéo de Référence

| Titre | Lien | Description |
| ----- | ---- | ----------- |
| **Kafka Spring Cloud Stream** | [YouTube](https://www.youtube.com/watch?v=8uY7JE_X_Fw) | Tutoriel complet (Prof. YOUSSFI) |

### Repository de Référence

| Ressource | Lien |
| --------- | ---- |
| **Code Source Original** | [GitHub - mohamedYoussfi/kafka-spring-cloud-stream](https://github.com/mohamedYoussfi/kafka-spring-cloud-stream) |

### Documentation Officielle

| Ressource | Lien |
| --------- | ---- |
| **Spring Cloud Stream** | [spring.io/projects/spring-cloud-stream](https://spring.io/projects/spring-cloud-stream) |
| **Apache Kafka** | [kafka.apache.org/documentation](https://kafka.apache.org/documentation/) |
| **Kafka Streams** | [kafka.apache.org/documentation/streams](https://kafka.apache.org/documentation/streams) |
| **Confluent Platform** | [docs.confluent.io](https://docs.confluent.io/) |

### Concepts Clés

| Concept | Description |
| ------- | ----------- |
| **Event-Driven Architecture** | Architecture basée sur les événements |
| **Stream Processing** | Traitement continu des flux de données |
| **Windowed Aggregation** | Agrégation par fenêtre temporelle |
| **State Store** | Stockage d’état pour les agrégations |
| **Interactive Queries** | Requêtes sur les State Stores |
| **SSE (Server-Sent Events)** | Streaming unidirectionnel serveur → client |

---

## 👤 Auteur

<div align="center"> 

**Meryem HAMIDI**  
Étudiante en 5ème année Ingénierie Informatique et Réseaux (5IIR)  
École Marocaine des Sciences de l'Ingénieur (EMSI)  

[![GitHub](https://img.shields.io/badge/GitHub-MeryemHamidi-181717?style=for-the-badge&logo=github)](https://github.com/MeryemHamidi)

</div>
