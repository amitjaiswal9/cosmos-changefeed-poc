# Cosmos DB Change Feed Processor (Java SDK) – Spring Boot POC

## 📌 Overview
This project demonstrates how to use **Azure Cosmos DB Change Feed Processor (Java SDK)** inside a **Spring Boot application** to:

- Listen to **inserts/updates** in a Cosmos DB container.
- Transform the data (set `status` → `"transform"`).
- Publish transformed events to a **Kafka topic**.

---

## ⚙️ Architecture

```
Cosmos DB (ccmdisposition container)
        │ Inserts/Updates
        ▼
Change Feed Processor (Spring Boot, Java SDK)
        │ Transform (status → "transform")
        ▼
Kafka Topic (disposition-events)
```

---

## 📂 Project Structure

```
src/main/java/com/example/disposition/
│── ChangeFeedApp.java                   # Spring Boot entry point
│── DispositionChangeFeedProcessor.java  # Cosmos DB Change Feed listener → Kafka
│
src/main/resources/
│── application.yml                       # Config for Cosmos DB + Kafka
```

---

## 🔑 Prerequisites

- **Java 17+** (tested with Java 21)
- **Maven 3.8+**
- **Azure Cosmos DB account** (SQL API)
- **Kafka broker** running locally or in cloud (Confluent / Azure Event Hubs Kafka endpoint)

---

## 🛠️ Setup

### 1. Create Cosmos DB Containers

Using Azure CLI:

```bash
# Create database
az cosmosdb sql database create   --account-name <cosmos-account>   --name ingestionDb   --resource-group <rg>

# Create source container
az cosmosdb sql container create   --account-name <cosmos-account>   --database-name ingestionDb   --name ccmdisposition   --partition-key-path "/sourceSystem"   --throughput 400

# Create lease container
az cosmosdb sql container create   --account-name <cosmos-account>   --database-name ingestionDb   --name ccmdisposition-leases   --partition-key-path "/id"   --throughput 400
```

---

### 2. Configure `application.yml`

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer

cosmos:
  uri: https://<cosmos-account>.documents.azure.com:443/
  key: <COSMOS-PRIMARY-KEY>
  database: ingestionDb
  source-container: ccmdisposition
  lease-container: ccmdisposition-leases
  kafka-topic: disposition-events
```

---

### 3. Run the App

```bash
mvn spring-boot:run
```

Expected startup logs:

```
✅ Lease container verified: ccmdisposition-leases
🚀 Change Feed Processor started and listening...
```

---

## 🚀 Test

Insert a document into Cosmos DB (via Data Explorer, Azure CLI, or SDK):

```json
{
  "id": "12345",
  "sourceSystem": "CCM",
  "transactionId": "txn-100",
  "status": "APPROVED"
}
```

Spring Boot log output:

```
🔔 Change Feed callback triggered. Docs received = 1
📄 Raw doc from Cosmos: {"id":"12345","sourceSystem":"CCM","transactionId":"txn-100","status":"APPROVED"}
📌 Transformed event → Publishing to Kafka: {"id":"12345","sourceSystem":"CCM","transactionId":"txn-100","status":"transform"}
```

Consume from Kafka:

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic disposition-events --from-beginning
```

Output:

```json
{"id":"12345","sourceSystem":"CCM","transactionId":"txn-100","status":"transform"}
```

---

## ⚠️ Notes & Limitations

- **Deletes** are not captured unless **Full Fidelity Change Feed** is enabled.
- **Lease container** must be in the same database as the source container.
- Processor guarantees **at-least-once delivery** → handle duplicates in consumers.
- For multiple Cosmos containers, run **one processor per container** (each with its own lease container).

---


