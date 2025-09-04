package com.example.disposition;

import com.azure.cosmos.*;
import com.azure.cosmos.models.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;  // ✅ add
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import java.util.List;
import java.util.Map;

@Component
public class DispositionChangeFeedProcessor {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Value("${cosmos.uri}") private String cosmosUri;
    @Value("${cosmos.key}") private String cosmosKey;
    @Value("${cosmos.database}") private String databaseName;
    @Value("${cosmos.source-container}") private String sourceContainer;
    @Value("${cosmos.lease-container}") private String leaseContainer;
    @Value("${cosmos.kafka-topic}") private String kafkaTopic;

    private CosmosAsyncClient client;

    public DispositionChangeFeedProcessor(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @PostConstruct
    public void start() {
        client = new CosmosClientBuilder()
                .endpoint(cosmosUri)
                .key(cosmosKey)
                .consistencyLevel(ConsistencyLevel.SESSION)
                .contentResponseOnWriteEnabled(true)
                .buildAsyncClient();

        CosmosAsyncDatabase database = client.getDatabase(databaseName);

        database.createContainerIfNotExists(
                        new CosmosContainerProperties(leaseContainer, "/id")
                ).doOnSuccess(resp -> System.out.println("✅ Lease container verified: " + leaseContainer))
                .block();

        ChangeFeedProcessor processor = new ChangeFeedProcessorBuilder()
                .hostName("disposition-processor")
                .feedContainer(database.getContainer(sourceContainer))
                .leaseContainer(database.getContainer(leaseContainer))
                .handleChanges((List<JsonNode> docs) -> {
                    System.out.println("🔔 Change Feed callback triggered. Docs received = " + docs.size());
                    for (JsonNode doc : docs) {
                        try {
                            System.out.println("📄 Raw doc from Cosmos: " + doc.toString());
                            Map<String, Object> record = objectMapper.convertValue(doc, Map.class);

                            // Build the exact outgoing schema:
                            // { id, sourceSystem, transactionId, status: "transform" }
                            String id = safeGet(record, "id");
                            String sourceSystem = safeGet(record, "sourceSystem");
                            String transactionId = safeGet(record, "transactionId");

                            ObjectNode out = objectMapper.createObjectNode();
                            out.put("id", id);
                            out.put("sourceSystem", sourceSystem);
                            out.put("transactionId", transactionId);
                            out.put("status", "transform"); // ✅ force override

                            String payload = objectMapper.writeValueAsString(out);
                            System.out.println("📌 Transformed event → Publishing to Kafka: " + payload);

                            // Use id as Kafka key so ordering per id is preserved
                            kafkaTemplate.send(kafkaTopic, id, payload);
                        } catch (Exception e) {
                            System.err.println("❌ Error processing document: " + doc);
                            e.printStackTrace();
                        }
                    }
                })
                .options(new ChangeFeedProcessorOptions()
                        .setLeasePrefix("disposition-processor")
                        .setStartFromBeginning(true))
                .buildChangeFeedProcessor();

        processor.start()
                .doOnSuccess(aVoid -> System.out.println("🚀 Change Feed Processor started and listening..."))
                .subscribe();
    }

    private static String safeGet(Map<String, Object> record, String key) {
        Object v = record.get(key);
        return v == null ? "" : String.valueOf(v);
    }
}
