package com.example.sumit.gupte.EventHubProcesser.receiver;

/*import com.azure.identity.ClientSecretCredential;
import com.azure.identity.ClientSecretCredentialBuilder;
import com.azure.messaging.eventhubs.*;
import com.azure.messaging.eventhubs.checkpointstore.blob.BlobCheckpointStore;
import com.azure.messaging.eventhubs.models.ErrorContext;
import com.azure.storage.blob.BlobContainerAsyncClient;
import com.azure.storage.blob.BlobContainerClientBuilder;
import com. azure. messaging. eventhubs. models. EventContext;
import java.util.function.Consumer;
import java.util.concurrent.CountDownLatch;
*/
import com.azure.identity.ClientSecretCredential;
import com.azure.identity.ClientSecretCredentialBuilder;
import com.azure.messaging.eventhubs.models.*;
import com.azure.messaging.eventhubs.*;
import com.azure.messaging.eventhubs.checkpointstore.blob.*;
import com.azure.storage.blob.BlobContainerAsyncClient;
import com.azure.storage.blob.BlobContainerClientBuilder;

import java.util.concurrent.CountDownLatch;
import java.util.function.Consumer;

public class EventHubReceiverWithCheckpointing {
    private static final String clientId = "<clientId>";
    private static final String tenantId = "<tenantId>";
    private static final String clientSecret = "<clientSecret>";
    private static final String eventHubNamespace = "<>.servicebus.windows.net";
    private static final String eventHubName = "<eventHubName>";
    private static final String consumerGroup = EventHubClientBuilder.DEFAULT_CONSUMER_GROUP_NAME;

    private static final String storageAccountUrl = "https://<>.blob.core.windows.net";
    private static final String blobContainerName = "<blobContainerName>";

    public static void main(String[] args) {
        try {
            eventProcessor();
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }


    private static void eventProcessor() throws InterruptedException {
        // === AUTHENTICATION ===
        ClientSecretCredential credential = new ClientSecretCredentialBuilder()
                .clientId(clientId)
                .clientSecret(clientSecret)
                .tenantId(tenantId)
                .build();

        // === BLOB CHECKPOINT STORE ===
        BlobContainerAsyncClient containerClient = new BlobContainerClientBuilder()
                .endpoint(storageAccountUrl)
                .containerName(blobContainerName)
                .credential(credential)
                .buildAsyncClient();

        CheckpointStore checkpointStore = new BlobCheckpointStore(containerClient);

        // === EVENT PROCESSOR CLIENT ===
        EventProcessorClient processorClient = new EventProcessorClientBuilder()
                .consumerGroup(consumerGroup)
                .fullyQualifiedNamespace(eventHubNamespace)
                .eventHubName(eventHubName)
                .credential(credential)
                .checkpointStore(checkpointStore)
                .processEvent(processEvent())
                .processError(processError())
                .buildEventProcessorClient();

        System.out.println("🚀 Starting event processor...");
        processorClient.start();

        // Keep the app running
        CountDownLatch stopLatch = new CountDownLatch(1);
        stopLatch.await();
    }

    private static Consumer<EventContext> processEvent() {
        return eventContext -> {
            PartitionContext partitionContext = eventContext.getPartitionContext();
            EventData event = eventContext.getEventData();
            System.out.println("📎 Partition: "+ partitionContext.getPartitionId() +" 📩 Event received: " + event.getBodyAsString() );

            // Update checkpoint
            eventContext.updateCheckpoint();
        };
    }

    private static Consumer<ErrorContext> processError() {
        return errorContext -> {
            System.err.println("❌ Error occurred: " + errorContext.getThrowable());
        };
    }

}
