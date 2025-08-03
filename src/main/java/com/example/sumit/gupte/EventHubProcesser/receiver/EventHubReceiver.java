package com.example.sumit.gupte.EventHubProcesser.receiver;

import com.azure.core.credential.TokenCredential;
import com.azure.identity.ClientSecretCredentialBuilder;
import com.azure.messaging.eventhubs.EventData;
import com.azure.messaging.eventhubs.EventHubClientBuilder;
import com.azure.messaging.eventhubs.EventHubConsumerAsyncClient;

import java.util.concurrent.CountDownLatch;

public class EventHubReceiver {

    private static final String fullyQualifiedNamespace = "<>.servicebus.windows.net";
    // Replace <EVENT HUB NAME> with the name of your event hub.
    // Example: private static final String eventHubName = "ordersehub";
    private static final String eventHubName = "<>";
    private static final String clientId = "<clientId>";
    private static final String tenantId = "<tenantId>";
    private static final String clientSecret = "<clientSecret>";

    public static void main(String[] args) {
        try {
            receiveAndProcessEvents();
        }catch (Exception e){
            e.printStackTrace();
        }
    }

    private static void receiveAndProcessEvents() throws InterruptedException {

        TokenCredential credential = new ClientSecretCredentialBuilder()
                .clientId(clientId)
                .clientSecret(clientSecret)
                .tenantId(tenantId)
                .build();

        EventHubConsumerAsyncClient consumer = new EventHubClientBuilder()
                .fullyQualifiedNamespace(fullyQualifiedNamespace)
                .eventHubName(eventHubName)
                .credential(credential)
                .consumerGroup(EventHubClientBuilder.DEFAULT_CONSUMER_GROUP_NAME)
                .buildAsyncConsumerClient();

        CountDownLatch countdown = new CountDownLatch(1);

        consumer.receive(false).subscribe(partitionEvent -> {
            EventData event = partitionEvent.getData();
            System.out.println("📩 Received message: " + event.getBodyAsString());
            System.out.println("📎 Partition: " + partitionEvent.getPartitionContext().getPartitionId());
        }, error -> {
            System.err.println("❌ Error receiving message: " + error);
        }, () -> {
            System.out.println("✔️ Receiving completed.");
            countdown.countDown();
        });

        countdown.await();

    }
}
