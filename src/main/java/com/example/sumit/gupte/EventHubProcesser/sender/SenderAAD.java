package com.example.sumit.gupte.EventHubProcesser.sender;

import com.azure.core.credential.TokenCredential;
import com.azure.messaging.eventhubs.*;

import java.util.ArrayList;
import java.util.List;

import com.azure.identity.*;

public class SenderAAD {

    // replace <NAMESPACE NAME> with the name of your Event Hubs namespace.
    // Example: private static final String namespaceName = "contosons.servicebus.windows.net";
    private static final String namespaceName = "<>.servicebus.windows.net";

    // Replace <EVENT HUB NAME> with the name of your event hub.
    // Example: private static final String eventHubName = "ordersehub";
    private static final String eventHubName = "booking.request";
    private static final String clientId = "<client-id>";
    private static final String tenantId = "tenant-id";
    private static final String clientSecret = "<Secret>";

    public static void main(String[] args) {
        publishEvents();
    }
    /**
     * Code sample for publishing events.
     * @throws IllegalArgumentException if the EventData is bigger than the max batch size.
     */
    public static void publishEvents() {
        // create a token using the default Azure credential

        TokenCredential credential = new ClientSecretCredentialBuilder()
                .clientId(clientId)
                .clientSecret(clientSecret)
                .tenantId(tenantId)
                .build();

        // create a producer client
        EventHubProducerClient producer = new EventHubClientBuilder()
                .fullyQualifiedNamespace(namespaceName)
                .eventHubName(eventHubName)
                .credential(credential)
                .buildProducerClient();

        // sample events in an array
        //List<EventData> allEvents = Arrays.asList(new EventData("SP_LD1"), new EventData("SP_LD2"));
        List<EventData> allEvents= new ArrayList<>();
        for(int i=0;i<100;i++){
            allEvents.add(new EventData("SP_LD_"+i));
        }

        // create a batch
        EventDataBatch eventDataBatch = producer.createBatch();

        for (EventData eventData : allEvents) {
            // try to add the event from the array to the batch
            if (!eventDataBatch.tryAdd(eventData)) {
                // if the batch is full, send it and then create a new batch
                producer.send(eventDataBatch);
                eventDataBatch = producer.createBatch();

                // Try to add that event that couldn't fit before.
                if (!eventDataBatch.tryAdd(eventData)) {
                    throw new IllegalArgumentException("Event is too large for an empty batch. Max size: "
                            + eventDataBatch.getMaxSizeInBytes());
                }
            }
        }
        // send the last batch of remaining events
        if (eventDataBatch.getCount() > 0) {
            producer.send(eventDataBatch);
        }
        producer.close();
    }
}