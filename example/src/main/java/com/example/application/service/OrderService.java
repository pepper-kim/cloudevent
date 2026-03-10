package com.example.application.service;

import com.example.application.EventPublisher;
import com.example.proto.SampleProtos.OrderEvent;

import com.google.inject.Inject;

import java.util.List;

public class OrderService {

    private final EventPublisher eventPublisher;

    @Inject
    public OrderService(EventPublisher eventPublisher) {
        this.eventPublisher = eventPublisher;
    }

    public void placeOrder(String orderId, String customerName, double totalAmount, List<String> items) {
        OrderEvent event = OrderEvent.newBuilder()
                .setOrderId(orderId)
                .setCustomerName(customerName)
                .setTotalAmount(totalAmount)
                .addAllItems(items)
                .build();

        eventPublisher.publish(orderId, event);
    }
}
