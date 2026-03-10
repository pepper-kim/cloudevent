package com.example.resource;

import com.example.application.service.OrderService;
import jakarta.ws.rs.*;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

import com.google.inject.Inject;

import java.util.List;
import java.util.Map;

@Path("/orders")
@Produces(MediaType.APPLICATION_JSON)
@Consumes(MediaType.APPLICATION_JSON)
public class OrderResource {

    private final OrderService orderService;

    @Inject
    public OrderResource(OrderService orderService) {
        this.orderService = orderService;
    }

    @POST
    public Response placeOrder(Map<String, Object> body) {
        String orderId = (String) body.get("orderId");
        String customerName = (String) body.get("customerName");
        double totalAmount = ((Number) body.get("totalAmount")).doubleValue();

        @SuppressWarnings("unchecked")
        List<String> items = (List<String>) body.getOrDefault("items", List.of());

        orderService.placeOrder(orderId, customerName, totalAmount, items);
        return Response.accepted(Map.of("status", "accepted", "orderId", orderId)).build();
    }
}
