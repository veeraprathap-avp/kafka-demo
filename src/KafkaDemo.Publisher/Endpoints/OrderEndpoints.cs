using KafkaDemo.Domain.Events;
using KafkaDemo.Shared.Messaging;
using Microsoft.AspNetCore.Mvc;

/// <summary>
/// Minimal API endpoints for publishing order events.
/// Each endpoint models a real e-commerce use case.
/// In a real system these would call domain/application services;
/// here they publish directly to Kafka to keep the example focused.
/// </summary>
public static class OrderEndpoints
{
    public static IEndpointRouteBuilder MapOrderEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/orders")
            .WithTags("Orders");

        // ── Place Order ───────────────────────────────────────────────────────
        group.MapPost("/", async (
            [FromBody] PlaceOrderRequest request,
            IEventPublisher publisher,
            ILogger<Program> logger,
            CancellationToken ct) =>
        {
            var orderId = Guid.NewGuid();

            var @event = new OrderPlacedEvent
            {
                OrderId = orderId,
                CustomerId = request.CustomerId,
                LineItems = request.Items.Select(i => new OrderLineItem
                {
                    ProductId = i.ProductId,
                    ProductName = i.ProductName,
                    Quantity = i.Quantity,
                    UnitPrice = i.UnitPrice
                }).ToList(),
                TotalAmount = request.Items.Sum(i => i.Quantity * i.UnitPrice),
                Currency = request.Currency,
                ShippingAddress = request.ShippingAddress
            };

            // Partition by CustomerId so all events for a customer land on the same partition
            // — this preserves ordering per customer (important for state machine consumers)
            var result = await publisher.PublishAsync(@event, partitionKey: request.CustomerId, ct);

            if (!result.IsSuccess)
                return Results.Problem("Failed to publish order event", statusCode: 500);

            logger.LogInformation("Order placed | OrderId={OrderId}", orderId);
            return Results.Created($"/api/orders/{orderId}", new { orderId, result.MessageId });
        })
        .WithSummary("Place a new order")
        .WithDescription("Publishes an OrderPlacedEvent to Kafka. Partitioned by CustomerId for ordering guarantees.");

        // ── Confirm Payment ───────────────────────────────────────────────────
        group.MapPost("/{orderId:guid}/payment-confirmed", async (
            Guid orderId,
            [FromBody] ConfirmPaymentRequest request,
            IEventPublisher publisher,
            CancellationToken ct) =>
        {
            var @event = new OrderPaymentConfirmedEvent
            {
                OrderId = orderId,
                CustomerId = request.CustomerId,
                PaymentReference = request.PaymentReference,
                AmountCharged = request.AmountCharged,
                Currency = request.Currency
            };

            var result = await publisher.PublishAsync(@event, partitionKey: request.CustomerId, ct);

            return result.IsSuccess
                ? Results.Ok(new { result.MessageId })
                : Results.Problem("Failed to publish payment event", statusCode: 500);
        })
        .WithSummary("Confirm order payment");

        // ── Ship Order ────────────────────────────────────────────────────────
        group.MapPost("/{orderId:guid}/shipped", async (
            Guid orderId,
            [FromBody] ShipOrderRequest request,
            IEventPublisher publisher,
            CancellationToken ct) =>
        {
            var @event = new OrderShippedEvent
            {
                OrderId = orderId,
                CustomerId = request.CustomerId,
                TrackingNumber = request.TrackingNumber,
                Carrier = request.Carrier,
                EstimatedDelivery = request.EstimatedDelivery
            };

            var result = await publisher.PublishAsync(@event, partitionKey: request.CustomerId, ct);

            return result.IsSuccess
                ? Results.Ok(new { result.MessageId })
                : Results.Problem("Failed to publish shipment event", statusCode: 500);
        })
        .WithSummary("Mark order as shipped");

        // ── Cancel Order ──────────────────────────────────────────────────────
        group.MapPost("/{orderId:guid}/cancel", async (
            Guid orderId,
            [FromBody] CancelOrderRequest request,
            IEventPublisher publisher,
            CancellationToken ct) =>
        {
            var @event = new OrderCancelledEvent
            {
                OrderId = orderId,
                CustomerId = request.CustomerId,
                CancellationReason = request.Reason,
                RefundRequired = request.RefundRequired
            };

            var result = await publisher.PublishAsync(@event, partitionKey: request.CustomerId, ct);

            return result.IsSuccess
                ? Results.Ok(new { result.MessageId })
                : Results.Problem("Failed to publish cancellation event", statusCode: 500);
        })
        .WithSummary("Cancel an order");

        // ── Batch Place Orders (bulk test endpoint) ───────────────────────────
        group.MapPost("/batch", async (
            [FromBody] List<PlaceOrderRequest> requests,
            IEventPublisher publisher,
            CancellationToken ct) =>
        {
            var events = requests.Select(r => new OrderPlacedEvent
            {
                OrderId = Guid.NewGuid(),
                CustomerId = r.CustomerId,
                LineItems = r.Items.Select(i => new OrderLineItem
                {
                    ProductId = i.ProductId,
                    ProductName = i.ProductName,
                    Quantity = i.Quantity,
                    UnitPrice = i.UnitPrice
                }).ToList(),
                TotalAmount = r.Items.Sum(i => i.Quantity * i.UnitPrice),
                Currency = r.Currency,
                ShippingAddress = r.ShippingAddress
            });

            var results = await publisher.PublishBatchAsync(events, e => e.CustomerId, ct);
            var successCount = results.Count(r => r.IsSuccess);

            return Results.Ok(new { Total = results.Count, Succeeded = successCount, Failed = results.Count - successCount });
        })
        .WithSummary("Batch publish multiple order events");

        return app;
    }
}

// ── Request DTOs ──────────────────────────────────────────────────────────────
public record PlaceOrderRequest(
    string CustomerId,
    List<OrderItemDto> Items,
    string Currency,
    string ShippingAddress);

public record OrderItemDto(
    string ProductId,
    string ProductName,
    int Quantity,
    decimal UnitPrice);

public record ConfirmPaymentRequest(
    string CustomerId,
    string PaymentReference,
    decimal AmountCharged,
    string Currency);

public record ShipOrderRequest(
    string CustomerId,
    string TrackingNumber,
    string Carrier,
    DateTimeOffset EstimatedDelivery);

public record CancelOrderRequest(
    string CustomerId,
    string Reason,
    bool RefundRequired);
