using KafkaDemo.Domain.Events;
using KafkaDemo.Shared.Messaging;

namespace KafkaDemo.Consumer.Handlers;

/// <summary>
/// Handles OrderPlacedEvent.
/// Use case: Reserve inventory, initiate payment processing, send confirmation email.
/// In production this would:
/// - Write to an outbox table (transactional outbox pattern)
/// - Call inventory service via HTTP/gRPC
/// - Publish a downstream "inventory.reserved" event
/// </summary>
public sealed class OrderPlacedHandler : IEventHandler<OrderPlacedEvent>
{
    private readonly ILogger<OrderPlacedHandler> _logger;

    public OrderPlacedHandler(ILogger<OrderPlacedHandler> logger)
    {
        _logger = logger;
    }

    public async Task HandleAsync(
        OrderPlacedEvent domainEvent,
        MessageContext context,
        CancellationToken cancellationToken)
    {
        _logger.LogInformation(
            "[ORDER PLACED] OrderId={OrderId} Customer={CustomerId} Total={Total}{Currency} Items={ItemCount} | CorrelationId={CorrelationId}",
            domainEvent.OrderId,
            domainEvent.CustomerId,
            domainEvent.TotalAmount,
            domainEvent.Currency,
            domainEvent.LineItems.Count,
            context.CorrelationId);

        foreach (var item in domainEvent.LineItems)
        {
            _logger.LogDebug(
                "  → {Qty}x {ProductName} ({ProductId}) @ {Price}{Currency}",
                item.Quantity, item.ProductName, item.ProductId, item.UnitPrice, domainEvent.Currency);
        }

        // Simulate async work (DB write, HTTP call, etc.)
        await Task.Delay(50, cancellationToken);

        _logger.LogInformation("[ORDER PLACED] Processing complete | OrderId={OrderId}", domainEvent.OrderId);
    }
}

/// <summary>
/// Handles OrderPaymentConfirmedEvent.
/// Use case: Trigger warehouse pick-pack-ship workflow, update order status to "processing".
/// </summary>
public sealed class OrderPaymentConfirmedHandler : IEventHandler<OrderPaymentConfirmedEvent>
{
    private readonly ILogger<OrderPaymentConfirmedHandler> _logger;

    public OrderPaymentConfirmedHandler(ILogger<OrderPaymentConfirmedHandler> logger)
    {
        _logger = logger;
    }

    public async Task HandleAsync(
        OrderPaymentConfirmedEvent domainEvent,
        MessageContext context,
        CancellationToken cancellationToken)
    {
        _logger.LogInformation(
            "[PAYMENT CONFIRMED] OrderId={OrderId} PaymentRef={PaymentRef} Amount={Amount}{Currency} | CorrelationId={CorrelationId}",
            domainEvent.OrderId,
            domainEvent.PaymentReference,
            domainEvent.AmountCharged,
            domainEvent.Currency,
            context.CorrelationId);

        await Task.Delay(30, cancellationToken);

        _logger.LogInformation(
            "[PAYMENT CONFIRMED] Fulfillment triggered | OrderId={OrderId}", domainEvent.OrderId);
    }
}

/// <summary>
/// Handles OrderShippedEvent.
/// Use case: Send tracking notification to customer, update order status to "shipped".
/// </summary>
public sealed class OrderShippedHandler : IEventHandler<OrderShippedEvent>
{
    private readonly ILogger<OrderShippedHandler> _logger;

    public OrderShippedHandler(ILogger<OrderShippedHandler> logger)
    {
        _logger = logger;
    }

    public async Task HandleAsync(
        OrderShippedEvent domainEvent,
        MessageContext context,
        CancellationToken cancellationToken)
    {
        _logger.LogInformation(
            "[ORDER SHIPPED] OrderId={OrderId} Carrier={Carrier} Tracking={TrackingNumber} ETA={ETA:yyyy-MM-dd} | CorrelationId={CorrelationId}",
            domainEvent.OrderId,
            domainEvent.Carrier,
            domainEvent.TrackingNumber,
            domainEvent.EstimatedDelivery,
            context.CorrelationId);

        await Task.Delay(20, cancellationToken);

        _logger.LogInformation(
            "[ORDER SHIPPED] Customer notified | OrderId={OrderId}", domainEvent.OrderId);
    }
}

/// <summary>
/// Handles OrderCancelledEvent.
/// Use case: Release inventory reservation, initiate refund if required.
/// </summary>
public sealed class OrderCancelledHandler : IEventHandler<OrderCancelledEvent>
{
    private readonly ILogger<OrderCancelledHandler> _logger;

    public OrderCancelledHandler(ILogger<OrderCancelledHandler> logger)
    {
        _logger = logger;
    }

    public async Task HandleAsync(
        OrderCancelledEvent domainEvent,
        MessageContext context,
        CancellationToken cancellationToken)
    {
        _logger.LogInformation(
            "[ORDER CANCELLED] OrderId={OrderId} Reason={Reason} RefundRequired={RefundRequired} | CorrelationId={CorrelationId}",
            domainEvent.OrderId,
            domainEvent.CancellationReason,
            domainEvent.RefundRequired,
            context.CorrelationId);

        if (domainEvent.RefundRequired)
        {
            _logger.LogInformation("[ORDER CANCELLED] Initiating refund | OrderId={OrderId}", domainEvent.OrderId);
            await Task.Delay(100, cancellationToken); // Simulate refund API call
        }

        await Task.Delay(20, cancellationToken);

        _logger.LogInformation("[ORDER CANCELLED] Cancellation processed | OrderId={OrderId}", domainEvent.OrderId);
    }
}
