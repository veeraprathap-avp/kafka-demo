namespace KafkaDemo.Domain.Events;

/// <summary>
/// Base class for all domain events. Every event carries a correlation ID
/// for distributed tracing and an event timestamp for audit/ordering purposes.
/// </summary>
public abstract record DomainEvent
{
    public Guid EventId { get; init; } = Guid.NewGuid();
    public string CorrelationId { get; init; } = Guid.NewGuid().ToString();
    public DateTimeOffset OccurredAt { get; init; } = DateTimeOffset.UtcNow;
    public int Version { get; init; } = 1;
    public abstract string EventType { get; }
}

/// <summary>
/// Published when a new order is placed. Use case: Triggers inventory reservation,
/// payment processing, and notification workflows downstream.
/// </summary>
public record OrderPlacedEvent : DomainEvent
{
    public override string EventType => "order.placed";
    public required Guid OrderId { get; init; }
    public required string CustomerId { get; init; }
    public required IReadOnlyList<OrderLineItem> LineItems { get; init; }
    public required decimal TotalAmount { get; init; }
    public required string Currency { get; init; }
    public required string ShippingAddress { get; init; }
}

/// <summary>
/// Published when an order's payment is confirmed. Use case: Triggers fulfillment
/// and warehouse pick-pack-ship workflows.
/// </summary>
public record OrderPaymentConfirmedEvent : DomainEvent
{
    public override string EventType => "order.payment_confirmed";
    public required Guid OrderId { get; init; }
    public required string CustomerId { get; init; }
    public required string PaymentReference { get; init; }
    public required decimal AmountCharged { get; init; }
    public required string Currency { get; init; }
}

/// <summary>
/// Published when an order is shipped. Use case: Triggers customer notification
/// and tracking update workflows.
/// </summary>
public record OrderShippedEvent : DomainEvent
{
    public override string EventType => "order.shipped";
    public required Guid OrderId { get; init; }
    public required string CustomerId { get; init; }
    public required string TrackingNumber { get; init; }
    public required string Carrier { get; init; }
    public required DateTimeOffset EstimatedDelivery { get; init; }
}

/// <summary>
/// Published when an order is cancelled. Use case: Triggers refund initiation
/// and inventory release workflows.
/// </summary>
public record OrderCancelledEvent : DomainEvent
{
    public override string EventType => "order.cancelled";
    public required Guid OrderId { get; init; }
    public required string CustomerId { get; init; }
    public required string CancellationReason { get; init; }
    public required bool RefundRequired { get; init; }
}

public record OrderLineItem
{
    public required string ProductId { get; init; }
    public required string ProductName { get; init; }
    public required int Quantity { get; init; }
    public required decimal UnitPrice { get; init; }
}
