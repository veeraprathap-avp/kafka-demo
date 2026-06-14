using KafkaDemo.Consumer.Handlers;
using KafkaDemo.Domain.Events;
using KafkaDemo.Infrastructure.Kafka;
using KafkaDemo.Shared.Configuration;
using KafkaDemo.Shared.Messaging;
using Microsoft.Extensions.Options;

namespace KafkaDemo.Consumer.Workers;

/// <summary>
/// Concrete consumer for the "order-events" topic.
/// Deserializes the event envelope, then routes to the correct typed handler
/// based on the EventType header — dispatcher pattern.
///
/// This single consumer handles ALL order event types on the topic.
/// It uses IServiceScopeFactory so each message processing gets a fresh
/// DI scope (important for scoped services like DbContext).
/// </summary>
public sealed class OrderEventsConsumerWorker : KafkaConsumerBase<OrderEventWrapper>
{
    private readonly IServiceScopeFactory _scopeFactory;

    public OrderEventsConsumerWorker(
        IOptions<KafkaSettings> settings,
        IServiceScopeFactory scopeFactory,
        ILogger<OrderEventsConsumerWorker> logger)
        : base(settings, logger)
    {
        _scopeFactory = scopeFactory;
    }

    protected override string Topic => "order-events";

    protected override async Task ProcessMessageAsync(
        MessageEnvelope<OrderEventWrapper> envelope,
        MessageContext context,
        CancellationToken cancellationToken)
    {
        // Create a fresh DI scope per message so scoped services (DbContext etc.) are isolated
        await using var scope = _scopeFactory.CreateAsyncScope();

        Logger.LogInformation(
            "Dispatching {EventType} | CorrelationId={CorrelationId}",
            envelope.EventType, envelope.CorrelationId);

        // Route based on event type — avoids a giant if-else chain
        await (envelope.EventType switch
        {
            "order.placed" => HandleTyped<OrderPlacedEvent, OrderPlacedHandler>(
                envelope, context, scope, cancellationToken),

            "order.payment_confirmed" => HandleTyped<OrderPaymentConfirmedEvent, OrderPaymentConfirmedHandler>(
                envelope, context, scope, cancellationToken),

            "order.shipped" => HandleTyped<OrderShippedEvent, OrderShippedHandler>(
                envelope, context, scope, cancellationToken),

            "order.cancelled" => HandleTyped<OrderCancelledEvent, OrderCancelledHandler>(
                envelope, context, scope, cancellationToken),

            _ => throw new NotSupportedException($"Unknown event type: {envelope.EventType}")
        });
    }

    private static async Task HandleTyped<TEvent, THandler>(
        MessageEnvelope<OrderEventWrapper> envelope,
        MessageContext context,
        AsyncServiceScope scope,
        CancellationToken ct)
        where TEvent : DomainEvent
        where THandler : IEventHandler<TEvent>
    {
        // Re-serialize the Data section and deserialize into the concrete event type
        // This is a lightweight approach without a schema registry
        var json = System.Text.Json.JsonSerializer.Serialize(envelope.Data);
        var concreteEvent = System.Text.Json.JsonSerializer.Deserialize<TEvent>(json,
            new System.Text.Json.JsonSerializerOptions { PropertyNameCaseInsensitive = true })
            ?? throw new InvalidOperationException($"Could not deserialize {typeof(TEvent).Name}");

        var handler = scope.ServiceProvider.GetRequiredService<THandler>();
        await handler.HandleAsync(concreteEvent, context, ct);
    }
}

/// <summary>
/// Wrapper type used for initial deserialization.
/// We first deserialize into this to read EventType,
/// then re-deserialize Data into the concrete event.
/// </summary>
public record OrderEventWrapper : DomainEvent
{
    public override string EventType => "wrapper";
}
