using KafkaDemo.Consumer.Handlers;
using KafkaDemo.Consumer.Workers;
using KafkaDemo.Infrastructure.Extensions;

var host = Host.CreateDefaultBuilder(args)
    .ConfigureServices((context, services) =>
    {
        services.AddKafkaInfrastructure(context.Configuration);

        // Register all event handlers (scoped so they can use DB contexts, etc.)
        services.AddScoped<OrderPlacedHandler>();
        services.AddScoped<OrderPaymentConfirmedHandler>();
        services.AddScoped<OrderShippedHandler>();
        services.AddScoped<OrderCancelledHandler>();

        // One background service per consumer group / topic combination
        // For higher throughput, run multiple instances of this service
        // and let Kafka partition assignment handle the load distribution
        services.AddHostedService<OrderEventsConsumerWorker>();

        services.AddHealthChecks();
    })
    .Build();

await host.RunAsync();
