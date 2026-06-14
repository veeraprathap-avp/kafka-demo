using KafkaDemo.Infrastructure.Extensions;

var builder = WebApplication.CreateBuilder(args);

// ─── Services ────────────────────────────────────────────────────────────────
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(c =>
{
    c.SwaggerDoc("v1", new() { Title = "Order Events Publisher API", Version = "v1" });
});

builder.Services.AddKafkaInfrastructure(builder.Configuration);

builder.Services.AddHealthChecks()
    .AddCheck<KafkaHealthCheck>("kafka");

builder.Services.AddProblemDetails();

// ─── App ─────────────────────────────────────────────────────────────────────
var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.UseExceptionHandler();

// Register all order endpoints
app.MapOrderEndpoints();
app.MapHealthChecks("/health");

app.Run();
