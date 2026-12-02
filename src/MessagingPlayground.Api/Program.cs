using MessagingPlayground.Api.Endpoints;
using MessagingPlayground.Api.Health;
using MessagingPlayground.Api.Infrastructure;
using MessagingPlayground.Api.Kafka;
using MessagingPlayground.Api.RabbitMq;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using Scalar.AspNetCore;

var builder = WebApplication.CreateBuilder(args);

// --- Cross-cutting concerns -------------------------------------------------

// ProblemDetails for every error, plus one handler that knows how broker failures map to 503.
builder.Services.AddProblemDetails();
builder.Services.AddExceptionHandler<BrokerUnavailableExceptionHandler>();
builder.Services.AddOpenApi();
builder.Services.AddSingleton(TimeProvider.System);

// --- Options -----------------------------------------------------------------

// Validation runs at startup, so a typo in appsettings.json fails fast instead of at first publish.
builder.Services
    .AddOptions<RabbitMqOptions>()
    .Bind(builder.Configuration.GetSection(RabbitMqOptions.SectionName))
    .ValidateDataAnnotations()
    .ValidateOnStart();

builder.Services
    .AddOptions<KafkaOptions>()
    .Bind(builder.Configuration.GetSection(KafkaOptions.SectionName))
    .ValidateDataAnnotations()
    .ValidateOnStart();

// --- RabbitMQ -----------------------------------------------------------------

builder.Services.AddSingleton<RabbitMqConnection>();
builder.Services.AddSingleton<IRabbitMqPublisher, RabbitMqPublisher>();
builder.Services.AddSingleton<RabbitMqInspector>();

// Two queues, two consumers: the broker pushes the same event to both.
builder.Services.AddHostedService<BillingQueueConsumer>();
builder.Services.AddHostedService<ShippingQueueConsumer>();

// --- Kafka --------------------------------------------------------------------

builder.Services.AddSingleton<KafkaProducer>();
builder.Services.AddSingleton<KafkaInspector>();

// Create the topic before the consumers subscribe; if the broker is down this only logs a warning.
builder.Services.AddHostedService<KafkaTopicInitializer>();

// More than one consumer in the same group, to show Kafka splitting partitions between them.
// Registered as IHostedService rather than with AddHostedService, because AddHostedService
// de-duplicates by implementation type and would silently start only the first instance.
var consumerInstances = builder.Configuration.GetValue($"{KafkaOptions.SectionName}:{nameof(KafkaOptions.ConsumerInstances)}", 2);
for (var i = 1; i <= consumerInstances; i++)
{
    var instanceName = $"consumer-{i}";
    builder.Services.AddSingleton<IHostedService>(provider => new KafkaConsumerService(
        provider.GetRequiredService<ILogger<KafkaConsumerService>>(),
        provider.GetRequiredService<IOptions<KafkaOptions>>(),
        instanceName));
}

// --- Health checks ------------------------------------------------------------

builder.Services
    .AddHealthChecks()
    .AddCheck<RabbitMqHealthCheck>("rabbitmq", tags: ["ready"])
    .AddCheck<KafkaHealthCheck>("kafka", tags: ["ready"]);

var app = builder.Build();

app.UseExceptionHandler();

if (app.Environment.IsDevelopment())
{
    // OpenAPI document at /openapi/v1.json and an interactive UI at /scalar/v1.
    app.MapOpenApi();
    app.MapScalarApiReference();
}

app.MapGet("/", () => Results.Ok(new
    {
        name = "MessagingPlayground",
        description = "The same order event published to RabbitMQ and Kafka, so the differences are observable.",
        endpoints = new[]
        {
            "POST /api/orders",
            "POST /api/rabbitmq/orders",
            "GET  /api/rabbitmq/queues",
            "POST /api/rabbitmq/queues/{queue}/peek",
            "POST /api/kafka/orders",
            "GET  /api/kafka/topic",
            "GET  /api/kafka/consumers",
            "GET  /api/kafka/replay",
            "GET  /api/comparison",
            "GET  /health/live",
            "GET  /health/ready",
        },
    }))
    .ExcludeFromDescription();

// Liveness answers as long as the process is up; readiness also requires both brokers.
app.MapHealthChecks("/health/live", new HealthCheckOptions
{
    Predicate = _ => false,
    ResponseWriter = HealthCheckResponseWriter.WriteAsync,
});

app.MapHealthChecks("/health/ready", new HealthCheckOptions
{
    Predicate = check => check.Tags.Contains("ready"),
    ResponseWriter = HealthCheckResponseWriter.WriteAsync,
});

app.MapOrderEndpoints();
app.MapRabbitMqEndpoints();
app.MapKafkaEndpoints();
app.MapComparisonEndpoints();

app.Run();

/// <summary>Exposed so integration tests can host the API with <c>WebApplicationFactory</c>.</summary>
public partial class Program;
