using MessagingPlayground.Api.Comparison;
using Microsoft.AspNetCore.Http.HttpResults;

namespace MessagingPlayground.Api.Endpoints;

/// <summary>Serves the comparison table the README is built around, as JSON.</summary>
public static class ComparisonEndpoints
{
    /// <summary>Maps the comparison endpoint.</summary>
    public static IEndpointRouteBuilder MapComparisonEndpoints(this IEndpointRouteBuilder app)
    {
        app.MapGet("/api/comparison", GetComparison)
            .WithTags("Comparison")
            .WithName("GetComparison")
            .WithSummary("How RabbitMQ and Kafka differ, aspect by aspect")
            .Produces<ComparisonResponse>();

        return app;
    }

    private static Ok<ComparisonResponse> GetComparison() => TypedResults.Ok(ComparisonData.Build());
}
