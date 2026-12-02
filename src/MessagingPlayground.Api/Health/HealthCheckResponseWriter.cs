using System.Text.Json;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace MessagingPlayground.Api.Health;

/// <summary>Writes health reports as small JSON documents instead of the default plain text.</summary>
public static class HealthCheckResponseWriter
{
    /// <summary>Serialises a health report to the response.</summary>
    public static Task WriteAsync(HttpContext context, HealthReport report)
    {
        context.Response.ContentType = "application/json; charset=utf-8";

        var payload = new
        {
            status = report.Status.ToString(),
            duration = report.TotalDuration.TotalMilliseconds,
            checks = report.Entries.Select(entry => new
            {
                name = entry.Key,
                status = entry.Value.Status.ToString(),
                description = entry.Value.Description,
            }),
        };

        return context.Response.WriteAsync(JsonSerializer.Serialize(payload, JsonSerializerOptions.Web));
    }
}
