using Microsoft.AspNetCore.Diagnostics;
using Microsoft.AspNetCore.Mvc;

namespace MessagingPlayground.Api.Infrastructure;

/// <summary>
/// Turns broker failures into RFC 9457 ProblemDetails responses. This is the modern replacement for
/// catching exceptions in every endpoint handler: one place owns the mapping, handlers stay readable.
/// </summary>
public sealed class BrokerUnavailableExceptionHandler(ILogger<BrokerUnavailableExceptionHandler> logger)
    : IExceptionHandler
{
    /// <inheritdoc />
    public async ValueTask<bool> TryHandleAsync(HttpContext httpContext, Exception exception, CancellationToken cancellationToken)
    {
        if (exception is not BrokerUnavailableException brokerException)
        {
            return false;
        }

        logger.LogWarning(brokerException, "Request to {Path} failed because {Broker} is unavailable", httpContext.Request.Path, brokerException.Broker);

        httpContext.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;

        var problem = new ProblemDetails
        {
            Status = StatusCodes.Status503ServiceUnavailable,
            Title = "Message broker unavailable",
            Detail = brokerException.Message,
            Type = "https://www.rfc-editor.org/rfc/rfc9110#section-15.6.4",
            Instance = httpContext.Request.Path,
        };
        problem.Extensions["broker"] = brokerException.Broker;

        await httpContext.Response.WriteAsJsonAsync(problem, cancellationToken).ConfigureAwait(false);
        return true;
    }
}
