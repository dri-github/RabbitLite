namespace RabbitLite.Abstractions.Tracing;

/// <summary>
/// Standard AMQP header names used by RabbitLite for distributed tracing.
/// </summary>
public static class RabbitLiteHeaders
{
    /// <summary>
    /// Human-readable trace identifier propagated across messages.
    /// </summary>
    public const string TraceId = "X-Trace-Id";

    /// <summary>
    /// W3C Trace Context <c>traceparent</c> header.
    /// </summary>
    public const string TraceParent = "traceparent";

    /// <summary>
    /// W3C Trace Context <c>tracestate</c> header.
    /// </summary>
    public const string TraceState = "tracestate";
}
