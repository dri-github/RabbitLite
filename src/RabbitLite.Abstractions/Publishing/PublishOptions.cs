namespace RabbitLite.Abstractions.Publishing;

/// <summary>
/// Optional per-message overrides and AMQP properties for publishing a message.
/// </summary>
public sealed class PublishOptions
{
    /// <summary>
    /// Overrides the routing key configured on the publisher route.
    /// </summary>
    public string? RoutingKey { get; init; }

    /// <summary>
    /// Overrides the AMQP <c>content_type</c> property.
    /// </summary>
    public string? ContentType { get; init; }

    /// <summary>
    /// Overrides the auto-generated <c>message_id</c>.
    /// </summary>
    public string? MessageId { get; init; }

    /// <summary>
    /// Sets the AMQP <c>correlation_id</c>. When omitted, the resolved trace ID is used if tracing is enabled.
    /// </summary>
    public string? CorrelationId { get; init; }

    /// <summary>
    /// Explicit trace identifier to propagate with the message.
    /// When omitted, the library automatically resolves it from <see cref="System.Diagnostics.Activity.Current"/>,
    /// <see cref="Tracing.RabbitTraceContext.CurrentTraceId"/>, or generates a new W3C trace ID.
    /// </summary>
    public string? TraceId { get; init; }

    /// <summary>
    /// Sets the AMQP <c>reply_to</c> property (commonly used for RPC response queues).
    /// </summary>
    public string? ReplyTo { get; init; }

    /// <summary>
    /// Sets the per-message TTL in milliseconds as a string (AMQP <c>expiration</c> property).
    /// </summary>
    public string? Expiration { get; init; }

    /// <summary>
    /// Sets the AMQP message priority (0–255, depending on queue <c>x-max-priority</c>).
    /// </summary>
    public byte? Priority { get; init; }

    /// <summary>
    /// Overrides message persistence (delivery mode 2 when <c>true</c>, 1 when <c>false</c>).
    /// </summary>
    public bool? Persistent { get; init; }

    /// <summary>
    /// Overrides the AMQP <c>mandatory</c> publish flag.
    /// </summary>
    public bool? Mandatory { get; init; }

    /// <summary>
    /// Additional custom AMQP headers to include with the message.
    /// </summary>
    public IDictionary<string, object?>? Headers { get; init; }
}
