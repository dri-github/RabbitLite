namespace RabbitLite.Abstractions.Consuming;

/// <summary>
/// Metadata associated with a consumed RabbitMQ message.
/// </summary>
public sealed record MessageContext(
    string MessageId,
    string? CorrelationId,
    string RoutingKey,
    string Exchange,
    string TraceId = "",
    IReadOnlyDictionary<string, object?>? Headers = null,
    string? ContentType = null,
    DateTimeOffset? Timestamp = null);
