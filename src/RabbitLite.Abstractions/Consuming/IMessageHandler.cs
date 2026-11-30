namespace RabbitLite.Abstractions.Consuming;

/// <summary>
/// Handles messages consumed from a configured RabbitMQ queue.
/// </summary>
public interface IMessageHandler<in TMessage>
{
    /// <summary>
    /// Processes a deserialized message along with its delivery and tracing metadata.
    /// </summary>
    Task HandleAsync(TMessage message, MessageContext context, CancellationToken ct);
}
