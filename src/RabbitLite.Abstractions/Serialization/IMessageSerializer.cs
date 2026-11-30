namespace RabbitLite.Abstractions.Serialization;

/// <summary>
/// Serializes and deserializes RabbitMQ message payloads for a specific content format.
/// </summary>
public interface IMessageSerializer
{
    /// <summary>
    /// MIME content type written to AMQP <c>content_type</c> properties (for example, <c>application/json</c>).
    /// </summary>
    public string ContentType { get; }

    /// <summary>
    /// Serializes <paramref name="message"/> into a byte buffer.
    /// </summary>
    public ReadOnlyMemory<byte> Serialize<T>(T message);

    /// <summary>
    /// Deserializes <paramref name="body"/> into <typeparamref name="T"/>.
    /// </summary>
    public T Deserialize<T>(ReadOnlyMemory<byte> body);
}
