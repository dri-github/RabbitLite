namespace RabbitLite.Abstractions.Publishing;

/// <summary>
/// Publishes typed or raw binary messages to RabbitMQ.
/// </summary>
public interface IMessagePublisher
{
    /// <summary>
    /// Serializes and publishes <paramref name="message"/> using the publisher route whose key matches <c>typeof(T).Name</c>.
    /// </summary>
    Task PublishAsync<T>(
        T message,
        CancellationToken ct = default);

    /// <summary>
    /// Serializes and publishes <paramref name="message"/> using the publisher route whose key matches <c>typeof(T).Name</c>,
    /// applying per-message <paramref name="options"/>.
    /// </summary>
    Task PublishAsync<T>(
        T message,
        PublishOptions options,
        CancellationToken ct = default);

    /// <summary>
    /// Serializes and publishes <paramref name="message"/> using the explicitly named publisher configuration <paramref name="publisherName"/>.
    /// </summary>
    Task PublishAsync<T>(
        string publisherName,
        T message,
        CancellationToken ct = default);

    /// <summary>
    /// Serializes and publishes <paramref name="message"/> using the explicitly named publisher configuration <paramref name="publisherName"/>
    /// and per-message <paramref name="options"/>.
    /// </summary>
    Task PublishAsync<T>(
        string publisherName,
        T message,
        PublishOptions options,
        CancellationToken ct = default);

    /// <summary>
    /// Publishes a raw binary payload without invoking any serializer, using the named publisher configuration <paramref name="publisherName"/>.
    /// Accepts <see cref="byte"/>[] via implicit conversion to <see cref="ReadOnlyMemory{T}"/>.
    /// </summary>
    Task PublishRawAsync(
        string publisherName,
        ReadOnlyMemory<byte> body,
        CancellationToken ct = default);

    /// <summary>
    /// Publishes a raw binary payload without invoking any serializer, using the named publisher configuration <paramref name="publisherName"/>
    /// and per-message <paramref name="options"/>.
    /// </summary>
    Task PublishRawAsync(
        string publisherName,
        ReadOnlyMemory<byte> body,
        PublishOptions options,
        CancellationToken ct = default);

    /// <summary>
    /// Publishes a raw binary payload directly to the specified <paramref name="exchange"/> and <paramref name="routingKey"/>
    /// without requiring a named entry in <c>Publishers</c> configuration.
    /// </summary>
    Task PublishRawAsync(
        string exchange,
        string routingKey,
        ReadOnlyMemory<byte> body,
        string connectionName = "Default",
        PublishOptions? options = null,
        CancellationToken ct = default);
}
