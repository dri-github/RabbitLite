using System.Diagnostics;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitLite.Abstractions.Publishing;
using RabbitLite.Configuration;
using RabbitLite.Diagnostics;
using RabbitLite.Pooling;
using RabbitLite.Serialization;

namespace RabbitLite.Publishing;

/// <summary>
/// High-performance RabbitMQ message publisher backed by <see cref="IRabbitChannelPool"/>
/// with automatic distributed trace ID propagation and raw/named publishing support.
/// </summary>
public sealed class RabbitMessagePublisher(
    IRabbitChannelPool channelPool,
    ISerializerProvider serializerProvider,
    IOptions<RabbitMqOptions> options) : IMessagePublisher
{
    private readonly RabbitMqOptions _options = options.Value;

    public Task PublishAsync<T>(T message, CancellationToken ct = default)
        => PublishTypedAsync(typeof(T).Name, message, publishOptions: null, ct);

    public Task PublishAsync<T>(T message, PublishOptions options, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        return PublishTypedAsync(typeof(T).Name, message, options, ct);
    }

    public Task PublishAsync<T>(string publisherName, T message, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(publisherName);
        return PublishTypedAsync(publisherName, message, publishOptions: null, ct);
    }

    public Task PublishAsync<T>(string publisherName, T message, PublishOptions options, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(publisherName);
        ArgumentNullException.ThrowIfNull(options);
        return PublishTypedAsync(publisherName, message, options, ct);
    }

    public Task PublishRawAsync(string publisherName, ReadOnlyMemory<byte> body, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(publisherName);
        return PublishRawByRouteAsync(publisherName, body, publishOptions: null, ct);
    }

    public Task PublishRawAsync(string publisherName, ReadOnlyMemory<byte> body, PublishOptions options, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(publisherName);
        ArgumentNullException.ThrowIfNull(options);
        return PublishRawByRouteAsync(publisherName, body, options, ct);
    }

    public Task PublishRawAsync(
        string exchange,
        string routingKey,
        ReadOnlyMemory<byte> body,
        string connectionName = "Default",
        PublishOptions? options = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(exchange);
        ArgumentNullException.ThrowIfNull(routingKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionName);

        var effectiveRoutingKey = options?.RoutingKey ?? routingKey;
        var contentType = options?.ContentType ?? RawMessageSerializer.DefaultContentType;
        var persistent = options?.Persistent ?? true;
        var mandatory = options?.Mandatory ?? false;

        return PublishCoreAsync(
            connectionName,
            exchange,
            effectiveRoutingKey,
            body,
            contentType,
            persistent,
            mandatory,
            options,
            ct);
    }

    private Task PublishTypedAsync<T>(
        string publisherName,
        T message,
        PublishOptions? publishOptions,
        CancellationToken ct)
    {
        var route = ResolveRoute(publisherName);
        var serializer = serializerProvider.GetSerializer(route.Serializer);
        var body = serializer.Serialize(message);
        var contentType = publishOptions?.ContentType ?? route.ContentType ?? serializer.ContentType;

        return PublishCoreAsync(
            route.Connection,
            route.Exchange,
            publishOptions?.RoutingKey ?? route.RoutingKey,
            body,
            contentType,
            publishOptions?.Persistent ?? route.Persistent,
            publishOptions?.Mandatory ?? route.Mandatory,
            publishOptions,
            ct);
    }

    private Task PublishRawByRouteAsync(
        string publisherName,
        ReadOnlyMemory<byte> body,
        PublishOptions? publishOptions,
        CancellationToken ct)
    {
        var route = ResolveRoute(publisherName);
        var contentType = publishOptions?.ContentType ?? route.ContentType ?? RawMessageSerializer.DefaultContentType;

        return PublishCoreAsync(
            route.Connection,
            route.Exchange,
            publishOptions?.RoutingKey ?? route.RoutingKey,
            body,
            contentType,
            publishOptions?.Persistent ?? route.Persistent,
            publishOptions?.Mandatory ?? route.Mandatory,
            publishOptions,
            ct);
    }

    private PublisherRouteOptions ResolveRoute(string publisherName)
    {
        if (!_options.Publishers.TryGetValue(publisherName, out var route))
            throw new InvalidOperationException($"Publisher route for '{publisherName}' is not configured.");

        return route;
    }

    private async Task PublishCoreAsync(
        string connectionName,
        string exchange,
        string routingKey,
        ReadOnlyMemory<byte> body,
        string contentType,
        bool persistent,
        bool mandatory,
        PublishOptions? publishOptions,
        CancellationToken ct)
    {
        var messageId = publishOptions?.MessageId ?? Guid.NewGuid().ToString("N");
        var ambientTraceId = _options.EnableTracing
            ? RabbitLiteDiagnostics.TryResolveAmbientTraceId(publishOptions?.TraceId)
            : null;

        using var activity = _options.EnableTracing
            ? RabbitLiteDiagnostics.StartPublishActivity(exchange, routingKey, messageId)
            : null;

        string? traceId = null;
        if (_options.EnableTracing)
        {
            traceId = ambientTraceId ?? (activity is { TraceId: var aTid } && aTid != default
                ? aTid.ToString()
                : ActivityTraceId.CreateRandom().ToString());
        }

        var props = new BasicProperties
        {
            Persistent = persistent,
            ContentType = contentType,
            MessageId = messageId,
            Timestamp = new AmqpTimestamp(DateTimeOffset.UtcNow.ToUnixTimeSeconds()),
            CorrelationId = publishOptions?.CorrelationId
                ?? (_options.EnableTracing ? traceId : Activity.Current?.Id ?? Guid.NewGuid().ToString("N"))
        };

        if (publishOptions?.ReplyTo is not null)
            props.ReplyTo = publishOptions.ReplyTo;

        if (publishOptions?.Expiration is not null)
            props.Expiration = publishOptions.Expiration;

        if (publishOptions?.Priority.HasValue == true)
            props.Priority = publishOptions.Priority.Value;

        if (publishOptions?.Headers is { Count: > 0 } customHeaders)
            props.Headers = new Dictionary<string, object?>(customHeaders, StringComparer.Ordinal);

        if (_options.EnableTracing && traceId is not null)
            RabbitLiteDiagnostics.InjectTraceHeaders(props, activity, traceId);

        var channel = await channelPool.RentAsync(connectionName, ct).ConfigureAwait(false);
        var isFaulted = false;

        try
        {
            await channel.BasicPublishAsync(
                exchange: exchange,
                routingKey: routingKey,
                mandatory: mandatory,
                basicProperties: props,
                body: body,
                cancellationToken: ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            isFaulted = true;
            RabbitLiteDiagnostics.RecordException(activity, ex);
            throw;
        }
        finally
        {
            await channelPool.ReturnAsync(channel, connectionName, isFaulted).ConfigureAwait(false);
        }
    }
}
