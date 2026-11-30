using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitLite.Abstractions.Consuming;
using RabbitLite.Abstractions.Serialization;
using RabbitLite.Abstractions.Tracing;
using RabbitLite.Configuration;
using RabbitLite.Connections;
using RabbitLite.Diagnostics;
using RabbitLite.Serialization;

namespace RabbitLite.Consuming;

/// <summary>
/// Background consumer worker that processes messages from a configured queue with automatic tracing,
/// scope isolation, Ack/Nack handling, and graceful shutdown draining of in-flight messages.
/// </summary>
public sealed class RabbitConsumerWorker<TMessage, THandler>(
    string queueName,
    IRabbitConnectionManager connectionManager,
    ISerializerProvider serializerProvider,
    IServiceScopeFactory scopeFactory,
    IOptions<RabbitMqOptions> options,
    ILogger<RabbitConsumerWorker<TMessage, THandler>> logger) : BackgroundService
    where THandler : IMessageHandler<TMessage>
{
    private readonly RabbitMqOptions _rootOptions = options.Value;
    private readonly TaskCompletionSource _drainTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private IChannel? _channel;
    private string? _consumerTag;
    private CancellationTokenSource? _handlerCts;
    private TimeSpan _shutdownTimeout = options.Value.ConsumerShutdownTimeout;
    private int _inFlightCount;
    private volatile bool _isStopping;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!_rootOptions.Topology.Queues.TryGetValue(queueName, out var qOpts))
            throw new InvalidOperationException($"Queue '{queueName}' is not configured in Topology.");

        _shutdownTimeout = qOpts.ShutdownTimeout ?? _rootOptions.ConsumerShutdownTimeout;
        var serializer = serializerProvider.GetSerializer(qOpts.Serializer);

        var connection = await connectionManager
            .GetConnectionAsync(qOpts.Connection, RabbitConnectionRole.Consumer, stoppingToken)
            .ConfigureAwait(false);

        var channel = qOpts.ConsumerDispatchConcurrency > 1
            ? await connection.CreateChannelAsync(
                new CreateChannelOptions(
                    publisherConfirmationsEnabled: false,
                    publisherConfirmationTrackingEnabled: false,
                    consumerDispatchConcurrency: qOpts.ConsumerDispatchConcurrency),
                stoppingToken).ConfigureAwait(false)
            : await connection.CreateChannelAsync(cancellationToken: stoppingToken).ConfigureAwait(false);

        Volatile.Write(ref _channel, channel);
        _handlerCts = new CancellationTokenSource();

        await channel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: qOpts.PrefetchCount,
            global: false,
            cancellationToken: stoppingToken).ConfigureAwait(false);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += (_, ea) => HandleReceivedMessageAsync(channel, serializer, ea);

        var consumerTag = await channel.BasicConsumeAsync(
            queue: queueName,
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken).ConfigureAwait(false);

        Volatile.Write(ref _consumerTag, consumerTag);

        try
        {
            await Task.Delay(Timeout.Infinite, stoppingToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Normal shutdown signal.
        }
    }

    private async Task HandleReceivedMessageAsync(
        IChannel channel,
        IMessageSerializer serializer,
        BasicDeliverEventArgs ea)
    {
        Interlocked.Increment(ref _inFlightCount);
        if (_isStopping)
        {
            if (Interlocked.Decrement(ref _inFlightCount) == 0)
                _drainTcs.TrySetResult();
            return;
        }

        System.Diagnostics.Activity? activity = null;
        RabbitTraceContext.TraceScope traceScope = default;

        try
        {
            var messageId = ea.BasicProperties.MessageId ?? string.Empty;
            var traceId = string.Empty;

            if (_rootOptions.EnableTracing)
            {
                var (resolvedTraceId, parentContext) = RabbitLiteDiagnostics.ExtractTraceContext(ea.BasicProperties);
                traceId = resolvedTraceId;
                activity = RabbitLiteDiagnostics.StartConsumeActivity(
                    queueName,
                    ea.Exchange,
                    ea.RoutingKey,
                    messageId,
                    parentContext);
                traceScope = RabbitTraceContext.BeginScope(traceId);
            }

            try
            {
                var message = serializer.Deserialize<TMessage>(ea.Body);

                IReadOnlyDictionary<string, object?>? headers = ea.BasicProperties.Headers switch
                {
                    null => null,
                    IReadOnlyDictionary<string, object?> readOnly => readOnly,
                    var dict => new Dictionary<string, object?>(dict, StringComparer.Ordinal)
                };

                DateTimeOffset? timestamp = ea.BasicProperties.Timestamp.UnixTime > 0
                    ? DateTimeOffset.FromUnixTimeSeconds(ea.BasicProperties.Timestamp.UnixTime)
                    : null;

                var context = new MessageContext(
                    MessageId: messageId,
                    CorrelationId: ea.BasicProperties.CorrelationId,
                    RoutingKey: ea.RoutingKey,
                    Exchange: ea.Exchange,
                    TraceId: traceId,
                    Headers: headers,
                    ContentType: ea.BasicProperties.ContentType,
                    Timestamp: timestamp);

                await using var scope = scopeFactory.CreateAsyncScope();
                var handler = scope.ServiceProvider.GetRequiredService<THandler>();

                var handlerToken = _handlerCts?.Token ?? CancellationToken.None;
                await handler.HandleAsync(message, context, handlerToken).ConfigureAwait(false);

                if (channel.IsOpen)
                {
                    await channel.BasicAckAsync(ea.DeliveryTag, multiple: false, cancellationToken: CancellationToken.None)
                        .ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (_isStopping)
            {
                logger.LogWarning(
                    "Message processing for delivery tag {DeliveryTag} on queue '{Queue}' was cancelled due to shutdown timeout; broker will requeue on channel close.",
                    ea.DeliveryTag,
                    queueName);
            }
            catch (Exception ex)
            {
                RabbitLiteDiagnostics.RecordException(activity, ex);
                logger.LogError(ex, "Error processing message from queue '{Queue}'. Routing to DLX.", queueName);

                if (channel.IsOpen)
                {
                    try
                    {
                        // requeue: false routes the rejected message to Dead Letter Exchange (if configured).
                        await channel.BasicNackAsync(
                            ea.DeliveryTag,
                            multiple: false,
                            requeue: false,
                            cancellationToken: CancellationToken.None).ConfigureAwait(false);
                    }
                    catch (Exception nackEx)
                    {
                        logger.LogWarning(nackEx, "Failed to BasicNack message {DeliveryTag} on queue '{Queue}'.", ea.DeliveryTag, queueName);
                    }
                }
            }
        }
        finally
        {
            traceScope.Dispose();
            activity?.Dispose();

            if (Interlocked.Decrement(ref _inFlightCount) == 0 && _isStopping)
                _drainTcs.TrySetResult();
        }
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        var channel = Volatile.Read(ref _channel);
        var consumerTag = Volatile.Read(ref _consumerTag);

        if (channel is { IsOpen: true } && !string.IsNullOrEmpty(consumerTag))
        {
            try
            {
                await channel.BasicCancelAsync(consumerTag, noWait: false, cancellationToken: cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Failed to BasicCancel consumer '{ConsumerTag}' on queue '{Queue}'.", consumerTag, queueName);
            }
        }

        _isStopping = true;
        Thread.MemoryBarrier();

        if (Volatile.Read(ref _inFlightCount) > 0)
        {
            try
            {
                if (_shutdownTimeout == Timeout.InfiniteTimeSpan)
                {
                    await _drainTcs.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                else if (_shutdownTimeout > TimeSpan.Zero)
                {
                    using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                    timeoutCts.CancelAfter(_shutdownTimeout);
                    await _drainTcs.Task.WaitAsync(timeoutCts.Token).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException)
            {
                logger.LogWarning(
                    "Shutdown timeout ({Timeout}) expired for queue '{Queue}' with {Remaining} in-flight message(s).",
                    _shutdownTimeout,
                    queueName,
                    Volatile.Read(ref _inFlightCount));
            }
        }

        var handlerCts = Interlocked.Exchange(ref _handlerCts, null);
        if (handlerCts is not null)
        {
            try
            {
                await handlerCts.CancelAsync().ConfigureAwait(false);
            }
            catch
            {
                // Ignore cancellation callback exceptions on shutdown.
            }
        }

        await base.StopAsync(cancellationToken).ConfigureAwait(false);

        channel = Interlocked.Exchange(ref _channel, null);
        if (channel is not null)
        {
            try
            {
                if (channel.IsOpen)
                    await channel.CloseAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Error closing RabbitMQ channel for queue '{Queue}'.", queueName);
            }

            try
            {
                await channel.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
                // Ignore dispose errors during shutdown.
            }
        }

        handlerCts?.Dispose();
    }
}
