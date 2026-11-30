using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NSubstitute;
using RabbitMQ.Client;
using RabbitLite.Abstractions.Consuming;
using RabbitLite.Abstractions.Tracing;
using RabbitLite.Configuration;
using RabbitLite.Connections;
using RabbitLite.Consuming;
using RabbitLite.Serialization;
using Xunit;

namespace RabbitLite.Tests;

public sealed class ConsumerGracefulShutdownTests
{
    private sealed class OrderHandlerState
    {
        public TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource AllowFinish { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public string? ObservedTraceId { get; set; }
        public string? ObservedAmbientTraceId { get; set; }
        public MessageContext? ObservedContext { get; set; }
        public bool WasCancelled { get; set; }
        public bool ShouldThrow { get; set; }
    }

    private sealed class TestOrderHandler(OrderHandlerState state) : IMessageHandler<string>
    {
        public async Task HandleAsync(string message, MessageContext context, CancellationToken ct)
        {
            state.ObservedContext = context;
            state.ObservedTraceId = context.TraceId;
            state.ObservedAmbientTraceId = RabbitTraceContext.CurrentTraceId;
            state.Started.TrySetResult();

            if (state.ShouldThrow)
                throw new InvalidOperationException("Boom");

            try
            {
                await state.AllowFinish.Task.WaitAsync(ct);
            }
            catch (OperationCanceledException)
            {
                state.WasCancelled = true;
                throw;
            }
        }
    }

    [Fact]
    public async Task StopAsync_CancelsConsumerFirst_WaitsForInFlightAck_ThenClosesChannel()
    {
        var callSequence = new List<string>();
        IAsyncBasicConsumer? capturedConsumer = null;

        var channel = Substitute.For<IChannel>();
        channel.IsOpen.Returns(true);
        channel.BasicQosAsync(Arg.Any<uint>(), Arg.Any<ushort>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);
        channel.BasicConsumeAsync(
                Arg.Any<string>(),
                Arg.Any<bool>(),
                Arg.Any<string>(),
                Arg.Any<bool>(),
                Arg.Any<bool>(),
                Arg.Any<IDictionary<string, object?>>(),
                Arg.Any<IAsyncBasicConsumer>(),
                Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                capturedConsumer = ci.Arg<IAsyncBasicConsumer>();
                return Task.FromResult("ctag-1");
            });
        channel.BasicCancelAsync("ctag-1", Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                lock (callSequence) callSequence.Add("BasicCancel");
                return Task.CompletedTask;
            });
        channel.BasicAckAsync(42UL, false, Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                lock (callSequence) callSequence.Add("BasicAck");
                return ValueTask.CompletedTask;
            });
        channel.CloseAsync(Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                lock (callSequence) callSequence.Add("Close");
                return Task.CompletedTask;
            });
        channel.DisposeAsync()
            .Returns(_ =>
            {
                lock (callSequence) callSequence.Add("Dispose");
                return ValueTask.CompletedTask;
            });

        var connection = Substitute.For<IConnection>();
        connection.IsOpen.Returns(true);
        connection.CreateChannelAsync(Arg.Any<CreateChannelOptions?>(), Arg.Any<CancellationToken>()).Returns(channel);

        var connManager = Substitute.For<IRabbitConnectionManager>();
        connManager.GetConnectionAsync("Default", RabbitConnectionRole.Consumer, Arg.Any<CancellationToken>())
            .Returns(connection);

        var serializer = new JsonMessageSerializer([]);
        var serializerProvider = Substitute.For<ISerializerProvider>();
        serializerProvider.GetSerializer("json").Returns(serializer);

        var handlerState = new OrderHandlerState();
        var services = new ServiceCollection();
        services.AddSingleton(handlerState);
        services.AddScoped<TestOrderHandler>();
        await using var sp = services.BuildServiceProvider();

        var options = Options.Create(new RabbitMqOptions
        {
            ConsumerShutdownTimeout = TimeSpan.FromSeconds(5),
            Topology = new TopologyOptions
            {
                Queues = new Dictionary<string, QueueOptions>
                {
                    ["orders.in"] = new QueueOptions { PrefetchCount = 5 }
                }
            }
        });

        var worker = new RabbitConsumerWorker<string, TestOrderHandler>(
            "orders.in",
            connManager,
            serializerProvider,
            sp.GetRequiredService<IServiceScopeFactory>(),
            options,
            NullLogger<RabbitConsumerWorker<string, TestOrderHandler>>.Instance);

        await worker.StartAsync(CancellationToken.None);
        Assert.NotNull(capturedConsumer);

        var body = serializer.Serialize("hello-order");
        var props = new BasicProperties
        {
            MessageId = "msg-1",
            CorrelationId = "corr-1",
            ContentType = "application/json",
            Timestamp = new AmqpTimestamp(1700000000),
            Headers = new Dictionary<string, object?>
            {
                [RabbitLiteHeaders.TraceId] = Encoding.UTF8.GetBytes("trace-abc-123")
            }
        };

        var deliveryTask = capturedConsumer!.HandleBasicDeliverAsync(
            "ctag-1",
            42UL,
            redelivered: false,
            exchange: "orders.events",
            routingKey: "order.created",
            properties: props,
            body: body);

        await handlerState.Started.Task;

        // Trigger StopAsync while message is in flight
        var stopTask = worker.StopAsync(CancellationToken.None);

        // Give StopAsync a moment to send BasicCancel and wait on in-flight work
        await Task.Delay(100);
        Assert.False(stopTask.IsCompleted);

        // Allow in-flight handler to finish
        handlerState.AllowFinish.TrySetResult();
        await Task.WhenAll(deliveryTask, stopTask);

        Assert.Equal(["BasicCancel", "BasicAck", "Close", "Dispose"], callSequence);
        Assert.Equal("trace-abc-123", handlerState.ObservedTraceId);
        Assert.Equal("trace-abc-123", handlerState.ObservedAmbientTraceId);
        Assert.Null(RabbitTraceContext.CurrentTraceId);
        Assert.NotNull(handlerState.ObservedContext);
        Assert.Equal("application/json", handlerState.ObservedContext!.ContentType);
        Assert.Equal(DateTimeOffset.FromUnixTimeSeconds(1700000000), handlerState.ObservedContext.Timestamp);
    }

    [Fact]
    public async Task StopAsync_WhenDrainTimeoutExpires_CancelsHandlerWithoutRoutingToDlx()
    {
        IAsyncBasicConsumer? capturedConsumer = null;

        var channel = Substitute.For<IChannel>();
        channel.IsOpen.Returns(true);
        channel.BasicQosAsync(Arg.Any<uint>(), Arg.Any<ushort>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);
        channel.BasicConsumeAsync(
                Arg.Any<string>(),
                Arg.Any<bool>(),
                Arg.Any<string>(),
                Arg.Any<bool>(),
                Arg.Any<bool>(),
                Arg.Any<IDictionary<string, object?>>(),
                Arg.Any<IAsyncBasicConsumer>(),
                Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                capturedConsumer = ci.Arg<IAsyncBasicConsumer>();
                return Task.FromResult("ctag-timeout");
            });
        channel.BasicCancelAsync("ctag-timeout", Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);
        channel.CloseAsync(Arg.Any<CancellationToken>()).Returns(Task.CompletedTask);
        channel.DisposeAsync().Returns(ValueTask.CompletedTask);

        var connection = Substitute.For<IConnection>();
        connection.IsOpen.Returns(true);
        connection.CreateChannelAsync(Arg.Any<CreateChannelOptions?>(), Arg.Any<CancellationToken>()).Returns(channel);

        var connManager = Substitute.For<IRabbitConnectionManager>();
        connManager.GetConnectionAsync("Default", RabbitConnectionRole.Consumer, Arg.Any<CancellationToken>())
            .Returns(connection);

        var serializer = new JsonMessageSerializer([]);
        var serializerProvider = Substitute.For<ISerializerProvider>();
        serializerProvider.GetSerializer("json").Returns(serializer);

        var handlerState = new OrderHandlerState();
        var services = new ServiceCollection();
        services.AddSingleton(handlerState);
        services.AddScoped<TestOrderHandler>();
        await using var sp = services.BuildServiceProvider();

        var options = Options.Create(new RabbitMqOptions
        {
            ConsumerShutdownTimeout = TimeSpan.FromMilliseconds(120),
            Topology = new TopologyOptions
            {
                Queues = new Dictionary<string, QueueOptions>
                {
                    ["orders.in"] = new QueueOptions()
                }
            }
        });

        var worker = new RabbitConsumerWorker<string, TestOrderHandler>(
            "orders.in",
            connManager,
            serializerProvider,
            sp.GetRequiredService<IServiceScopeFactory>(),
            options,
            NullLogger<RabbitConsumerWorker<string, TestOrderHandler>>.Instance);

        await worker.StartAsync(CancellationToken.None);

        var deliveryTask = capturedConsumer!.HandleBasicDeliverAsync(
            "ctag-timeout",
            99UL,
            redelivered: false,
            exchange: "orders.events",
            routingKey: "order.created",
            properties: new BasicProperties { MessageId = "msg-99" },
            body: serializer.Serialize("stuck-message"));

        await handlerState.Started.Task;
        await worker.StopAsync(CancellationToken.None);
        await deliveryTask;

        Assert.True(handlerState.WasCancelled);
        await channel.DidNotReceive().BasicNackAsync(
            Arg.Any<ulong>(),
            Arg.Any<bool>(),
            Arg.Any<bool>(),
            Arg.Any<CancellationToken>());
    }
}
