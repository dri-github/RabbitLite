using System.Diagnostics;
using Microsoft.Extensions.Options;
using NSubstitute;
using RabbitMQ.Client;
using RabbitLite.Abstractions.Publishing;
using RabbitLite.Abstractions.Serialization;
using RabbitLite.Abstractions.Tracing;
using RabbitLite.Configuration;
using RabbitLite.Diagnostics;
using RabbitLite.Pooling;
using RabbitLite.Publishing;
using RabbitLite.Serialization;
using Xunit;

namespace RabbitLite.Tests;

public sealed class PublisherAndTracingTests
{
    public sealed record SampleOrder(Guid Id, decimal Amount);

    [Fact]
    public async Task PublishAsync_ByTypeAndByPublisherName_UsesExpectedRoutesAndTracingHeaders()
    {
        var channel = CreateCapturingChannel(out var captured);
        var pool = CreateMockPool(channel);

        var opts = Options.Create(new RabbitMqOptions
        {
            Publishers = new Dictionary<string, PublisherRouteOptions>
            {
                ["SampleOrder"] = new PublisherRouteOptions
                {
                    Connection = "Default",
                    Exchange = "orders.events",
                    RoutingKey = "order.created"
                },
                ["PriorityOrderRoute"] = new PublisherRouteOptions
                {
                    Connection = "Analytics",
                    Exchange = "orders.priority",
                    RoutingKey = "order.vip"
                }
            }
        });

        var serializerProvider = Substitute.For<ISerializerProvider>();
        serializerProvider.GetSerializer("json").Returns(new JsonMessageSerializer([]));

        var publisher = new RabbitMessagePublisher(pool, serializerProvider, opts);
        var order = new SampleOrder(Guid.NewGuid(), 99.5m);

        await publisher.PublishAsync(order);
        await publisher.PublishAsync("PriorityOrderRoute", order);

        Assert.Equal(2, captured.Count);

        var first = captured[0];
        Assert.Equal("orders.events", first.Exchange);
        Assert.Equal("order.created", first.RoutingKey);
        Assert.Equal("application/json", first.Properties.ContentType);
        Assert.NotNull(first.Properties.Headers);
        Assert.True(first.Properties.Headers!.TryGetValue(RabbitLiteHeaders.TraceId, out var traceObj));
        var traceId = Assert.IsType<string>(traceObj);
        Assert.Equal(32, traceId.Length);
        Assert.Equal(traceId, first.Properties.CorrelationId);
        Assert.True(first.Properties.Headers.ContainsKey(RabbitLiteHeaders.TraceParent));

        var second = captured[1];
        Assert.Equal("orders.priority", second.Exchange);
        Assert.Equal("order.vip", second.RoutingKey);
        await pool.Received(1).RentAsync("Analytics", Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishRawAsync_ByNameAndDirect_BypassesSerializerAndPreservesPayload()
    {
        var channel = CreateCapturingChannel(out var captured);
        var pool = CreateMockPool(channel);

        var opts = Options.Create(new RabbitMqOptions
        {
            Publishers = new Dictionary<string, PublisherRouteOptions>
            {
                ["RawBinaryRoute"] = new PublisherRouteOptions
                {
                    Connection = "Default",
                    Exchange = "telemetry.raw",
                    RoutingKey = "sensor.bin"
                }
            }
        });

        var serializerProvider = Substitute.For<ISerializerProvider>();
        var publisher = new RabbitMessagePublisher(pool, serializerProvider, opts);

        var payload = new byte[] { 0xDE, 0xAD, 0xBE, 0xEF };
        var customHeaders = new Dictionary<string, object?> { ["x-source"] = "edge-gw" };

        await publisher.PublishRawAsync("RawBinaryRoute", payload, new PublishOptions
        {
            RoutingKey = "sensor.v2",
            Headers = customHeaders,
            Expiration = "60000",
            Priority = 5
        });

        await publisher.PublishRawAsync("custom.ex", "custom.rk", payload.AsMemory());

        // No serializer should have been resolved for raw publishing
        serializerProvider.DidNotReceiveWithAnyArgs().GetSerializer(default!);

        // Caller dictionary must not be mutated
        Assert.Single(customHeaders);

        Assert.Equal(2, captured.Count);

        var routeCall = captured[0];
        Assert.Equal("telemetry.raw", routeCall.Exchange);
        Assert.Equal("sensor.v2", routeCall.RoutingKey);
        Assert.Equal("application/octet-stream", routeCall.Properties.ContentType);
        Assert.Equal("60000", routeCall.Properties.Expiration);
        Assert.Equal((byte)5, routeCall.Properties.Priority);
        Assert.Equal("edge-gw", routeCall.Properties.Headers!["x-source"]);
        Assert.Equal(payload, routeCall.Body);

        var directCall = captured[1];
        Assert.Equal("custom.ex", directCall.Exchange);
        Assert.Equal("custom.rk", directCall.RoutingKey);
        Assert.Equal(payload, directCall.Body);
    }

    [Fact]
    public async Task PublishAsync_PropagatesAmbientRabbitTraceContextAndOpenTelemetryActivity()
    {
        var channel = CreateCapturingChannel(out var captured);
        var pool = CreateMockPool(channel);

        var opts = Options.Create(new RabbitMqOptions
        {
            Publishers = new Dictionary<string, PublisherRouteOptions>
            {
                ["SampleOrder"] = new PublisherRouteOptions
                {
                    Exchange = "orders.events",
                    RoutingKey = "order.created"
                }
            }
        });

        var serializerProvider = Substitute.For<ISerializerProvider>();
        serializerProvider.GetSerializer("json").Returns(new JsonMessageSerializer([]));
        var publisher = new RabbitMessagePublisher(pool, serializerProvider, opts);

        var recordedActivities = new List<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == RabbitLiteDiagnostics.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity => recordedActivities.Add(activity)
        };
        ActivitySource.AddActivityListener(listener);

        const string expectedTraceId = "4bf92f3577b34da6a3ce929d0e0e4736";
        using (RabbitTraceContext.BeginScope(expectedTraceId))
        {
            await publisher.PublishAsync(new SampleOrder(Guid.NewGuid(), 12.34m));
        }

        Assert.Single(captured);
        Assert.Equal(expectedTraceId, captured[0].Properties.Headers![RabbitLiteHeaders.TraceId]);

        Assert.Single(recordedActivities);
        Assert.Equal(ActivityKind.Producer, recordedActivities[0].Kind);
        Assert.Equal("rabbitmq", recordedActivities[0].GetTagItem("messaging.system"));
        Assert.Equal("orders.events", recordedActivities[0].GetTagItem("messaging.destination.name"));
    }

    [Fact]
    public async Task PublishAsync_WithTracingDisabled_DoesNotInjectTraceHeaders()
    {
        var channel = CreateCapturingChannel(out var captured);
        var pool = CreateMockPool(channel);

        var opts = Options.Create(new RabbitMqOptions
        {
            EnableTracing = false,
            Publishers = new Dictionary<string, PublisherRouteOptions>
            {
                ["RawRoute"] = new PublisherRouteOptions
                {
                    Exchange = "ex",
                    RoutingKey = "rk"
                }
            }
        });

        var publisher = new RabbitMessagePublisher(pool, Substitute.For<ISerializerProvider>(), opts);
        await publisher.PublishRawAsync("RawRoute", new byte[] { 1, 2, 3 });

        Assert.Single(captured);
        Assert.Null(captured[0].Properties.Headers);
    }

    private sealed record CapturedPublish(
        string Exchange,
        string RoutingKey,
        bool Mandatory,
        BasicProperties Properties,
        byte[] Body);

    private static IChannel CreateCapturingChannel(out List<CapturedPublish> captured)
    {
        var list = new List<CapturedPublish>();
        captured = list;

        var channel = Substitute.For<IChannel>();
        channel.IsOpen.Returns(true);
        channel.BasicPublishAsync(
                Arg.Any<string>(),
                Arg.Any<string>(),
                Arg.Any<bool>(),
                Arg.Any<BasicProperties>(),
                Arg.Any<ReadOnlyMemory<byte>>(),
                Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                list.Add(new CapturedPublish(
                    ci.ArgAt<string>(0),
                    ci.ArgAt<string>(1),
                    ci.ArgAt<bool>(2),
                    ci.ArgAt<BasicProperties>(3),
                    ci.ArgAt<ReadOnlyMemory<byte>>(4).ToArray()));
                return ValueTask.CompletedTask;
            });

        return channel;
    }

    private static IRabbitChannelPool CreateMockPool(IChannel channel)
    {
        var pool = Substitute.For<IRabbitChannelPool>();
        pool.RentAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(channel));
        pool.ReturnAsync(Arg.Any<IChannel>(), Arg.Any<string>(), Arg.Any<bool>())
            .Returns(ValueTask.CompletedTask);
        return pool;
    }
}
