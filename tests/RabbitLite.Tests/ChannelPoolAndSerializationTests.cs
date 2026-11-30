using System.Text.Json.Serialization;
using Microsoft.Extensions.Options;
using NSubstitute;
using RabbitMQ.Client;
using RabbitLite.Configuration;
using RabbitLite.Connections;
using RabbitLite.Pooling;
using RabbitLite.Serialization;
using Xunit;

namespace RabbitLite.Tests;

[JsonSerializable(typeof(ChannelPoolAndSerializationTests.TestDto))]
internal partial class TestJsonContext : JsonSerializerContext;

public sealed partial class ChannelPoolAndSerializationTests
{
    public sealed record TestDto(int Id, string Name);

    [Fact]
    public async Task RabbitChannelPool_FaultedReturn_UnblocksWaitingCallerWithoutDeadlock()
    {
        var ch1 = Substitute.For<IChannel>();
        ch1.IsOpen.Returns(true);
        ch1.CloseAsync(Arg.Any<CancellationToken>()).Returns(Task.CompletedTask);
        ch1.DisposeAsync().Returns(ValueTask.CompletedTask);

        var ch2 = Substitute.For<IChannel>();
        ch2.IsOpen.Returns(true);
        ch2.CloseAsync(Arg.Any<CancellationToken>()).Returns(Task.CompletedTask);
        ch2.DisposeAsync().Returns(ValueTask.CompletedTask);

        var callCount = 0;
        var connection = Substitute.For<IConnection>();
        connection.IsOpen.Returns(true);
        connection.CreateChannelAsync(Arg.Any<CreateChannelOptions>(), Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromResult(Interlocked.Increment(ref callCount) == 1 ? ch1 : ch2));

        var connManager = Substitute.For<IRabbitConnectionManager>();
        connManager.GetConnectionAsync("Default", RabbitConnectionRole.Publisher, Arg.Any<CancellationToken>())
            .Returns(connection);

        await using var pool = new RabbitChannelPool(
            connManager,
            Options.Create(new RabbitMqOptions { ChannelPoolSize = 1 }));

        var first = await pool.RentAsync();
        Assert.Same(ch1, first);

        // Second caller blocks because ChannelPoolSize == 1
        var waitingRent = pool.RentAsync().AsTask();
        await Task.Delay(50);
        Assert.False(waitingRent.IsCompleted);

        // Return first channel as faulted; previously this caused a permanent deadlock
        await pool.ReturnAsync(first, isFaulted: true);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        var second = await waitingRent.WaitAsync(cts.Token);

        Assert.Same(ch2, second);
        await ch1.Received(1).DisposeAsync();
    }

    [Fact]
    public void JsonMessageSerializer_WorksWithDefaultReflectionAndWithSourceGenContext()
    {
        var dto = new TestDto(7, "Rabbit");

        var defaultSerializer = new JsonMessageSerializer([]);
        var bytesDefault = defaultSerializer.Serialize(dto);
        Assert.Equal(dto, defaultSerializer.Deserialize<TestDto>(bytesDefault));

        var aotSerializer = new JsonMessageSerializer([new TestJsonContext()]);
        var bytesAot = aotSerializer.Serialize(dto);
        Assert.Equal(dto, aotSerializer.Deserialize<TestDto>(bytesAot));
    }

    [Fact]
    public void RawMessageSerializer_RoundTripsBinaryPayloads()
    {
        var serializer = new RawMessageSerializer();
        Assert.Equal("application/octet-stream", serializer.ContentType);

        var raw = new byte[] { 1, 2, 3, 4 };
        var serialized = serializer.Serialize(raw);
        Assert.Equal(raw, serialized.ToArray());

        var deserializedArray = serializer.Deserialize<byte[]>(serialized);
        var deserializedMemory = serializer.Deserialize<ReadOnlyMemory<byte>>(serialized);

        Assert.Equal(raw, deserializedArray);
        Assert.Equal(raw, deserializedMemory.ToArray());
        Assert.Throws<NotSupportedException>(() => serializer.Serialize("not-bytes"));
    }
}
