using Microsoft.Extensions.Options;
using NSubstitute;
using RabbitMQ.Client;
using RabbitLite.Configuration;
using RabbitLite.Connections;
using Xunit;

namespace RabbitLite.Tests;

public sealed class ConnectionManagerTests
{
    [Fact]
    public async Task SeparatePublisherAndConsumerConnections_EnabledByDefault_OpensPubAndSubConnections()
    {
        var opts = new RabbitMqOptions
        {
            Connections = new Dictionary<string, ConnectionOptions>
            {
                ["Default"] = new ConnectionOptions { HostName = "localhost" }
            }
        };

        Assert.True(opts.SeparatePublisherAndConsumerConnections);

        var createdNames = new List<string>();
        var pubConn = CreateMockConnection(isOpen: true);
        var subConn = CreateMockConnection(isOpen: true);

        await using var manager = new RabbitConnectionManager(
            Options.Create(opts),
            (_, clientName, _) =>
            {
                createdNames.Add(clientName);
                return Task.FromResult(clientName.EndsWith("_pub", StringComparison.Ordinal) ? pubConn : subConn);
            });

        var actualPub = await manager.GetConnectionAsync("Default", RabbitConnectionRole.Publisher);
        var actualSub = await manager.GetConnectionAsync("Default", RabbitConnectionRole.Consumer);
        var actualPubAgain = await manager.GetConnectionAsync("Default", RabbitConnectionRole.Publisher);

        Assert.Same(pubConn, actualPub);
        Assert.Same(pubConn, actualPubAgain);
        Assert.Same(subConn, actualSub);
        Assert.NotSame(actualPub, actualSub);
        Assert.Equal(["Default_pub", "Default_sub"], createdNames);

        var active = manager.GetActiveConnections();
        Assert.Equal(2, active.Count);
        Assert.True(active.ContainsKey("Default_pub"));
        Assert.True(active.ContainsKey("Default_sub"));
    }

    [Fact]
    public async Task SeparatePublisherAndConsumerConnections_Disabled_SharesSingleConnection()
    {
        var opts = new RabbitMqOptions
        {
            SeparatePublisherAndConsumerConnections = false,
            Connections = new Dictionary<string, ConnectionOptions>
            {
                ["Default"] = new ConnectionOptions { HostName = "localhost" }
            }
        };

        var createdNames = new List<string>();
        var sharedConn = CreateMockConnection(isOpen: true);

        await using var manager = new RabbitConnectionManager(
            Options.Create(opts),
            (_, clientName, _) =>
            {
                createdNames.Add(clientName);
                return Task.FromResult(sharedConn);
            });

        var pub = await manager.GetConnectionAsync("Default", RabbitConnectionRole.Publisher);
        var sub = await manager.GetConnectionAsync("Default", RabbitConnectionRole.Consumer);

        Assert.Same(sharedConn, pub);
        Assert.Same(sharedConn, sub);
        Assert.Single(createdNames);
        Assert.Equal("Default", createdNames[0]);
    }

    [Fact]
    public async Task ClientProvidedName_GetsRoleSuffixWhenSeparationEnabled()
    {
        var opts = new RabbitMqOptions
        {
            SeparatePublisherAndConsumerConnections = true,
            Connections = new Dictionary<string, ConnectionOptions>
            {
                ["Main"] = new ConnectionOptions
                {
                    HostName = "localhost",
                    ClientProvidedName = "orders-svc"
                }
            }
        };

        var createdNames = new List<string>();
        await using var manager = new RabbitConnectionManager(
            Options.Create(opts),
            (_, clientName, _) =>
            {
                createdNames.Add(clientName);
                return Task.FromResult(CreateMockConnection(isOpen: true));
            });

        await manager.GetConnectionAsync("Main", RabbitConnectionRole.Publisher);
        await manager.GetConnectionAsync("Main", RabbitConnectionRole.Consumer);

        Assert.Equal(["orders-svc_pub", "orders-svc_sub"], createdNames);
    }

    [Fact]
    public async Task ClosedConnection_IsDisposedAndRecreatedOnNextCall()
    {
        var opts = new RabbitMqOptions
        {
            Connections = new Dictionary<string, ConnectionOptions>
            {
                ["Default"] = new ConnectionOptions { HostName = "localhost" }
            }
        };

        var first = CreateMockConnection(isOpen: true);
        var second = CreateMockConnection(isOpen: true);
        var callCount = 0;

        await using var manager = new RabbitConnectionManager(
            Options.Create(opts),
            (_, _, _) => Task.FromResult(Interlocked.Increment(ref callCount) == 1 ? first : second));

        var c1 = await manager.GetConnectionAsync("Default", RabbitConnectionRole.Publisher);
        Assert.Same(first, c1);

        first.IsOpen.Returns(false);

        var c2 = await manager.GetConnectionAsync("Default", RabbitConnectionRole.Publisher);
        Assert.Same(second, c2);
        await first.Received(1).DisposeAsync();
    }

    [Fact]
    public async Task MissingConnectionConfig_ThrowsInvalidOperationException()
    {
        var opts = new RabbitMqOptions();
        await using var manager = new RabbitConnectionManager(
            Options.Create(opts),
            (_, _, _) => Task.FromResult(CreateMockConnection(isOpen: true)));

        await Assert.ThrowsAsync<InvalidOperationException>(
            () => manager.GetConnectionAsync("Unknown", RabbitConnectionRole.Publisher));
    }

    private static IConnection CreateMockConnection(bool isOpen)
    {
        var conn = Substitute.For<IConnection>();
        conn.IsOpen.Returns(isOpen);
        conn.CloseAsync(Arg.Any<CancellationToken>()).Returns(Task.CompletedTask);
        conn.DisposeAsync().Returns(ValueTask.CompletedTask);
        return conn;
    }
}
