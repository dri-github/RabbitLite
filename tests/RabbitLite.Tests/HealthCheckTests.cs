using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using NSubstitute;
using RabbitMQ.Client;
using RabbitLite.Configuration;
using RabbitLite.Connections;
using RabbitLite.DependencyInjection;
using RabbitLite.HealthChecks;
using Xunit;

namespace RabbitLite.Tests;

public sealed class HealthCheckTests
{
    [Fact]
    public async Task CheckHealthAsync_ReturnsHealthy_WhenAllActiveConnectionsAreOpen()
    {
        var pubConn = Substitute.For<IConnection>();
        pubConn.IsOpen.Returns(true);
        var subConn = Substitute.For<IConnection>();
        subConn.IsOpen.Returns(true);

        var manager = Substitute.For<IRabbitConnectionManager>();
        manager.GetActiveConnections().Returns(new Dictionary<string, IConnection>
        {
            ["Default_pub"] = pubConn,
            ["Default_sub"] = subConn
        });

        var options = Options.Create(new RabbitMqOptions
        {
            Connections = new Dictionary<string, ConnectionOptions>
            {
                ["Default"] = new ConnectionOptions()
            }
        });

        var healthCheck = new RabbitMqHealthCheck(manager, options);
        var result = await healthCheck.CheckHealthAsync(new HealthCheckContext());

        Assert.Equal(HealthStatus.Healthy, result.Status);
        Assert.Equal("Open", result.Data["Default_pub"]);
        Assert.Equal("Open", result.Data["Default_sub"]);
    }

    [Fact]
    public async Task CheckHealthAsync_ReturnsUnhealthy_WhenAnyActiveConnectionIsClosed()
    {
        var pubConn = Substitute.For<IConnection>();
        pubConn.IsOpen.Returns(true);
        var subConn = Substitute.For<IConnection>();
        subConn.IsOpen.Returns(false);

        var manager = Substitute.For<IRabbitConnectionManager>();
        manager.GetActiveConnections().Returns(new Dictionary<string, IConnection>
        {
            ["Default_pub"] = pubConn,
            ["Default_sub"] = subConn
        });

        var options = Options.Create(new RabbitMqOptions
        {
            Connections = new Dictionary<string, ConnectionOptions>
            {
                ["Default"] = new ConnectionOptions()
            }
        });

        var healthCheck = new RabbitMqHealthCheck(manager, options);
        var result = await healthCheck.CheckHealthAsync(new HealthCheckContext());

        Assert.Equal(HealthStatus.Unhealthy, result.Status);
        Assert.Equal("Open", result.Data["Default_pub"]);
        Assert.Equal("Closed", result.Data["Default_sub"]);
    }

    [Fact]
    public async Task CheckHealthAsync_ReturnsUnhealthy_WhenConnectionCreationThrows()
    {
        var manager = Substitute.For<IRabbitConnectionManager>();
        manager.GetActiveConnections().Returns(new Dictionary<string, IConnection>());
        manager.GetConnectionAsync("Default", Arg.Any<RabbitConnectionRole>(), Arg.Any<CancellationToken>())
            .Returns<IConnection>(_ => throw new InvalidOperationException("Broker unreachable"));

        var options = Options.Create(new RabbitMqOptions
        {
            Connections = new Dictionary<string, ConnectionOptions>
            {
                ["Default"] = new ConnectionOptions()
            }
        });

        var healthCheck = new RabbitMqHealthCheck(manager, options);
        var result = await healthCheck.CheckHealthAsync(new HealthCheckContext());

        Assert.Equal(HealthStatus.Unhealthy, result.Status);
        Assert.NotNull(result.Exception);
    }

    [Fact]
    public async Task CheckHealthAsync_SpecificConnectionName_ChecksOnlyTargetConnection()
    {
        var mainConn = Substitute.For<IConnection>();
        mainConn.IsOpen.Returns(true);
        var brokenOther = Substitute.For<IConnection>();
        brokenOther.IsOpen.Returns(false);

        var manager = Substitute.For<IRabbitConnectionManager>();
        manager.GetActiveConnections().Returns(new Dictionary<string, IConnection>
        {
            ["Primary_pub"] = mainConn,
            ["Analytics_sub"] = brokenOther
        });

        var options = Options.Create(new RabbitMqOptions
        {
            Connections = new Dictionary<string, ConnectionOptions>
            {
                ["Primary"] = new ConnectionOptions(),
                ["Analytics"] = new ConnectionOptions()
            }
        });

        var healthCheck = new RabbitMqHealthCheck(manager, options, connectionName: "Primary");
        var result = await healthCheck.CheckHealthAsync(new HealthCheckContext());

        Assert.Equal(HealthStatus.Healthy, result.Status);
        Assert.Single(result.Data);
        Assert.Equal("Open", result.Data["Primary_pub"]);
    }

    [Fact]
    public async Task AddRabbitMqHealthCheck_RegistersInDiAndExecutesViaHealthCheckService()
    {
        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["RabbitMQ:Connections:Default:HostName"] = "localhost"
            })
            .Build();

        var openConn = Substitute.For<IConnection>();
        openConn.IsOpen.Returns(true);

        var mockManager = Substitute.For<IRabbitConnectionManager>();
        mockManager.GetActiveConnections().Returns(new Dictionary<string, IConnection>
        {
            ["Default_pub"] = openConn
        });

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddRabbitMq(config.GetSection("RabbitMQ"));
        services.AddSingleton(mockManager);
        services.AddRabbitMqHealthCheck(tags: ["ready"]);

        await using var provider = services.BuildServiceProvider();
        var hcService = provider.GetRequiredService<HealthCheckService>();
        var report = await hcService.CheckHealthAsync();

        Assert.Equal(HealthStatus.Healthy, report.Status);
        Assert.True(report.Entries.ContainsKey("rabbitmq"));
    }
}
