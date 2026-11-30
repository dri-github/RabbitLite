namespace RabbitLite.Connections;

/// <summary>
/// Logical role of a RabbitMQ connection used to isolate publisher and consumer TCP connections.
/// </summary>
public enum RabbitConnectionRole
{
    /// <summary>
    /// Shared or unspecified connection role.
    /// </summary>
    Default = 0,

    /// <summary>
    /// Connection dedicated to publishing operations (<c>_pub</c> suffix when separation is enabled).
    /// </summary>
    Publisher = 1,

    /// <summary>
    /// Connection dedicated to consuming operations (<c>_sub</c> suffix when separation is enabled).
    /// </summary>
    Consumer = 2
}
