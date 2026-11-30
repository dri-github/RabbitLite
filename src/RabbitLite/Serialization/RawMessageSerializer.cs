using RabbitLite.Abstractions.Serialization;

namespace RabbitLite.Serialization;

/// <summary>
/// Pass-through serializer for raw binary payloads (<see cref="byte"/>[], <see cref="ReadOnlyMemory{T}"/>, <see cref="Memory{T}"/>).
/// </summary>
public sealed class RawMessageSerializer : IMessageSerializer
{
    public const string DefaultKey = "raw";
    public const string DefaultContentType = "application/octet-stream";

    public string ContentType => DefaultContentType;

    public ReadOnlyMemory<byte> Serialize<T>(T message)
    {
        if (message is ReadOnlyMemory<byte> readOnlyMemory)
            return readOnlyMemory;

        if (message is Memory<byte> memory)
            return memory;

        if (message is byte[] bytes)
            return bytes;

        throw new NotSupportedException(
            $"RawMessageSerializer only supports byte[], ReadOnlyMemory<byte>, and Memory<byte>, got {typeof(T).FullName}.");
    }

    public T Deserialize<T>(ReadOnlyMemory<byte> body)
    {
        if (typeof(T) == typeof(ReadOnlyMemory<byte>))
            return (T)(object)body;

        if (typeof(T) == typeof(byte[]))
            return (T)(object)body.ToArray();

        if (typeof(T) == typeof(Memory<byte>))
            return (T)(object)new Memory<byte>(body.ToArray());

        throw new NotSupportedException(
            $"RawMessageSerializer only supports byte[], ReadOnlyMemory<byte>, and Memory<byte>, got {typeof(T).FullName}.");
    }
}
