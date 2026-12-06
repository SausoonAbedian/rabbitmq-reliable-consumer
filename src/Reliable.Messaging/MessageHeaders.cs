using System.Text;

namespace Reliable.Messaging;

/// <summary>Custom headers. The message id itself travels in the standard message-id property.</summary>
public static class MessageHeaders
{
    /// <summary>Retries already made. 0 (or absent) on the first delivery.</summary>
    public const string Attempt = "x-attempt";

    /// <summary>The last error, set on a message sent to a delay queue.</summary>
    public const string LastError = "x-last-error";

    /// <summary>Why the message was parked, set on a message sent to the parking lot.</summary>
    public const string FailureReason = "x-failure-reason";

    /// <summary>When the message was parked (UTC, ISO 8601).</summary>
    public const string ParkedAt = "x-parked-at";

    public static int ReadInt(IDictionary<string, object?>? headers, string name)
    {
        if (headers is null || !headers.TryGetValue(name, out var value) || value is null) return 0;
        return value switch
        {
            int i => i,
            long l => (int)l,
            byte[] bytes => int.Parse(Encoding.UTF8.GetString(bytes)),
            _ => Convert.ToInt32(value),
        };
    }

    public static string? ReadString(IDictionary<string, object?>? headers, string name)
    {
        if (headers is null || !headers.TryGetValue(name, out var value) || value is null) return null;
        // The broker hands string headers back as UTF-8 bytes.
        return value is byte[] bytes ? Encoding.UTF8.GetString(bytes) : value.ToString();
    }
}
