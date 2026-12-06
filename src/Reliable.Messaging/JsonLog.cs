using System.Text.Json;

namespace Reliable.Messaging;

/// <summary>
/// One JSON object per line on standard output, with the message id on every message-related line,
/// so a log file can be filtered by id and counted by a script.
/// </summary>
public static class JsonLog
{
    private static readonly object Gate = new();

    public static void Write(string evt, string? messageId = null, object? fields = null)
    {
        var entry = new Dictionary<string, object?>
        {
            ["ts"] = DateTime.UtcNow.ToString("O"),
            ["event"] = evt,
        };
        if (messageId is not null) entry["messageId"] = messageId;
        if (fields is not null)
        {
            foreach (var property in fields.GetType().GetProperties())
                entry[property.Name] = property.GetValue(fields);
        }

        var line = JsonSerializer.Serialize(entry);
        lock (Gate)
        {
            Console.Out.WriteLine(line);
            Console.Out.Flush();
        }
    }
}
