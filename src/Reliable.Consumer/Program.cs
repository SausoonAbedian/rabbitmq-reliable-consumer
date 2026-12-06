using System.Diagnostics;
using Reliable.Consumer;
using Reliable.Messaging;

// Runs as a host process (not a container), so drill.ps1 can start it, keep its process id and kill it.
var retryPolicy = RetryPolicy.FromEnvironment();
var prefetch = ushort.TryParse(Environment.GetEnvironmentVariable("PREFETCH"), out var p) ? p : (ushort)5;

var inbox = new Inbox(RabbitSettings.SqlConnectionString, new OrderLineHandler());

// Fault injection for the duplicate-window drill: die after the SQL commit and before the ack.
if (Environment.GetEnvironmentVariable("FAULT_CRASH_AFTER_COMMIT") == "1")
{
    inbox.AfterCommit = message =>
    {
        JsonLog.Write("fault-crash-after-commit", message.MessageId);
        Process.GetCurrentProcess().Kill();
    };
}

var factory = RabbitSettings.CreateFactory($"reliable-consumer-{Environment.ProcessId}");
await using var connection = await factory.CreateConnectionAsync();
connection.ConnectionShutdownAsync += (_, e) =>
{
    JsonLog.Write("connection-lost", fields: new { reason = e.ReplyText });
    return Task.CompletedTask;
};
connection.RecoverySucceededAsync += (_, _) =>
{
    JsonLog.Write("connection-recovered");
    return Task.CompletedTask;
};

await using var consumer = new ReliableConsumer(connection, inbox, retryPolicy, prefetch);
await consumer.StartAsync();

var stop = new TaskCompletionSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    stop.TrySetResult();
};
await stop.Task;
JsonLog.Write("consumer-stopping");
