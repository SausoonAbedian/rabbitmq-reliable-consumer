using RabbitMQ.Client;

namespace Reliable.Messaging;

public static class RabbitSettings
{
    /// <summary>
    /// A connection factory with automatic recovery on: after a broker restart the client reconnects and
    /// re-declares the queues and consumers it knew about.
    /// </summary>
    public static ConnectionFactory CreateFactory(string clientName) => new()
    {
        // 127.0.0.1, not "localhost": on Windows "localhost" tries IPv6 ::1 first, which the Docker port mapping
        // does not answer, and the client only falls back to IPv4 after a ~21 s connect timeout.
        HostName = Environment.GetEnvironmentVariable("RABBITMQ_HOST") ?? "127.0.0.1",
        Port = int.TryParse(Environment.GetEnvironmentVariable("RABBITMQ_PORT"), out var port) ? port : 5672,
        UserName = Environment.GetEnvironmentVariable("RABBITMQ_USER") ?? "dev",
        Password = Environment.GetEnvironmentVariable("RABBITMQ_PASSWORD") ?? "dev",
        ClientProvidedName = clientName,
        AutomaticRecoveryEnabled = true,
        TopologyRecoveryEnabled = true,
        NetworkRecoveryInterval = TimeSpan.FromSeconds(2),
    };

    public static string SqlConnectionString =>
        Environment.GetEnvironmentVariable("SQL_CONNECTION_STRING")
        ?? "Server=127.0.0.1,14330;Database=reliable;User Id=sa;Password=Reliable_Dev_Pass1;TrustServerCertificate=True;Encrypt=True";
}
