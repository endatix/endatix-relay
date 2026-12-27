using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Endatix.Outbox.Engine.IntegrationTests;

/// <summary>
/// Per-test SQL Server outbox table + a real <see cref="SqlOutboxClaimStore"/> over it. Column types mirror
/// endatix's SQL Server mapping of the outbox: <c>datetime2</c> timestamps, <c>nvarchar</c> text, and a nullable
/// <c>nvarchar(max)</c> MessageBody.
/// </summary>
internal sealed class SqlServerOutboxTestStore : IAsyncDisposable
{
    private readonly string _connectionString;

    public string Table { get; } = "outbox_" + Guid.NewGuid().ToString("N");

    public SqlOutboxClaimStore ClaimStore { get; }

    public SqlServerOutboxTestStore(string connectionString, TimeProvider clock, bool readMessageBody = false)
    {
        _connectionString = connectionString;
        ClaimStore = new SqlOutboxClaimStore(
            new DelegateOutboxConnectionFactory(() => new SqlConnection(_connectionString)),
            Options.Create(new OutboxSqlOptions
            {
                Dialect = OutboxSqlDialect.SqlServer,
                TableName = Table,
                ReadMessageBody = readMessageBody
            }),
            NullLogger<SqlOutboxClaimStore>.Instance,
            clock);
    }

    public async Task CreateTableAsync()
    {
        var sql = $"""
            CREATE TABLE [{Table}] (
                [{OutboxSchema.Id}]            bigint         NOT NULL PRIMARY KEY,
                [{OutboxSchema.EventType}]     nvarchar(128)  NOT NULL,
                [{OutboxSchema.Payload}]       nvarchar(max)  NOT NULL,
                [{OutboxSchema.TenantId}]      bigint         NOT NULL,
                [{OutboxSchema.OccurredAt}]    datetime2      NOT NULL,
                [{OutboxSchema.SchemaVersion}] int            NOT NULL,
                [{OutboxSchema.Status}]        int            NOT NULL,
                [{OutboxSchema.Attempts}]      int            NOT NULL,
                [{OutboxSchema.TraceId}]       nvarchar(128)  NULL,
                [{OutboxSchema.LockedUntil}]   datetime2      NULL,
                [{OutboxSchema.LockedBy}]      nvarchar(128)  NULL,
                [{OutboxSchema.NextAttemptAt}] datetime2      NULL,
                [{OutboxSchema.ProcessedAt}]   datetime2      NULL,
                [{OutboxSchema.MessageBody}]   nvarchar(max)  NULL
            );
            """;
        await ExecuteAsync(sql);
    }

    public async Task SetMessageBodyAsync(long id, string messageBody)
    {
        var sql = $"UPDATE [{Table}] SET [{OutboxSchema.MessageBody}] = @body WHERE [{OutboxSchema.Id}] = @id;";
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        command.Parameters.AddWithValue("@id", id);
        command.Parameters.AddWithValue("@body", messageBody);
        await command.ExecuteNonQueryAsync();
    }

    /// <summary>The table as it was before endatix added the column.</summary>
    public Task DropMessageBodyColumnAsync() =>
        ExecuteAsync($"ALTER TABLE [{Table}] DROP COLUMN [{OutboxSchema.MessageBody}];");

    public async Task InsertAsync(long id)
    {
        var sql = $"""
            INSERT INTO [{Table}] (
                [{OutboxSchema.Id}], [{OutboxSchema.EventType}], [{OutboxSchema.Payload}], [{OutboxSchema.TenantId}],
                [{OutboxSchema.OccurredAt}], [{OutboxSchema.SchemaVersion}], [{OutboxSchema.Status}], [{OutboxSchema.Attempts}])
            VALUES (@id, 'form.created', '{"{}"}', 1, SYSUTCDATETIME(), 1, {(int)OutboxStatus.Pending}, 0);
            """;

        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        command.Parameters.AddWithValue("@id", id);
        await command.ExecuteNonQueryAsync();
    }

    public async Task<OutcomeState> GetOutcomeAsync(long id)
    {
        var sql = $"""
            SELECT [{OutboxSchema.Status}], [{OutboxSchema.Attempts}], [{OutboxSchema.LockedBy}], [{OutboxSchema.NextAttemptAt}]
            FROM [{Table}] WHERE [{OutboxSchema.Id}] = @id;
            """;

        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        command.Parameters.AddWithValue("@id", id);
        await using var reader = await command.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync(), $"Row {id} not found in {Table}.");

        return new OutcomeState(
            Status: (OutboxStatus)reader.GetInt32(0),
            Attempts: reader.GetInt32(1),
            LockedBy: reader.IsDBNull(2) ? null : reader.GetString(2),
            NextAttemptAt: reader.IsDBNull(3) ? null : reader.GetDateTime(3));
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            await ExecuteAsync($"DROP TABLE IF EXISTS [{Table}];");
        }
        catch (Exception ex) when (ex is SqlException or InvalidOperationException)
        {
            // Best-effort cleanup: the container is torn down with the collection anyway. Log instead of
            // throwing, so a cleanup failure (e.g. a pool timeout) can't replace the test's own failure.
            Console.Error.WriteLine($"Dropping outbox test table {Table} failed: {ex.Message}");
        }
    }

    private async Task ExecuteAsync(string sql)
    {
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    internal sealed record OutcomeState(OutboxStatus Status, int Attempts, string? LockedBy, DateTime? NextAttemptAt);
}
