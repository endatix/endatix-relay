using Microsoft.Extensions.Time.Testing;

namespace Endatix.Outbox.Engine.IntegrationTests;

/// <summary>Real-SQL Server tests for <see cref="SqlOutboxClaimStore"/>. x64 only (see <see cref="SqlServerFixture"/>).</summary>
[Trait("Category", "Integration")]
[Trait("Provider", "SqlServer")]
[Collection(SqlServerCollection.Name)]
public sealed class SqlServerClaimStoreTests(SqlServerFixture fixture)
{
    [SqlServerFact]
    public async Task Message_given_back_at_now_is_reclaimed_once_the_clock_advances()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using var store = new SqlServerOutboxTestStore(fixture.ConnectionString, clock);
        await store.CreateTableAsync();
        await store.InsertAsync(1);

        await GiveBackAtNow.AssertReclaimedAfterAdvanceAsync(store.ClaimStore, clock, 1);
    }

    [SqlServerFact]
    public async Task ClaimBatchAsync_ReadingMessageBody_ReturnsEachRowsBodyOrNull()
    {
        // Arrange
        await using var store = new SqlServerOutboxTestStore(fixture.ConnectionString, TimeProvider.System, readMessageBody: true);
        await store.CreateTableAsync();
        const string body = """{"formId":"1","submissionId":"2","changes":["answers"]}""";
        await store.InsertAsync(1);
        await store.SetMessageBodyAsync(1, body);
        await store.InsertAsync(2);

        // Act
        var claimed = await store.ClaimStore.ClaimBatchAsync("instance-A", TimeSpan.FromMinutes(1), 50, CancellationToken.None);

        // Assert
        Assert.Equal([body, null], claimed.OrderBy(m => m.Id).Select(m => m.MessageBody));
    }

    [SqlServerFact]
    public async Task ClaimBatchAsync_ByDefault_LeavesMessageBodyNull()
    {
        // Arrange
        await using var store = new SqlServerOutboxTestStore(fixture.ConnectionString, TimeProvider.System);
        await store.CreateTableAsync();
        await store.InsertAsync(1);
        await store.SetMessageBodyAsync(1, "{}");

        // Act
        var claimed = await store.ClaimStore.ClaimBatchAsync("instance-A", TimeSpan.FromMinutes(1), 50, CancellationToken.None);

        // Assert
        Assert.Null(Assert.Single(claimed).MessageBody);
    }

    [SqlServerFact]
    public async Task ClaimBatchAsync_TableWithoutMessageBodyColumn_ClaimsRowsByDefault()
    {
        // Arrange
        await using var store = new SqlServerOutboxTestStore(fixture.ConnectionString, TimeProvider.System);
        await store.CreateTableAsync();
        await store.DropMessageBodyColumnAsync();
        await store.InsertAsync(1);

        // Act
        var claimed = await store.ClaimStore.ClaimBatchAsync("instance-A", TimeSpan.FromMinutes(1), 50, CancellationToken.None);

        // Assert
        Assert.Equal(1, Assert.Single(claimed).Id);
    }

    [SqlServerFact]
    public async Task Permanent_failure_fails_the_row_on_its_first_attempt()
    {
        await using var store = new SqlServerOutboxTestStore(fixture.ConnectionString, TimeProvider.System);
        await store.CreateTableAsync();
        await store.InsertAsync(1);

        await RelayTick.RunWithFailingPublisherAsync(
            store.ClaimStore, new OutboxPermanentFailureException("Event type 'form.retired' is retired."));

        var row = await store.GetOutcomeAsync(1);
        Assert.Equal(OutboxStatus.Failed, row.Status);
        Assert.Equal(1, row.Attempts);
        Assert.Null(row.LockedBy);
    }

    [SqlServerFact]
    public async Task Ordinary_failure_reschedules_the_row_behind_its_backoff()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using var store = new SqlServerOutboxTestStore(fixture.ConnectionString, clock);
        await store.CreateTableAsync();
        await store.InsertAsync(1);
        var firstBackoff = TimeSpan.FromSeconds(new OutboxOptions().BackoffBaseSeconds);

        await RelayTick.RunWithFailingPublisherAsync(
            store.ClaimStore, new InvalidOperationException("broker down"), clock);

        var row = await store.GetOutcomeAsync(1);
        Assert.Equal(OutboxStatus.Pending, row.Status);
        Assert.Equal(1, row.Attempts);
        Assert.NotNull(row.NextAttemptAt);

        // Step past datetime's 1/300 s rounding first (see GiveBackAtNow): a retry scheduled at "now" or earlier is
        // then reliably due, so only a real backoff keeps the row unclaimable here.
        clock.Advance(GiveBackAtNow.Advance);
        Assert.Empty(await ClaimAsync(store));

        clock.Advance(firstBackoff);
        Assert.Equal([1L], (await ClaimAsync(store)).Select(m => m.Id));
    }

    private static Task<IReadOnlyList<IOutboxMessage>> ClaimAsync(SqlServerOutboxTestStore store) =>
        store.ClaimStore.ClaimBatchAsync("instance-B", TimeSpan.FromMinutes(1), 1, CancellationToken.None);
}
