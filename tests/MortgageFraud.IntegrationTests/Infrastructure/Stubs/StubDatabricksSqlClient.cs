using MortgageFraud.Application.Abstractions;

namespace MortgageFraud.IntegrationTests.Infrastructure.Stubs;

/// <summary>
/// Returns empty results for all Databricks queries.
/// Ensures integration tests run without a configured Databricks SQL warehouse.
/// </summary>
internal sealed class StubDatabricksSqlClient : IDatabricksSqlClient
{
    public Task<IReadOnlyList<IReadOnlyDictionary<string, object?>>> ExecuteQueryAsync(
        string sql,
        IReadOnlyDictionary<string, object?>? parameters = null,
        CancellationToken cancellationToken = default)
        => Task.FromResult<IReadOnlyList<IReadOnlyDictionary<string, object?>>>(
            new List<IReadOnlyDictionary<string, object?>>());

    public Task<IReadOnlyList<T>> ExecuteQueryAsync<T>(
        string sql,
        IReadOnlyDictionary<string, object?>? parameters = null,
        CancellationToken cancellationToken = default)
        where T : class
        => Task.FromResult<IReadOnlyList<T>>(new List<T>());

    public Task<T?> ExecuteScalarAsync<T>(
        string sql,
        IReadOnlyDictionary<string, object?>? parameters = null,
        CancellationToken cancellationToken = default)
        => Task.FromResult(default(T));
}
