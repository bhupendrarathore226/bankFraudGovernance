namespace MortgageFraud.Application.Abstractions;

public interface IDatabricksSqlClient
{
    /// <summary>
    /// Executes a parameterised SQL statement against Databricks SQL warehouse
    /// and returns rows as a list of string-keyed dictionaries.
    /// </summary>
    Task<IReadOnlyList<IReadOnlyDictionary<string, object?>>> ExecuteQueryAsync(
        string sql,
        IReadOnlyDictionary<string, object?>? parameters = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Executes a parameterised SQL statement and deserialises each row into
    /// <typeparamref name="T"/> using JSON column-name matching.
    /// Column names in the result set must match the JSON property names
    /// (or <see cref="System.Text.Json.Serialization.JsonPropertyNameAttribute"/>
    /// values) on <typeparamref name="T"/>. The match is case-insensitive.
    /// Returns an empty list when the query produces no rows.
    /// </summary>
    Task<IReadOnlyList<T>> ExecuteQueryAsync<T>(
        string sql,
        IReadOnlyDictionary<string, object?>? parameters = null,
        CancellationToken cancellationToken = default)
        where T : class;

    /// <summary>
    /// Executes a SQL statement expected to return exactly one row and one column
    /// and casts the scalar value to <typeparamref name="T"/>.
    /// Returns <c>default(T)</c> when the result set is empty.
    /// </summary>
    Task<T?> ExecuteScalarAsync<T>(
        string sql,
        IReadOnlyDictionary<string, object?>? parameters = null,
        CancellationToken cancellationToken = default);
}
