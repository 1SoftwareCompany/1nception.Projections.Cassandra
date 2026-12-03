using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Cassandra;
using One.Inception.MessageProcessing;
using One.Inception.Projections.Cassandra.Infrastructure;

namespace One.Inception.Projections.Cassandra;

internal abstract class PreparedStatementCache
{
    private readonly SemaphoreSlim threadGate = new SemaphoreSlim(1, 1);
    private readonly ICassandraProvider cassandraProvider;
    private readonly IInceptionContextAccessor context;
    private readonly ConcurrentDictionary<string, PreparedStatement> _tenantCache;

    public PreparedStatementCache(IInceptionContextAccessor inceptionContextAccessor, ICassandraProvider cassandraProvider)
    {
        _tenantCache = new ConcurrentDictionary<string, PreparedStatement>();

        this.context = inceptionContextAccessor ?? throw new ArgumentNullException(nameof(inceptionContextAccessor));
        this.cassandraProvider = cassandraProvider ?? throw new ArgumentNullException(nameof(cassandraProvider));
    }

    internal abstract string GetQueryTemplate();

    internal Task<PreparedStatement> PrepareStatementAsync(ISession session, string columnFamily)
    {
        return PrepareInternalAsync(
            session,
            () => $"{context.Context.Tenant}_{columnFamily}",
            () =>
            {
                string keyspace = cassandraProvider.GetKeyspace();
                string template = GetQueryTemplate();

                if (string.IsNullOrEmpty(keyspace)) throw new Exception($"Invalid keyspace while preparing query template: {template}");
                if (string.IsNullOrEmpty(columnFamily)) throw new Exception($"Invalid table name while preparing query template: {template}");

                return string.Format(template, keyspace, columnFamily);
            });
    }

    /// <summary>
    /// This method is used to prepare a statement for dropping a keyspace. It is used in the <see cref="ProjectionsDataWiper"/> class.
    /// </summary>
    /// <param name="session"></param>
    /// <returns></returns>
    /// <exception cref="Exception"></exception>
    internal Task<PreparedStatement> PrepareWipeStatementAsync(ISession session)
    {
        return PrepareInternalAsync(
            session,
            () => $"{context.Context.Tenant}_{cassandraProvider.GetKeyspace()}",
            () =>
            {
                string keyspace = cassandraProvider.GetKeyspace();
                string template = GetQueryTemplate();

                if (string.IsNullOrEmpty(keyspace)) throw new Exception($"Invalid keyspace while preparing query template: {template}");

                return string.Format(template, keyspace);
            });
    }

    private async Task<PreparedStatement> PrepareInternalAsync(ISession session, Func<string> getKey, Func<string> buildQuery)
    {
        bool lockAcquired = false;
        try
        {
            string key = getKey();
            if (_tenantCache.TryGetValue(key, out PreparedStatement preparedStatement) == false)
            {
                lockAcquired = await threadGate.WaitAsync(10000).ConfigureAwait(false);
                if (lockAcquired == false)
                    throw new TimeoutException("Unable to acquire lock for prepared statement cache.");

                if (_tenantCache.TryGetValue(key, out preparedStatement))
                    return preparedStatement;

                string query = buildQuery();

                preparedStatement = await session.PrepareAsync(query).ConfigureAwait(false);
                SetPreparedStatementOptions(preparedStatement);

                _tenantCache.TryAdd(key, preparedStatement);
            }

            return preparedStatement;
        }
        catch (InvalidQueryException)
        {
            throw; // this is OK exception which is handled on a higher level.
        }
        catch (Exception ex)
        {
            throw new Exception($"Failed to prepare query statement for {this.GetType().Name}", ex);
        }
        finally
        {
            if (lockAcquired) // only release if we acquired the lock, otherwise it will throw an exception if we exceed the max count of allowed threads
                threadGate?.Release();
        }
    }

    internal virtual void SetPreparedStatementOptions(PreparedStatement statement)
    {
        statement.SetConsistencyLevel(ConsistencyLevel.LocalQuorum);
    }
}
