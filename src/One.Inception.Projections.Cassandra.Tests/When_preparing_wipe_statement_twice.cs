using System;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using Cassandra;
using Machine.Specifications;
using One.Inception.MessageProcessing;
using One.Inception.Projections.Cassandra.Infrastructure;

namespace One.Inception.Projections.Cassandra.Tests;

[Subject(typeof(PreparedStatementCache))]
internal class When_preparing_wipe_statement_twice
{
    private static TestWipeStatementCache cache;
    private static RecordingSessionProxy sessionProxy;
    private static ISession session;
    private static PreparedStatement firstResult;
    private static PreparedStatement secondResult;
    private static Exception error;

    Establish context = () =>
    {
        var contextAccessor = new InceptionContextAccessor();
        contextAccessor.Context = new InceptionContext("uncgavtest4", new StubServiceProvider());

        cache = new TestWipeStatementCache(contextAccessor, new StubCassandraProvider());
        session = RecordingSessionProxy.Create(out sessionProxy);
    };

    Because of = () => error = Catch.Exception(() =>
    {
        firstResult = cache.PrepareWipeStatementAsync(session).GetAwaiter().GetResult();
        secondResult = cache.PrepareWipeStatementAsync(session).GetAwaiter().GetResult();
    });

    It should_not_throw_semaphore_full_exception = () => error.ShouldBeNull();

    It should_prepare_statement_only_once = () => sessionProxy.PrepareCalls.ShouldEqual(1);

    It should_return_the_cached_statement_on_second_call = () => ReferenceEquals(firstResult, secondResult).ShouldBeTrue();

    sealed class TestWipeStatementCache : PreparedStatementCache
    {
        public TestWipeStatementCache(IInceptionContextAccessor context, ICassandraProvider cassandraProvider)
            : base(context, cassandraProvider) { }

        internal override string GetQueryTemplate() => @"DROP KEYSPACE IF EXISTS {0};";
    }

    sealed class StubCassandraProvider : ICassandraProvider
    {
        public Task<ICluster> GetClusterAsync() => Task.FromResult<ICluster>(null);
        public string GetKeyspace() => "uncgavtest4_projections";
        public Task<ISession> GetSessionAsync() => Task.FromResult<ISession>(null);
        public Task<ISession> GetWipeSessionAsync() => Task.FromResult<ISession>(null);
    }

    sealed class StubServiceProvider : IServiceProvider
    {
        public object GetService(Type serviceType) => null;
    }

    internal class RecordingSessionProxy : DispatchProxy
    {
        public int PrepareCalls { get; private set; }
        public int ExecuteCalls { get; private set; }

        public static ISession Create(out RecordingSessionProxy proxy)
        {
            ISession instance = Create<ISession, RecordingSessionProxy>();
            proxy = (RecordingSessionProxy)(object)instance;
            return instance;
        }

        protected override object Invoke(MethodInfo targetMethod, object[] args)
        {
            if (targetMethod.Name == nameof(ISession.PrepareAsync))
            {
                PrepareCalls++;
                PreparedStatement statement = new StubPreparedStatement();
                return Task.FromResult(statement);
            }

            if (targetMethod.Name == nameof(ISession.ExecuteAsync))
            {
                ExecuteCalls++;
                return Task.FromResult<RowSet>(null);
            }

            if (targetMethod.Name == $"get_{nameof(ISession.Cluster)}")
                return null;

            return targetMethod.ReturnType.IsValueType ? Activator.CreateInstance(targetMethod.ReturnType) : null;
        }
    }

    sealed class StubPreparedStatement : PreparedStatement { }
}

[Subject(typeof(PreparedStatementCache))]
internal class When_preparing_statement_concurrently
{
    private static TestQueryStatementCache cache;
    private static When_preparing_wipe_statement_twice.RecordingSessionProxy sessionProxy;
    private static ISession session;
    private static PreparedStatement[] results;
    private static Exception error;

    Establish context = () =>
    {
        var contextAccessor = new InceptionContextAccessor();
        contextAccessor.Context = new InceptionContext("uncgavtest4", new StubServiceProvider());

        cache = new TestQueryStatementCache(contextAccessor, new StubCassandraProvider());
        session = When_preparing_wipe_statement_twice.RecordingSessionProxy.Create(out sessionProxy);
    };

    Because of = () => error = Catch.Exception(() =>
    {
        Task<PreparedStatement>[] tasks = Enumerable.Range(0, 16)
            .Select(_ => Task.Run(() => cache.PrepareStatementAsync(session, "table_a")))
            .ToArray();
        results = Task.WhenAll(tasks).GetAwaiter().GetResult();
    });

    It should_succeed_without_race_condition_errors = () => error.ShouldBeNull();

    It should_prepare_statement_only_once = () => sessionProxy.PrepareCalls.ShouldEqual(1);

    It should_return_the_same_cached_instance_to_all_callers = () =>
        results.All(statement => ReferenceEquals(statement, results[0])).ShouldBeTrue();

    sealed class TestQueryStatementCache : PreparedStatementCache
    {
        public TestQueryStatementCache(IInceptionContextAccessor context, ICassandraProvider cassandraProvider)
            : base(context, cassandraProvider) { }

        internal override string GetQueryTemplate() => @"SELECT * FROM {0}.""{1}"";";
    }

    sealed class StubCassandraProvider : ICassandraProvider
    {
        public Task<ICluster> GetClusterAsync() => Task.FromResult<ICluster>(null);
        public string GetKeyspace() => "uncgavtest4_projections";
        public Task<ISession> GetSessionAsync() => Task.FromResult<ISession>(null);
        public Task<ISession> GetWipeSessionAsync() => Task.FromResult<ISession>(null);
    }

    sealed class StubServiceProvider : IServiceProvider
    {
        public object GetService(Type serviceType) => null;
    }
}
