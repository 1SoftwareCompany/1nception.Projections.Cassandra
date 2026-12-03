using System;
using System.Collections.Generic;
using System.Reflection;
using System.Threading.Tasks;
using Cassandra;
using Machine.Specifications;
using Microsoft.Extensions.Logging.Abstractions;
using One.Inception.MessageProcessing;
using One.Inception.Projections.Cassandra.Infrastructure;

namespace One.Inception.Projections.Cassandra.Tests;

[Subject(typeof(CassandraProjectionStoreSchema))]
internal class When_creating_projection_storage_without_local_location_cache
{
    private static CassandraProjectionStoreSchema schema;
    private static SchemaSessionProxy sessionProxy;
    private static Exception error;

    Establish context = () =>
    {
        var contextAccessor = new InceptionContextAccessor();
        contextAccessor.Context = new InceptionContext("uncgavtest4", new StubServiceProvider());

        ISession session = SchemaSessionProxy.Create(out sessionProxy);

        schema = new CassandraProjectionStoreSchema(
            contextAccessor,
            new StubCassandraProvider(session),
            new SimpleReplicationStrategy(1),
            NullLogger<CassandraProjectionStoreSchema>.Instance);
    };

    Because of = () => error = Catch.Exception(() =>
    {
        schema.CreateProjectionsStorageAsync("table_a").GetAwaiter().GetResult();
        schema.CreateProjectionsStorageAsync("table_a").GetAwaiter().GetResult();
    });

    It should_succeed = () => error.ShouldBeNull();

    It should_execute_create_table_again_when_metadata_does_not_have_the_table = () =>
        sessionProxy.ExecutedQueries.FindAll(q => q.Contains("CREATE TABLE")).Count.ShouldEqual(2);

    sealed class StubCassandraProvider : ICassandraProvider
    {
        private readonly ISession session;

        public StubCassandraProvider(ISession session) => this.session = session;

        public Task<ICluster> GetClusterAsync() => Task.FromResult<ICluster>(null);
        public string GetKeyspace() => "uncgavtest4_projections";
        public Task<ISession> GetSessionAsync() => Task.FromResult(session);
        public Task<ISession> GetWipeSessionAsync() => Task.FromResult(session);
    }

    sealed class StubServiceProvider : IServiceProvider
    {
        public object GetService(Type serviceType) => null;
    }

    class SchemaSessionProxy : DispatchProxy
    {
        public List<string> ExecutedQueries { get; } = [];

        public static ISession Create(out SchemaSessionProxy proxy)
        {
            ISession instance = Create<ISession, SchemaSessionProxy>();
            proxy = (SchemaSessionProxy)(object)instance;
            return instance;
        }

        protected override object Invoke(MethodInfo targetMethod, object[] args)
        {
            if (targetMethod.Name == nameof(ISession.PrepareAsync))
            {
                string cql = (string)args[0];
                PreparedStatement statement = new StubPreparedStatement(cql);
                return Task.FromResult(statement);
            }

            if (targetMethod.Name == nameof(ISession.ExecuteAsync))
            {
                if (args[0] is StubBoundStatement bound)
                    ExecutedQueries.Add(bound.CqlText);
                return Task.FromResult<RowSet>(null);
            }

            if (targetMethod.Name == $"get_{nameof(ISession.Cluster)}")
                return null;

            return targetMethod.ReturnType.IsValueType ? Activator.CreateInstance(targetMethod.ReturnType) : null;
        }
    }

    sealed class StubPreparedStatement : PreparedStatement
    {
        public StubPreparedStatement(string cql) => CqlText = cql;

        public string CqlText { get; }

        public override BoundStatement Bind(params object[] values) => new StubBoundStatement(CqlText);
    }

    sealed class StubBoundStatement : BoundStatement
    {
        public StubBoundStatement(string cql) => CqlText = cql;

        public string CqlText { get; }
    }
}
