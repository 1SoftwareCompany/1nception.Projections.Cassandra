using System;
using System.Collections.Generic;
using System.Reflection;
using System.Threading.Tasks;
using Machine.Specifications;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using One.Inception.MessageProcessing;
using One.Inception.Multitenancy;

namespace One.Inception.Projections.Cassandra.Tests;

[Subject(typeof(ProjectionsStoreStartup))]
internal class When_bootstrapping_projections_store
{
    private static List<string> createdForTenants;
    private static ServiceProvider serviceProvider;
    private static InceptionHostOptions hostOptions;
    private static TenantsOptions tenantsOptions;
    private static ProjectionsStoreStartup startup;

    Establish context = () =>
    {
        createdForTenants = [];
        hostOptions = new InceptionHostOptions { ProjectionsEnabled = true };
        tenantsOptions = new TenantsOptions { Tenants = ["tenant1", "uncgavtest4"] };

        var tenantsMonitor = new StaticOptionsMonitor<TenantsOptions>(tenantsOptions);
        var services = new ServiceCollection();
        services.AddSingleton<Microsoft.Extensions.Logging.ILogger<DefaultContextFactory>>(NullLogger<DefaultContextFactory>.Instance);
        services.AddSingleton<IOptionsMonitor<TenantsOptions>>(tenantsMonitor);
        services.AddSingleton<ITenantResolver>(new FakeTenantResolver());
        services.AddScoped<IInceptionContextAccessor, InceptionContextAccessor>();
        services.AddScoped<DefaultContextFactory>();
        services.AddScoped<ICassandraProjectionPartitionStoreSchema>(sp =>
            new RecordingPartitionStoreSchema(sp.GetRequiredService<IInceptionContextAccessor>(), createdForTenants));
        serviceProvider = services.BuildServiceProvider();

        startup = new ProjectionsStoreStartup(
            serviceProvider,
            tenantsMonitor,
            new StaticOptionsMonitor<InceptionHostOptions>(hostOptions),
            NullLogger<ProjectionsStoreStartup>.Instance);
    };

    Cleanup after = () => serviceProvider?.Dispose();

    class And_checking_startup_metadata
    {
        static InceptionStartupAttribute attribute;

        Because of = () => attribute = typeof(ProjectionsStoreStartup).GetCustomAttribute<InceptionStartupAttribute>();

        It should_run_at_external_resource_rank = () => attribute.Bootstraps.ShouldEqual(Bootstraps.ExternalResource);
        It should_run_before_event_store_indices = () => ((int)attribute.Bootstraps).ShouldBeLessThan((int)Bootstraps.EventStoreIndices);
        It should_be_cluster_wide = () => attribute.ClusterWide.ShouldBeTrue();
    }

    class And_projections_are_enabled
    {
        Because of = () => startup.BootstrapAsync(["uncgavtest4"]).GetAwaiter().GetResult();

        It should_create_partition_storage_for_the_tenant = () => createdForTenants.ShouldEqual(new List<string> { "uncgavtest4" });
    }

    class And_projections_are_disabled
    {
        Establish context = () => hostOptions.ProjectionsEnabled = false;

        Because of = () => startup.BootstrapAsync(["uncgavtest4"]).GetAwaiter().GetResult();

        It should_not_create_partition_storage = () => createdForTenants.ShouldBeEmpty();
    }

    sealed class RecordingPartitionStoreSchema : ICassandraProjectionPartitionStoreSchema
    {
        private readonly IInceptionContextAccessor contextAccessor;
        private readonly List<string> recorded;

        public RecordingPartitionStoreSchema(IInceptionContextAccessor contextAccessor, List<string> recorded)
        {
            this.contextAccessor = contextAccessor;
            this.recorded = recorded;
        }

        public Task CreateProjectionPartitionsStorage()
        {
            recorded.Add(contextAccessor.Context.Tenant);
            return Task.CompletedTask;
        }
    }

    sealed class StaticOptionsMonitor<T> : IOptionsMonitor<T>
    {
        public StaticOptionsMonitor(T value) => CurrentValue = value;
        public T CurrentValue { get; }
        public T Get(string name) => CurrentValue;
        public IDisposable OnChange(Action<T, string> listener) => NoopDisposable.Instance;
    }

    sealed class FakeTenantResolver : ITenantResolver
    {
        public string Resolve(object source) => source?.ToString();
    }

    sealed class NoopDisposable : IDisposable
    {
        public static readonly NoopDisposable Instance = new();
        public void Dispose() { }
    }
}
