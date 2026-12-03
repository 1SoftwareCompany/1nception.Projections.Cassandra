using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using One.Inception.MessageProcessing;
using One.Inception.Multitenancy;

namespace One.Inception.Projections.Cassandra;

/// <summary>
/// Creates the projections keyspace and partition table for tenants before EventStore indices and projections start.
/// </summary>
[InceptionStartup(Bootstraps.ExternalResource, ClusterWide = true)]
public sealed class ProjectionsStoreStartup : IInceptionStartup
{
    private readonly IServiceProvider serviceProvider;
    private readonly IOptionsMonitor<TenantsOptions> tenantsOptions;
    private readonly IOptionsMonitor<InceptionHostOptions> hostOptions;
    private readonly ILogger<ProjectionsStoreStartup> logger;
    private readonly SemaphoreSlim nodeLock = new SemaphoreSlim(1, 1);

    public ProjectionsStoreStartup(
        IServiceProvider serviceProvider,
        IOptionsMonitor<TenantsOptions> tenantsOptions,
        IOptionsMonitor<InceptionHostOptions> hostOptions,
        ILogger<ProjectionsStoreStartup> logger)
    {
        this.serviceProvider = serviceProvider;
        this.tenantsOptions = tenantsOptions;
        this.hostOptions = hostOptions;
        this.logger = logger;
    }

    public Task BootstrapAsync()
    {
        return BootstrapInternalAsync(tenantsOptions.CurrentValue.Tenants);
    }

    public Task BootstrapAsync(IEnumerable<string> tenants)
    {
        return BootstrapInternalAsync(tenants);
    }

    private async Task BootstrapInternalAsync(IEnumerable<string> tenants)
    {
        if (hostOptions.CurrentValue.ProjectionsEnabled == false)
            return;

        List<string> tenantList = tenants.ToList();
        if (tenantList.Count == 0)
            return;

        await nodeLock.WaitAsync().ConfigureAwait(false);
        try
        {
            foreach (string tenant in tenantList)
            {
                await CreatePartitionStorageAsync(tenant).ConfigureAwait(false);
            }
        }
        finally
        {
            nodeLock.Release();
        }
    }

    private async Task CreatePartitionStorageAsync(string tenant)
    {
        using IServiceScope scope = serviceProvider.CreateScope();
        DefaultContextFactory contextFactory = scope.ServiceProvider.GetRequiredService<DefaultContextFactory>();
        contextFactory.Create(tenant, scope.ServiceProvider);

        ICassandraProjectionPartitionStoreSchema partitionsSchema = scope.ServiceProvider.GetRequiredService<ICassandraProjectionPartitionStoreSchema>();
        await partitionsSchema.CreateProjectionPartitionsStorage().ConfigureAwait(false);

        if (logger.IsEnabled(LogLevel.Debug))
            logger.LogDebug("[Projections] Ensured projection keyspace and partition storage for tenant {tenant}.", tenant);
    }
}
