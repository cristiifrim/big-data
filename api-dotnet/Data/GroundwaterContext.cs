using Microsoft.EntityFrameworkCore;
using GroundwaterAPI.Models;

namespace GroundwaterAPI.Data;

public class GroundwaterContext : DbContext
{
    public GroundwaterContext(DbContextOptions<GroundwaterContext> options)
        : base(options)
    {
    }

    public DbSet<Prediction> Predictions { get; set; }
    public DbSet<ModelMetric> ModelMetrics { get; set; }
    public DbSet<MonitoringSite> MonitoringSites { get; set; }

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        base.OnModelCreating(modelBuilder);

        modelBuilder.Entity<Prediction>(entity =>
        {
            entity.ToTable("predictions");
            entity.HasKey(e => e.Id);
            entity.HasIndex(e => e.PredictionId).IsUnique();
            entity.HasIndex(e => new { e.MonitoringSiteId, e.Timestamp });
            entity.HasIndex(e => e.ModelVersion);
            entity.HasIndex(e => e.Timestamp);
            entity.HasIndex(e => e.Source);
        });

        modelBuilder.Entity<ModelMetric>(entity =>
        {
            entity.ToTable("model_metrics");
            entity.HasKey(e => e.Id);
            entity.HasIndex(e => e.ModelId).IsUnique();
            entity.HasIndex(e => e.TrainingDate);
        });

        modelBuilder.Entity<MonitoringSite>(entity =>
        {
            entity.ToTable("monitoring_sites");
            entity.HasKey(e => e.Id);
            entity.HasIndex(e => e.SiteIdentifier).IsUnique();
        });
    }
}
