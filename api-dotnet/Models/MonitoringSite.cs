namespace GroundwaterAPI.Models;

public class MonitoringSite
{
    public int Id { get; set; }
    public string SiteIdentifier { get; set; } = string.Empty;
    public string? SiteScheme { get; set; }
    public DateTime CreatedAt { get; set; }
    public DateTime UpdatedAt { get; set; }
}
