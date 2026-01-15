namespace GroundwaterAPI.Models;

public class Prediction
{
    public int Id { get; set; }
    public string PredictionId { get; set; } = string.Empty;
    public string MonitoringSiteId { get; set; } = string.Empty;
    public DateTime Timestamp { get; set; }
    public double PredictedValue { get; set; }
    public double? ActualValue { get; set; }
    public string ModelVersion { get; set; } = string.Empty;
    public double? Confidence { get; set; }
    public string Source { get; set; } = string.Empty; // "batch" or "streaming"
    public DateTime CreatedAt { get; set; }
}
