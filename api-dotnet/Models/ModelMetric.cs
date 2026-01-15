using System.Text.Json;

namespace GroundwaterAPI.Models;

public class ModelMetric
{
    public int Id { get; set; }
    public string ModelId { get; set; } = string.Empty;
    public DateTime TrainingDate { get; set; }
    public double R2Score { get; set; }
    public double Rmse { get; set; }
    public double Mae { get; set; }
    public double? TrainR2 { get; set; }
    public double? TrainRmse { get; set; }
    public double? TrainMae { get; set; }
    public double? CrossValMean { get; set; }
    public double? CrossValStd { get; set; }
    public JsonDocument? FeatureImportance { get; set; }
    public JsonDocument? Hyperparameters { get; set; }
    public int? NumFeatures { get; set; }
    public int? NumSamplesTrain { get; set; }
    public int? NumSamplesTest { get; set; }
    public DateTime CreatedAt { get; set; }
}
