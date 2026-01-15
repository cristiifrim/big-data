using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using GroundwaterAPI.Data;
using GroundwaterAPI.Models;

namespace GroundwaterAPI.Controllers;

[ApiController]
[Route("api/[controller]")]
public class MetricsController : ControllerBase
{
    private readonly GroundwaterContext _context;

    public MetricsController(GroundwaterContext context)
    {
        _context = context;
    }

    /// <summary>
    /// Get all model metrics
    /// </summary>
    [HttpGet]
    public async Task<ActionResult<IEnumerable<ModelMetric>>> GetMetrics()
    {
        var metrics = await _context.ModelMetrics
            .OrderByDescending(m => m.TrainingDate)
            .ToListAsync();

        return Ok(metrics);
    }

    /// <summary>
    /// Get metrics for a specific model
    /// </summary>
    [HttpGet("{modelId}")]
    public async Task<ActionResult<ModelMetric>> GetMetric(string modelId)
    {
        var metric = await _context.ModelMetrics
            .FirstOrDefaultAsync(m => m.ModelId == modelId);

        if (metric == null)
        {
            return NotFound();
        }

        return Ok(metric);
    }

    /// <summary>
    /// Get latest model metrics
    /// </summary>
    [HttpGet("latest")]
    public async Task<ActionResult<ModelMetric>> GetLatestMetric()
    {
        var metric = await _context.ModelMetrics
            .OrderByDescending(m => m.TrainingDate)
            .FirstOrDefaultAsync();

        if (metric == null)
        {
            return NotFound();
        }

        return Ok(metric);
    }
}
