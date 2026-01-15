using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using GroundwaterAPI.Data;
using GroundwaterAPI.Models;

namespace GroundwaterAPI.Controllers;

[ApiController]
[Route("api/[controller]")]
public class PredictionsController : ControllerBase
{
    private readonly GroundwaterContext _context;

    public PredictionsController(GroundwaterContext context)
    {
        _context = context;
    }

    /// <summary>
    /// Get all predictions with optional filters
    /// </summary>
    [HttpGet]
    public async Task<ActionResult<IEnumerable<Prediction>>> GetPredictions(
        [FromQuery] string? siteId = null,
        [FromQuery] string? modelVersion = null,
        [FromQuery] string? source = null,
        [FromQuery] DateTime? startDate = null,
        [FromQuery] DateTime? endDate = null,
        [FromQuery] int page = 1,
        [FromQuery] int pageSize = 100)
    {
        var query = _context.Predictions.AsQueryable();

        if (!string.IsNullOrEmpty(siteId))
        {
            query = query.Where(p => p.MonitoringSiteId == siteId);
        }

        if (!string.IsNullOrEmpty(modelVersion))
        {
            query = query.Where(p => p.ModelVersion == modelVersion);
        }

        if (!string.IsNullOrEmpty(source))
        {
            query = query.Where(p => p.Source == source);
        }

        if (startDate.HasValue)
        {
            query = query.Where(p => p.Timestamp >= startDate.Value);
        }

        if (endDate.HasValue)
        {
            query = query.Where(p => p.Timestamp <= endDate.Value);
        }

        var totalCount = await query.CountAsync();
        var predictions = await query
            .OrderByDescending(p => p.Timestamp)
            .Skip((page - 1) * pageSize)
            .Take(pageSize)
            .ToListAsync();

        Response.Headers.Add("X-Total-Count", totalCount.ToString());
        Response.Headers.Add("X-Page", page.ToString());
        Response.Headers.Add("X-Page-Size", pageSize.ToString());

        return Ok(predictions);
    }

    /// <summary>
    /// Get a single prediction by ID
    /// </summary>
    [HttpGet("{id}")]
    public async Task<ActionResult<Prediction>> GetPrediction(int id)
    {
        var prediction = await _context.Predictions.FindAsync(id);

        if (prediction == null)
        {
            return NotFound();
        }

        return Ok(prediction);
    }

    /// <summary>
    /// Get predictions by prediction ID (UUID)
    /// </summary>
    [HttpGet("by-prediction-id/{predictionId}")]
    public async Task<ActionResult<Prediction>> GetPredictionByPredictionId(string predictionId)
    {
        var prediction = await _context.Predictions
            .FirstOrDefaultAsync(p => p.PredictionId == predictionId);

        if (prediction == null)
        {
            return NotFound();
        }

        return Ok(prediction);
    }
}
