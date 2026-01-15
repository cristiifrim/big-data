using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using GroundwaterAPI.Data;
using GroundwaterAPI.Models;

namespace GroundwaterAPI.Controllers;

[ApiController]
[Route("api/[controller]")]
public class SitesController : ControllerBase
{
    private readonly GroundwaterContext _context;

    public SitesController(GroundwaterContext context)
    {
        _context = context;
    }

    /// <summary>
    /// Get all monitoring sites
    /// </summary>
    [HttpGet]
    public async Task<ActionResult<IEnumerable<MonitoringSite>>> GetSites()
    {
        var sites = await _context.MonitoringSites
            .OrderBy(s => s.SiteIdentifier)
            .ToListAsync();

        return Ok(sites);
    }

    /// <summary>
    /// Get a specific monitoring site
    /// </summary>
    [HttpGet("{id}")]
    public async Task<ActionResult<MonitoringSite>> GetSite(int id)
    {
        var site = await _context.MonitoringSites.FindAsync(id);

        if (site == null)
        {
            return NotFound();
        }

        return Ok(site);
    }

    /// <summary>
    /// Get site by identifier
    /// </summary>
    [HttpGet("by-identifier/{identifier}")]
    public async Task<ActionResult<MonitoringSite>> GetSiteByIdentifier(string identifier)
    {
        var site = await _context.MonitoringSites
            .FirstOrDefaultAsync(s => s.SiteIdentifier == identifier);

        if (site == null)
        {
            return NotFound();
        }

        return Ok(site);
    }
}
