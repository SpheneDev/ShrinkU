namespace ShrinkU.Helpers;

/// <summary>Per-mod counts of scan-excluded textures from the latest grouped scan:
/// interface-redirected files (ui/ + common/font/ game paths) and redirection-less orphans.
/// Surfaced in conversion UI tooltips so users understand why visible counts are lower.</summary>
public sealed class UiExclusionInfo
{
    public int UiFilteredCount { get; set; }
    public int OrphanFilteredCount { get; set; }
}
