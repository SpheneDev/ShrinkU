using Dalamud.Bindings.ImGui;
using Dalamud.Interface;
using Microsoft.Extensions.Logging;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Numerics;
using System.Threading.Tasks;
using ShrinkU.Services;

namespace ShrinkU.UI;

public sealed partial class ConversionUI
{
    private static readonly TimeSpan InventoryRetryInterval = TimeSpan.FromSeconds(30);
    private DateTime _lastInventoryScanRequestUtc = DateTime.MinValue;
    private bool _vramPotentialViewActive;
    private bool _vramPotDiagPending;

    private void EnsureInventoryScanRunning()
    {
        if (_inventoryService == null || _inventoryService.IsScanning)
            return;
        var snapshot = _inventoryService.Snapshot;
        // Self-healing retry: if the scan never ran or found nothing (e.g. Penumbra not ready
        // when the UI first opened), retry on an interval instead of requiring manual refresh.
        var needsScan = snapshot == null || snapshot.TotalFiles == 0;
        if (!needsScan)
            return;
        if (DateTime.UtcNow - _lastInventoryScanRequestUtc < InventoryRetryInterval)
            return;
        _lastInventoryScanRequestUtc = DateTime.UtcNow;
        _ = _inventoryService.GetOrScanAsync(snapshot != null).ContinueWith(t =>
        {
            if (t.IsFaulted)
            {
                var ex = t.Exception?.GetBaseException();
                _logger.LogDebug(ex, "Texture inventory scan failed");
            }
        }, TaskScheduler.Default);
    }

    private void InvalidateInventoryScan()
    {
        if (_inventoryService == null)
            return;
        try
        {
            _inventoryService.Invalidate();
            // Rescan immediately only while the UI is visible; otherwise the invalidated
            // (null) snapshot makes EnsureInventoryScanRunning scan lazily on next open.
            if (!IsOpen)
                return;
            _lastInventoryScanRequestUtc = DateTime.UtcNow;
            _ = _inventoryService.GetOrScanAsync(true).ContinueWith(t =>
            {
                if (t.IsFaulted)
                {
                    var ex = t.Exception?.GetBaseException();
                    _logger.LogDebug(ex, "Texture inventory rescan failed");
                }
            }, TaskScheduler.Default);
        }
        catch (Exception ex) { _logger.LogDebug(ex, "InvalidateInventoryScan failed"); }
    }

    private InventorySnapshot? _exclTotalsSnapshotRef;
    private long _exclAdjustedPotentialBytes;
    private long _exclAdjustedUncompressedBytes;
    private long _exclExcludedUncompressedBytes;

    // The inventory scans everything in the Penumbra root, but conversion exclusions
    // (config list + tags, e.g. UI texture mods that must never be compressed) make part
    // of it non-actionable. The strip must reconcile with the work queue: potential counts
    // only convertible mods, and the uncompressed figure annotates the excluded share.
    private void ComputeExclusionAdjustedTotals(InventorySnapshot snapshot)
    {
        if (ReferenceEquals(snapshot, _exclTotalsSnapshotRef))
            return;
        _exclTotalsSnapshotRef = snapshot;
        long potential = 0, uncompressedOpen = 0, uncompressedExcluded = 0;
        foreach (var kv in snapshot.ByMod)
        {
            var inv = kv.Value;
            if (inv == null)
                continue;
            var excluded = IsModExcludedForInventory(kv.Key);
            if (excluded)
            {
                uncompressedExcluded += inv.UncompressedVramBytes;
                continue;
            }
            uncompressedOpen += inv.UncompressedVramBytes;
            potential += Math.Max(0, inv.PotentialSavingsBytes);
        }
        _exclAdjustedPotentialBytes = potential;
        _exclAdjustedUncompressedBytes = uncompressedOpen;
        _exclExcludedUncompressedBytes = uncompressedExcluded;
    }

    private bool IsModExcludedForInventory(string mod)
    {
        try
        {
            var cfg = _configService.Current;
            if (cfg.ExcludedMods != null && cfg.ExcludedMods.Contains(mod))
                return true;
            return IsModExcludedByTags(mod);
        }
        catch
        {
            return false;
        }
    }

    private void DrawVramSummaryStrip()
    {
        if (_inventoryService == null)
            return;

        var snapshot = _inventoryService.Snapshot;
        var scanning = _inventoryService.IsScanning;

        ImGui.PushStyleColor(ImGuiCol.Border, new Vector4(ShrinkUColors.Accent.X, ShrinkUColors.Accent.Y, ShrinkUColors.Accent.Z, 0.35f));
        ImGui.PushStyleVar(ImGuiStyleVar.ChildBorderSize, 1f);
        ImGui.PushStyleVar(ImGuiStyleVar.ChildRounding, 4f);
        var stripHeight = ImGui.GetTextLineHeightWithSpacing() * 2f + ImGui.GetStyle().FramePadding.Y * 2f + ImGui.GetStyle().ItemSpacing.Y;
        ImGui.BeginChild("VramSummaryStrip", new Vector2(0, stripHeight), true, ImGuiWindowFlags.NoScrollbar | ImGuiWindowFlags.NoScrollWithMouse);

        if (scanning && snapshot == null)
        {
            var progress = _inventoryService.ScanProgress;
            ImGui.TextColored(ShrinkUColors.Accent, "Scanning texture inventory...");
            ImGui.SameLine();
            ImGui.TextUnformatted($"{(int)(progress * 100)}%");
            ImGui.TextDisabled("Texture headers are read once; unchanged files are cached afterwards.");
        }
        else if (snapshot == null)
        {
            ImGui.TextDisabled("No texture inventory yet.");
            ImGui.SameLine();
            if (ImGui.SmallButton("Scan now##vram"))
                InvalidateInventoryScan();
        }
        else if (snapshot.TotalFiles == 0)
        {
            ImGui.TextDisabled("No texture files found in the Penumbra mod directory.");
        }
        else
        {
            DrawVramTotalsLine(snapshot, scanning);
            DrawVramPotentialLine(snapshot);
            DrawVramRefreshButton(scanning);
        }

        ImGui.EndChild();
        ImGui.PopStyleVar(2);
        ImGui.PopStyleColor();
    }

    private void DrawVramTotalsLine(InventorySnapshot snapshot, bool scanning)
    {
        ImGui.TextUnformatted("Texture VRAM:");
        if (ImGui.IsItemHovered())
            ImGui.SetTooltip("Estimated GPU memory footprint of all scanned mod textures when loaded.");
        ImGui.SameLine();
        ImGui.TextColored(ShrinkUColors.Accent, FormatSize(snapshot.TotalVramBytes));
        ImGui.SameLine();
        ImGui.TextDisabled($"in {snapshot.TotalFiles} files");
        ImGui.SameLine();
        ImGui.TextUnformatted("·");
        ImGui.SameLine();
        var uncompressedBytes = UncompressedVramOf(snapshot);
        if (uncompressedBytes > 0)
        {
            var share = (float)uncompressedBytes / Math.Max(1, snapshot.TotalVramBytes);
            ImGui.TextColored(ShrinkUColors.WarningLight, $"{FormatSize(uncompressedBytes)} uncompressed ({share * 100f:0}%)");
            if (ImGui.IsItemHovered())
            {
                ComputeExclusionAdjustedTotals(snapshot);
                var tip = "VRAM footprint of uncompressed textures across ALL scanned mods - not just the rows below. The table columns show per-mod file sizes instead, so single rows are always smaller than this total. Textures redirected to ui/ game paths (interface textures that must never be compressed) are excluded from every ShrinkU number entirely.";
                if (_exclExcludedUncompressedBytes > 0)
                    tip += $" Of this, {FormatSize(_exclExcludedUncompressedBytes)} sits in conversion-excluded mods (e.g. UI textures that must not be compressed) and therefore never appears in the conversion-potential list.";
                ImGui.SetTooltip(tip);
            }
        }
        else
        {
            ImGui.TextColored(new Vector4(0.60f, 0.95f, 0.65f, 1f), "fully compressed");
        }
        ImGui.SameLine();
        ImGui.TextDisabled($"[scan {snapshot.ScanElapsedMs} ms]");
        if (scanning)
        {
            ImGui.SameLine();
            ImGui.TextDisabled("refreshing...");
        }
    }

    private void DrawVramPotentialLine(InventorySnapshot snapshot)
    {
        ComputeExclusionAdjustedTotals(snapshot);
        if (_exclAdjustedPotentialBytes > 0)
        {
            ImGui.TextUnformatted("Conversion potential:");
            ImGui.SameLine();
            ImGui.TextColored(new Vector4(0.60f, 0.95f, 0.65f, 1f), $"-{FormatSize(_exclAdjustedPotentialBytes)} VRAM");
            if (ImGui.IsItemHovered())
                ImGui.SetTooltip("Projected VRAM savings across convertible mods only - conversion-excluded mods (e.g. UI textures) are never counted here.");
        }
        else
        {
            ImGui.TextColored(new Vector4(0.60f, 0.95f, 0.65f, 1f), "No conversion potential - all convertible textures already optimally compressed.");
        }

        ImGui.SameLine();
        DrawVramPotentialViewToggle();

        if (snapshot.LegacyCompressedFiles > 0 || snapshot.UnknownFiles > 0)
        {
            ImGui.SameLine();
            ImGui.TextDisabled("(?)");
            if (ImGui.IsItemHovered())
            {
                ImGui.BeginTooltip();
                if (snapshot.LegacyCompressedFiles > 0)
                    ImGui.TextUnformatted($"{snapshot.LegacyCompressedFiles} files are BC1/BC2/BC3 - already compressed, no size benefit from conversion.");
                if (snapshot.UnknownFiles > 0)
                    ImGui.TextUnformatted($"{snapshot.UnknownFiles} files have unknown/special formats.");
                if (snapshot.ParseFailures > 0)
                    ImGui.TextUnformatted($"{snapshot.ParseFailures} files could not be parsed.");
                ImGui.EndTooltip();
            }
        }
    }

    private void DrawVramRefreshButton(bool scanning)
    {
        ImGui.SameLine();
        ImGui.PushFont(UiBuilder.IconFont);
        var refreshLabel = FontAwesomeIcon.Sync.ToIconString() + "##vramrefresh";
        var clicked = ImGui.SmallButton(scanning ? "...##vramrefresh" : refreshLabel);
        ImGui.PopFont();
        if (clicked && !scanning)
            InvalidateInventoryScan();
        if (ImGui.IsItemHovered())
            ImGui.SetTooltip("Rescan texture inventory");
    }

    private void DrawVramPotentialViewToggle()
    {
        var active = _vramPotentialViewActive;
        if (active)
            ImGui.PushStyleColor(ImGuiCol.Button, ShrinkUColors.Accent);
        ImGui.PushFont(UiBuilder.IconFont);
        var clicked = ImGui.SmallButton(FontAwesomeIcon.SortAmountDown.ToIconString() + "##vrampotview");
        ImGui.PopFont();
        if (active)
            ImGui.PopStyleColor();
        if (clicked)
        {
            _vramPotentialViewActive = !_vramPotentialViewActive;
            _vramPotDiagPending = _vramPotentialViewActive;
            _flatRowsSig = string.Empty;
        }
        if (ImGui.IsItemHovered())
        {
            ImGui.SetTooltip(active
                ? "Uncompressed-inventory view active: list shows every mod with uncompressed textures, largest conversion savings first (zero-benefit entries last). Click to return to the grouped view."
                : "Show every mod with uncompressed textures in the list below, largest conversion savings first.");
        }
    }

    private List<string> FilterAndSortModsByPotential(List<string> mods)
    {
        var snapshot = _inventoryService?.Snapshot;
        if (snapshot == null)
        {
            if (_vramPotDiagPending)
            {
                _vramPotDiagPending = false;
                try { _logger.LogDebug("PotView diag: snapshot null at activation, inputMods={input}", mods.Count); } catch { }
            }
            return mods;
        }
        // Owner decision: the view must account for everything the strip counts as uncompressed,
        // not only positive-savings mods. Zero-benefit uncompressed textures (tiny or single-channel
        // files where BC7 cannot pay off) sink to the bottom of the list instead of being hidden.
        var keyed = new List<(string Mod, long Savings, long Vram)>();
        int lookupMisses = 0, zeroPotential = 0;
        foreach (var mod in mods)
        {
            if (!snapshot.ByMod.TryGetValue(mod, out var inv))
            {
                lookupMisses++;
                continue;
            }
            if (inv.UncompressedFiles <= 0)
                continue;
            if (inv.PotentialSavingsBytes <= 0)
                zeroPotential++;
            keyed.Add((mod, inv.PotentialSavingsBytes, inv.UncompressedVramBytes));
        }
        keyed.Sort((a, b) =>
        {
            var c = b.Savings.CompareTo(a.Savings);
            return c != 0 ? c : b.Vram.CompareTo(a.Vram);
        });
        var result = new List<string>(keyed.Count);
        foreach (var k in keyed)
            result.Add(k.Mod);
        if (_vramPotDiagPending)
        {
            _vramPotDiagPending = false;
            LogPotViewDiagnostics(mods.Count, keyed, lookupMisses, zeroPotential, snapshot);
        }
        return result;
    }

    private void LogPotViewDiagnostics(int inputCount, List<(string Mod, long Savings, long Vram)> keyed, int lookupMisses, int zeroPotential, InventorySnapshot snapshot)
    {
        try
        {
            var top = string.Join("; ", keyed.Take(5).Select(k => $"{k.Mod}={k.Savings / (1024 * 1024)}MB"));
            var sampleKeys = string.Join("; ", snapshot.ByMod.Keys.Take(5));
            _logger.LogDebug("PotView diag: input={input} matched={matched} miss={miss} zero={zero} | top5: {top} | inventoryKeySample: {keys}",
                inputCount, keyed.Count, lookupMisses, zeroPotential, top, sampleKeys);

            // Reconcile the strip's uncompressed total against the view: how much uncompressed
            // VRAM sits in beneficial mods, in zero-benefit mods, and in mods the table cannot
            // list at all (not visible/scanned in the current UI context).
            var listed = new HashSet<string>(keyed.Select(k => k.Mod), StringComparer.OrdinalIgnoreCase);
            long uncompressedInListed = 0, uncompressedInZeroBenefit = 0, uncompressedInUnmatched = 0;
            var zeroBenefitTop = new List<(string Mod, long Vram)>();
            var unlistedTop = new List<(string Mod, long Vram, int Files)>();
            foreach (var kv in snapshot.ByMod)
            {
                var inv = kv.Value;
                if (inv == null || inv.UncompressedFiles <= 0)
                    continue;
                if (listed.Contains(kv.Key))
                {
                    uncompressedInListed += inv.UncompressedVramBytes;
                    if (inv.PotentialSavingsBytes <= 0)
                    {
                        uncompressedInZeroBenefit += inv.UncompressedVramBytes;
                        zeroBenefitTop.Add((kv.Key, inv.UncompressedVramBytes));
                    }
                }
                else
                {
                    uncompressedInUnmatched += inv.UncompressedVramBytes;
                    unlistedTop.Add((kv.Key, inv.UncompressedVramBytes, inv.UncompressedFiles));
                }
            }
            zeroBenefitTop.Sort((a, b) => b.Vram.CompareTo(a.Vram));
            unlistedTop.Sort((a, b) => b.Vram.CompareTo(a.Vram));
            var zeroTop = string.Join("; ", zeroBenefitTop.Take(5).Select(z => $"{z.Mod}={z.Vram / (1024 * 1024)}MB"));
            var unlTop = string.Join("; ", unlistedTop.Take(8).Select(z => $"{z.Mod}={z.Vram / (1024 * 1024)}MB/{z.Files}f"));
            _logger.LogDebug("PotView reconcile: uncompressedVramMB total={total} listed={listed} zeroBenefit={zero} unlisted={unlisted} | unlistedTop8: {unlTop} | zeroBenefitTop5: {zeroTop}",
                snapshot.ByMod.Values.Where(v => v != null).Sum(v => v.UncompressedVramBytes) / (1024 * 1024),
                uncompressedInListed / (1024 * 1024), uncompressedInZeroBenefit / (1024 * 1024), uncompressedInUnmatched / (1024 * 1024), unlTop, zeroTop);
        }
        catch { }
    }

    private void BuildFlatRowsByPotentialOrder(List<string> mods, Dictionary<string, List<string>> visibleByMod)
    {
        var rootNode = new TableCatNode("/");
        foreach (var mod in mods)
        {
            if (!visibleByMod.ContainsKey(mod))
                continue;
            _flatRows.Add(new FlatRow { Kind = FlatRowKind.Mod, Node = rootNode, Mod = mod, Depth = 0 });
            if (_configService.Current.ShowModFilesInOverview && _expandedMods.Contains(mod))
            {
                List<string>? files = null;
                if (_scannedByMod.TryGetValue(mod, out var all) && all != null && all.Count > 0)
                    files = all;
                else if (visibleByMod.TryGetValue(mod, out var vis) && vis != null)
                    files = vis;
                if (files != null)
                {
                    for (int i = 0; i < files.Count; i++)
                        _flatRows.Add(new FlatRow { Kind = FlatRowKind.File, Node = rootNode, Mod = mod, File = files[i], Depth = 1 });
                }
            }
        }
    }

    private InventorySnapshot? _vramDerivedSnapshot;
    private long _vramDerivedUncompressedBytes;

    private void UpdateVramDerivedValues(InventorySnapshot snapshot)
    {
        if (ReferenceEquals(snapshot, _vramDerivedSnapshot))
            return;
        _vramDerivedSnapshot = snapshot;
        long uncompressed = 0;
        foreach (var mod in snapshot.ByMod.Values)
            uncompressed += mod.UncompressedVramBytes;
        _vramDerivedUncompressedBytes = uncompressed;
    }

    private long UncompressedVramOf(InventorySnapshot snapshot)
    {
        UpdateVramDerivedValues(snapshot);
        return _vramDerivedUncompressedBytes;
    }

    /// <summary>Appends VRAM inventory lines for a mod into the currently open tooltip, if data exists.</summary>
    private void AppendVramTooltipLines(string mod)
    {
        var snapshot = _inventoryService?.Snapshot;
        if (snapshot == null)
            return;
        if (!snapshot.ByMod.TryGetValue(mod, out var inv) || inv.FileCount == 0)
            return;

        ImGui.Separator();
        ImGui.TextUnformatted($"Texture VRAM: {FormatSize(inv.VramBytes)}");
        if (inv.PotentialSavingsBytes > 0)
        {
            ImGui.TextUnformatted($"After conversion: {FormatSize(inv.ProjectedVramBytes)} (-{FormatSize(inv.PotentialSavingsBytes)})");
        }
        else if (inv.VramBytes > 0)
        {
            ImGui.TextUnformatted("After conversion: no size benefit");
        }

        var parts = new List<string>();
        if (inv.UncompressedFiles > 0) parts.Add($"{inv.UncompressedFiles} uncompressed");
        if (inv.LegacyCompressedFiles > 0) parts.Add($"{inv.LegacyCompressedFiles} BC1-3");
        if (inv.OptimalCompressedFiles > 0) parts.Add($"{inv.OptimalCompressedFiles} BC7+");
        if (inv.UnknownFiles > 0) parts.Add($"{inv.UnknownFiles} unknown");
        if (parts.Count > 0)
            ImGui.TextUnformatted($"Formats: {string.Join(", ", parts)}");
    }
}
